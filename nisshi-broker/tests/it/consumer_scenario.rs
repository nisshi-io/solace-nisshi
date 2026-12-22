// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Consumer scenarios on each group coordinator: `nisshi_client::Consumer`s run a scenario
//! file of the client trace diff against a broker on the memory engine, in this process, and
//! each test checks what the consumers saw and the requests that each one sent.
//!
//! Each scenario of `compat/client-diff/scenarios/` that runs `nisshi_client::Consumer` against
//! Nisshi runs here too, and [`kafka_recording`] compares the run with the scenario's checked-in
//! recording against Kafka 3.9.1. The scenarios in `consumer_scenario/` inject a fault, so they
//! run only here:
//! - `COORDINATOR_NOT_AVAILABLE` comes from the coordinator itself, while its group storage
//!   fails;
//! - `COORDINATOR_LOAD_IN_PROGRESS` comes from [`observed::Observed`], because Nisshi's
//!   coordinator never answers it.
//!
//! Each coordinator gets a module of tests from `scenarios_on!`. To run the scenarios on another
//! coordinator, add a factory for it to [`coordinator`] and a `scenarios_on!` line below.

#![cfg(feature = "dynostore")]

mod coordinator;
mod harness;
mod kafka_recording;
mod observed;
mod producer;
mod recording;

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use anyhow::{Result, anyhow, ensure};
use nisshi_broker::coordinator::group::Coordinator;
use nisshi_sans_io::{
    ApiKey as _, ErrorCode, FindCoordinatorRequest, HeartbeatRequest, JoinGroupRequest,
    LeaveGroupRequest, OffsetCommitRequest, OffsetFetchRequest, SyncGroupRequest,
};
use nisshi_storage::ArcDynStorage;
use pretty_assertions::assert_eq;

use crate::common::outage_storage::{Failing, transient};
use harness::{Cluster, HANG_GUARD, ScenarioRun};
use recording::{Exchange, Recording};

/// The limit of a whole scenario. It only ends a hang: the interpreter limits each step.
const SCENARIO_LIMIT: Duration = Duration::from_secs(120);

/// The session timeout must match `session.timeout.ms` in `consumer_scenario/silent-member.txt`.
const SESSION_TIMEOUT: Duration = Duration::from_secs(6);
const MIN_RETRIES: usize = 5;

/// The `retry.backoff.ms` of the fault scenarios, which also set `retry.backoff.max.ms` to it,
/// so that each failed heartbeat waits exactly this long before the next.
const RETRY_BACKOFF: Duration = Duration::from_millis(100);

macro_rules! scenarios_on {
    ($coordinator:ident) => {
        mod $coordinator {
            use anyhow::Result;

            use super::coordinator;

            super::kafka_recording::kafka_scenarios!($coordinator);

            #[tokio::test(flavor = "multi_thread")]
            async fn heartbeats_through_a_storage_outage() -> Result<()> {
                super::heartbeats_through_a_storage_outage(coordinator::$coordinator()).await
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn heartbeats_answered_load_in_progress() -> Result<()> {
                super::heartbeats_answered_load_in_progress(coordinator::$coordinator()).await
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn silent_member_is_removed_at_its_session_timeout() -> Result<()> {
                super::silent_member_is_removed_at_its_session_timeout(coordinator::$coordinator())
                    .await
            }
        }
    };
}

scenarios_on!(controller);

/// Runs `scenario` to its end, and fails if any actor failed.
async fn run_to_end(scenario: &ScenarioRun) -> Result<()> {
    scenario.finish(&mut scenario.start(), SCENARIO_LIMIT).await
}

#[tokio::test(flavor = "multi_thread")]
async fn rejected_commit_fails_the_broker_scenario() -> Result<()> {
    let mut cluster = Cluster::start(coordinator::controller()).await?;
    // This scenario deliberately sends oversized metadata. The interpreter reports
    // the error and continues, but the broker harness must reject the run.
    let scenario = cluster.scenario(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../compat/client-diff/scenarios/commit-metadata.txt"
    )))?;
    let failure = run_to_end(&scenario).await.unwrap_err();
    let errors = scenario.events("m1", "error");
    assert_eq!(1, errors.len());
    assert_eq!("commit-sync", errors[0]["step"]);
    assert_eq!("OffsetMetadataTooLarge", errors[0]["error"]);
    _ = cluster.recording().await?;
    assert_eq!(
        format!("consumer step failed: {}", errors[0]),
        failure.to_string()
    );
    Ok(())
}

/// Three `cooperative-sticky` members join one at a time, and commit before they give up a
/// partition. Each join after the first takes two rebalances (KIP-429), for 5 generations.
/// In the trace diff, `nisshi_client::Consumer` against Kafka 3.9.1 sends JoinGroup 6, 5
/// and 3 times: one request answered `MEMBER_ID_REQUIRED` (KIP-394), then one for each of the
/// 5, 4 and 2 generations that the member joins.
///
/// The comparison with the recording checks what each member printed, which partitions it
/// owned and the records it read. It does not compare the requests, so this test counts the
/// JoinGroup requests and the generations itself.
async fn cooperative_join<F, C>(name: &str, coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(&kafka_recording::scenario_text(name)?)?;
    run_to_end(&scenario).await?;
    let recording = kafka_recording::compare(name, &scenario, &mut cluster).await?;

    for member in ["m1", "m2"] {
        assert_eq!(3, scenario.assignment(member, "two")?.len(), "{member}");
    }
    let mut owned = BTreeSet::new();
    for member in ["m1", "m2", "m3"] {
        let assignment = scenario.assignment(member, "three")?;
        assert_eq!(2, assignment.len(), "{member}");
        owned.extend(assignment);
    }
    assert_eq!(6, owned.len());

    check_records(&scenario, 18)?;

    let joins = join_counts(&recording, &["m1", "m2", "m3"])?;
    let generations = joins
        .values()
        .flat_map(|joined| joined.generations.iter().copied())
        .collect::<BTreeSet<_>>();
    let refusals = refused_syncs(&recording)?;
    // If the follower misses a revocation, the group may need one extra rebalance.
    // Otherwise the follower can rejoin in the next scheduled generation.
    ensure!(
        (5..=5 + refusals).contains(&generations.len()),
        "unexpected generations {generations:?} after {refusals} refused syncs"
    );
    let extra = generations.len() - 5;
    for (member, expected) in [("m1", 6), ("m2", 5), ("m3", 3)] {
        let joined = &joins[member];
        assert_eq!(
            joined.generations.len() + 1,
            joined.requests,
            "{member} sent a JoinGroup per generation after MEMBER_ID_REQUIRED"
        );
        ensure!(
            (expected..=expected + extra).contains(&joined.requests),
            "{member} sent {} JoinGroup requests for {generations:?}",
            joined.requests
        );
    }
    Ok(())
}

fn check_records(scenario: &ScenarioRun, expected: usize) -> Result<()> {
    let mut read = BTreeSet::new();
    for member in scenario.consumers() {
        for record in scenario.events(&member, "record") {
            let partition = record["partition"]
                .as_str()
                .ok_or_else(|| anyhow!("no partition: {record}"))?;
            let offset = record["offset"]
                .as_i64()
                .ok_or_else(|| anyhow!("no offset: {record}"))?;
            ensure!(
                read.insert((partition.to_owned(), offset)),
                "{member} read {record} again"
            );
        }
    }
    assert_eq!(expected, read.len());
    Ok(())
}

/// Returns the number of refused SyncGroup requests. Returns an error unless each
/// refusal is a `REBALANCE_IN_PROGRESS` reply to a follower. Another member of that
/// generation must have sent a new JoinGroup request before the reply. The follower
/// may already be waiting for its assignment.
fn refused_syncs(recording: &Recording) -> Result<usize> {
    let mut refused = 0;
    let members = ["m1", "m2", "m3"];
    for member in members {
        for answer in recording.responses(member, SyncGroupRequest::KEY) {
            if answer.error_code()? == ErrorCode::None {
                continue;
            }
            let sync = recording.request_for(answer)?;
            let generation = sync
                .generation_id()
                .ok_or_else(|| anyhow!("no generation: {sync:?}"))?;
            let joined = |client| {
                recording
                    .responses(client, JoinGroupRequest::KEY)
                    .find(|join| join.generation_id() == Some(generation))
            };
            let join = joined(member).ok_or_else(|| anyhow!("no join for {sync:?}"))?;
            ensure!(
                answer.error_code()? == ErrorCode::RebalanceInProgress && join.is_follower()?,
                "unexpected SyncGroup refusal for {member} in generation {generation}: {answer:?}"
            );
            ensure!(
                members.iter().any(|&other| other != member
                    && joined(other).is_some_and(|previous| {
                        recording
                            .requests(other, JoinGroupRequest::KEY)
                            .any(|next| previous.time < next.time && next.time < answer.time)
                    })),
                "no new join before {member}'s SyncGroup refusal in generation {generation}"
            );
            refused += 1;
        }
    }
    Ok(refused)
}

/// A static member closes without leaving the group and comes back within its session
/// timeout. The coordinator keeps its partition for it, so no member rejoins while it is away,
/// and it gets the same partition back without a rebalance. In the trace diff's recordings,
/// `nisshi_client::Consumer` against Kafka 3.9.1 sends JoinGroup 3 times from m1, which gets no
/// `MEMBER_ID_REQUIRED` as a static member, and 2 times from m2, and the group has 2
/// generations.
///
/// The comparison with the recording checks each member's partitions at each step. This test
/// counts the JoinGroup requests and the generations, which the comparison does not compare.
async fn static_restart<F, C>(name: &str, coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(&kafka_recording::scenario_text(name)?)?;
    run_to_end(&scenario).await?;
    let recording = kafka_recording::compare(name, &scenario, &mut cluster).await?;

    let m1 = scenario.assignment("m1", "both")?;
    let m2 = scenario.assignment("m2", "both")?;
    assert_eq!(1, m1.len());
    assert_eq!(1, m2.len());
    assert_eq!(m2, scenario.assignment("m2", "away")?);
    assert_eq!(m1, scenario.assignment("m1", "back")?);
    assert_eq!(m2, scenario.assignment("m2", "back")?);
    check_records(&scenario, 6)?;

    let joins = join_counts(&recording, &["m1", "m2"])?;
    assert_eq!(
        BTreeMap::from([("m1", 3), ("m2", 2)]),
        joins
            .iter()
            .map(|(member, joined)| (*member, joined.requests))
            .collect::<BTreeMap<_, _>>()
    );
    assert_eq!(
        2,
        joins
            .values()
            .flat_map(|joined| joined.generations.iter().copied())
            .collect::<BTreeSet<_>>()
            .len()
    );
    Ok(())
}

/// The group storage fails for a window, so the coordinator answers each heartbeat
/// `COORDINATOR_NOT_AVAILABLE`. As in Kafka 3.9.1's [`AbstractCoordinator`], each member then
/// looks up the coordinator again, and heartbeats again after its backoff. The window is shorter
/// than the session, so each member keeps its partition and no member rejoins.
///
/// [`AbstractCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1232-L1284
async fn heartbeats_through_a_storage_outage<F, C>(coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let outage = cluster.outage()?;
    heartbeat_window(
        &mut cluster,
        ErrorCode::CoordinatorNotAvailable,
        |_: &[String]| outage.start(Failing::GroupsAndOffsets, transient()),
        || outage.end(),
    )
    .await
}

/// The heartbeats of each member are answered `COORDINATOR_LOAD_IN_PROGRESS` for a window. Kafka
/// 3.9.1's [`AbstractCoordinator`] treats the code as an unexpected heartbeat error. The member
/// retries after its backoff without looking up the coordinator.
///
/// [`AbstractCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1232-L1284
async fn heartbeats_answered_load_in_progress<F, C>(coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let observations = cluster.observations();
    let healed = cluster.observations();
    heartbeat_window(
        &mut cluster,
        ErrorCode::CoordinatorLoadInProgress,
        move |members| {
            for member in members {
                observations.silence(member);
            }
        },
        move || healed.heal(),
    )
    .await
}

/// Runs `heartbeat-window.txt`: `fail` starts the fault once the group is stable, and `heal`
/// ends it once each member has polled through the window. The barrier `healed` passes once
/// each member's next heartbeat succeeds.
///
/// Checks that each member retries, keeps its partition and does not rejoin.
async fn heartbeat_window<S, H>(
    cluster: &mut Cluster,
    error: ErrorCode,
    fail: S,
    heal: H,
) -> Result<()>
where
    S: FnOnce(&[String]),
    H: FnOnce(),
{
    let scenario = cluster.scenario(include_str!("consumer_scenario/heartbeat-window.txt"))?;
    let members = scenario.consumers();
    scenario.hold("healed")?;
    let mut actors = scenario.start();

    scenario.all_reached("stable", &mut actors).await?;
    fail(&members);
    scenario.all_reached("healed", &mut actors).await?;
    let seen = members
        .iter()
        .map(|member| {
            (
                member.clone(),
                cluster.observations().heartbeats_answered(member),
            )
        })
        .collect::<BTreeMap<_, _>>();
    heal();
    for (member, seen) in &seen {
        cluster
            .observations()
            .wait_for_heartbeat(member, *seen, HANG_GUARD)
            .await?;
    }
    scenario.barriers.release("healed");
    scenario.finish(&mut actors, SCENARIO_LIMIT).await?;

    for member in &members {
        let stable = scenario.assignment(member, "stable")?;
        assert_eq!(1, stable.len(), "{member}");
        assert_eq!(stable, scenario.assignment(member, "healed")?, "{member}");
    }

    let recording = cluster.recording().await?;
    // The first member to leave makes the other rejoin.
    let closing = recording
        .first_request(LeaveGroupRequest::KEY)
        .ok_or_else(|| anyhow!("no member left the group"))?;
    for member in &members {
        let first = check_retries(&recording, member, error, None)?;
        assert_eq!(
            0,
            recording
                .requests(member, JoinGroupRequest::KEY)
                .filter(|join| join.time >= first && join.time < closing)
                .count(),
            "{member} rejoined after its first heartbeat answered {error:?}"
        );
    }
    Ok(())
}

/// The heartbeats of m2 never reach the coordinator, which removes m2 at its session timeout,
/// so m1 gets both partitions. Once they reach it again, m2 gets `UNKNOWN_MEMBER_ID`, reports
/// its partition lost and rejoins, and each member owns one partition again.
async fn silent_member_is_removed_at_its_session_timeout<F, C>(coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(include_str!("consumer_scenario/silent-member.txt"))?;
    scenario.hold("m2-removed")?;
    let mut actors = scenario.start();

    scenario.all_reached("stable", &mut actors).await?;
    let observations = cluster.observations();
    observations
        .wait_for_heartbeat("m2", observations.heartbeats_answered("m2"), HANG_GUARD)
        .await?;
    observations.silence("m2");
    scenario.all_reached("m2-removed", &mut actors).await?;
    cluster.observations().heal();
    scenario.barriers.release("m2-removed");
    scenario.finish(&mut actors, SCENARIO_LIMIT).await?;

    ensure!(
        !scenario.events("m2", "lost").is_empty(),
        "m2 did not report its partition lost"
    );
    let mut owned = BTreeSet::new();
    for member in ["m1", "m2"] {
        let assignment = scenario.assignment(member, "rejoined")?;
        assert_eq!(1, assignment.len(), "{member}");
        owned.extend(assignment);
    }
    assert_eq!(2, owned.len());

    let recording = cluster.recording().await?;
    let lost = heartbeat_answers(&recording, "m2", ErrorCode::UnknownMemberId)?
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("m2 got no UNKNOWN_MEMBER_ID"))?;
    let last = heartbeat_answers(&recording, "m2", ErrorCode::None)?
        .into_iter()
        .rfind(|answer| answer.time < lost.time)
        .ok_or_else(|| anyhow!("m2 had no successful heartbeat before losing its partition"))?;
    // The coordinator renews the session between the proxy's request and response.
    let renewed = recording.request_for(last)?.time;
    let removed = heartbeat_answers(&recording, "m1", ErrorCode::RebalanceInProgress)?
        .into_iter()
        .find(|answer| answer.time > last.time && answer.time < lost.time)
        .ok_or_else(|| anyhow!("m1 saw no rebalance during m2's silence"))?;
    ensure!(
        !recording
            .requests("m2", LeaveGroupRequest::KEY)
            .any(|leave| leave.time < lost.time),
        "m2 left before the coordinator removed it"
    );
    let elapsed = removed.time - renewed;
    // Allow for scheduling under load before m1 observes expiry on its next heartbeat.
    ensure!(
        (SESSION_TIMEOUT..=SESSION_TIMEOUT + Duration::from_secs(3)).contains(&elapsed),
        "m1 saw m2 removed after {elapsed:?}, session timeout {SESSION_TIMEOUT:?}"
    );
    let first_failure = check_retries(
        &recording,
        "m2",
        ErrorCode::CoordinatorLoadInProgress,
        Some(renewed + SESSION_TIMEOUT),
    )?;
    ensure!(
        last.time < first_failure && first_failure < removed.time,
        "m2 did not start missing heartbeats between renewal and removal"
    );
    Ok(())
}

/// The JoinGroup requests of a member, and the generations that the answers gave it.
#[derive(Debug, Default)]
struct Joined {
    requests: usize,
    generations: BTreeSet<i64>,
}

/// Returns the JoinGroup requests and the generations joined of each of `members`, before the
/// first LeaveGroup of the recording. The first member to leave makes the others rejoin.
fn join_counts<'a>(
    recording: &Recording,
    members: &[&'a str],
) -> Result<BTreeMap<&'a str, Joined>> {
    let closing = recording
        .first_request(LeaveGroupRequest::KEY)
        .unwrap_or(Duration::MAX);
    members
        .iter()
        .map(|member| {
            let mut generations = BTreeSet::new();
            for answer in recording
                .responses(member, JoinGroupRequest::KEY)
                .filter(|answer| answer.time < closing)
            {
                if answer.error_code()? == ErrorCode::None {
                    _ = generations.insert(answer.generation_id().ok_or_else(|| {
                        anyhow!("{member}: a JoinGroup answer without a generation")
                    })?);
                }
            }
            Ok((
                *member,
                Joined {
                    requests: recording
                        .requests(member, JoinGroupRequest::KEY)
                        .filter(|join| join.time < closing)
                        .count(),
                    generations,
                },
            ))
        })
        .collect()
}

fn heartbeat_answers<'a>(
    recording: &'a Recording,
    member: &'a str,
    error: ErrorCode,
) -> Result<Vec<&'a Exchange>> {
    recording
        .responses(member, HeartbeatRequest::KEY)
        .filter_map(|answer| {
            answer
                .error_code()
                .map(|code| (code == error).then_some(answer))
                .transpose()
        })
        .collect()
}

/// Checks each member's requests between its first and last failed heartbeat.
fn check_retries(
    recording: &Recording,
    member: &str,
    error: ErrorCode,
    session_expiry: Option<Duration>,
) -> Result<Duration> {
    let faulted = heartbeat_answers(recording, member, error)?;
    let (Some(first), Some(last)) = (faulted.first(), faulted.last()) else {
        return Err(anyhow!("{member} got no heartbeat answered {error:?}"));
    };
    let span = last.time - first.time;
    let in_span = |exchange: &&Exchange| (first.time..=last.time).contains(&exchange.time);
    let heartbeats = recording
        .requests(member, HeartbeatRequest::KEY)
        .filter(in_span)
        .count();
    let lookups = recording
        .requests(member, FindCoordinatorRequest::KEY)
        .filter(in_span)
        .collect::<Vec<_>>();
    // Allow a request at each end of the interval.
    let bound = usize::try_from(span.as_millis() / RETRY_BACKOFF.as_millis())? + 2;
    let count = lookups.len();
    println!(
        "{member}: {heartbeats} Heartbeat and {count} FindCoordinator in {span:?} of \
         {error:?}: {:.1} and {:.1} a second",
        rate(heartbeats, span),
        rate(count, span),
    );

    // A failed offset request could trigger a lookup of its own.
    for api_key in [OffsetFetchRequest::KEY, OffsetCommitRequest::KEY] {
        assert_eq!(
            0,
            recording.requests(member, api_key).filter(in_span).count(),
            "{member} sent API {api_key} to the coordinator in the window"
        );
    }
    ensure!(
        (MIN_RETRIES..=bound).contains(&heartbeats),
        "{member}: {heartbeats} Heartbeat in {span:?}, expected {MIN_RETRIES} to {bound}"
    );
    if error == ErrorCode::CoordinatorNotAvailable {
        ensure!(
            (MIN_RETRIES..=bound).contains(&count),
            "{member}: {count} FindCoordinator in {span:?}, expected {MIN_RETRIES} to {bound}"
        );
    } else {
        // COORDINATOR_LOAD_IN_PROGRESS keeps the coordinator. Session expiry clears it.
        ensure!(
            count == 0
                || (count == 1 && session_expiry.is_some_and(|expiry| lookups[0].time >= expiry)),
            "{member}: unexpected FindCoordinator in {span:?}: {lookups:?}"
        );
    }
    Ok(first.time)
}

/// Returns `count` events in `span` as a rate a second.
fn rate(count: usize, span: Duration) -> f64 {
    let seconds = span.as_secs_f64();
    if seconds > 0.0 {
        count as f64 / seconds
    } else {
        0.0
    }
}
