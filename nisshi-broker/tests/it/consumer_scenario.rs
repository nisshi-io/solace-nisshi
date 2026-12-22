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
//! The scenarios of `compat/client-diff/scenarios/` also run against Kafka 3.9.1 in the trace
//! diff. The scenarios in `consumer_scenario/` inject a fault, so they run only here:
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
const SCENARIO_LIMIT: Duration = Duration::from_secs(300);

/// The `retry.backoff.ms` of the fault scenarios, which also set `retry.backoff.max.ms` to it,
/// so that each failed heartbeat waits exactly this long before the next.
const RETRY_BACKOFF: Duration = Duration::from_millis(100);

macro_rules! scenarios_on {
    ($coordinator:ident) => {
        mod $coordinator {
            use anyhow::Result;

            use super::coordinator;

            #[tokio::test(flavor = "multi_thread")]
            async fn cooperative_join() -> Result<()> {
                super::cooperative_join(coordinator::$coordinator()).await
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn static_restart() -> Result<()> {
                super::static_restart(coordinator::$coordinator()).await
            }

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

/// Three `cooperative-sticky` members join one at a time, and commit before they give up a
/// partition. Each join takes two rebalances (KIP-429), so the group has 5 generations. In the
/// trace diff's recordings, `nisshi_client::Consumer` against Kafka 3.9.1 sends JoinGroup 6, 5
/// and 3 times: one request answered `MEMBER_ID_REQUIRED` (KIP-394), then one for each of the
/// 5, 4 and 2 generations that the member joins.
async fn cooperative_join<F, C>(coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../compat/client-diff/scenarios/cooperative-join.txt"
    )))?;
    run_to_end(&scenario).await?;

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

    let mut read = BTreeSet::new();
    for member in ["m1", "m2", "m3"] {
        for record in scenario.events(member, "record") {
            ensure!(
                read.insert((record["partition"].to_string(), record["offset"].as_i64())),
                "{member} read {record} again"
            );
        }
    }
    assert_eq!(18, read.len());

    let recording = cluster.recording().await?;
    let joins = join_counts(&recording, &["m1", "m2", "m3"])?;
    let generations = joins
        .values()
        .flat_map(|joined| joined.generations.iter().copied())
        .collect::<BTreeSet<_>>();
    let sync_rebalances = ["m1", "m2", "m3"]
        .into_iter()
        .map(|member| {
            answered(
                &recording,
                member,
                SyncGroupRequest::KEY,
                ErrorCode::RebalanceInProgress,
            )
        })
        .sum::<Result<usize>>()?;

    for (member, joined) in &joins {
        assert_eq!(
            joined.generations.len() + 1,
            joined.requests,
            "{member} sent a JoinGroup for each generation that it joined, after one answered \
             MEMBER_ID_REQUIRED"
        );
    }
    assert_eq!(
        5 + sync_rebalances,
        generations.len(),
        "5 generations, and one more for each SyncGroup answered REBALANCE_IN_PROGRESS"
    );
    if sync_rebalances == 0 {
        assert_eq!(
            BTreeMap::from([("m1", 6), ("m2", 5), ("m3", 3)]),
            joins
                .iter()
                .map(|(member, joined)| (*member, joined.requests))
                .collect::<BTreeMap<_, _>>()
        );
    }
    Ok(())
}

/// A static member closes without leaving the group and comes back within its session
/// timeout. The coordinator keeps its partition for it, so no member rejoins while it is away,
/// and it gets the same partition back without a rebalance. In the trace diff's recordings,
/// `nisshi_client::Consumer` against Kafka 3.9.1 sends JoinGroup 3 times from m1, which gets no
/// `MEMBER_ID_REQUIRED` as a static member, and 2 times from m2, and the group has 2
/// generations.
async fn static_restart<F, C>(coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../compat/client-diff/scenarios/static-restart.txt"
    )))?;
    run_to_end(&scenario).await?;

    let m1 = scenario.assignment("m1", "both")?;
    let m2 = scenario.assignment("m2", "both")?;
    assert_eq!(1, m1.len());
    assert_eq!(1, m2.len());
    assert_eq!(m2, scenario.assignment("m2", "away")?);
    assert_eq!(m1, scenario.assignment("m1", "back")?);
    assert_eq!(m2, scenario.assignment("m2", "back")?);

    let recording = cluster.recording().await?;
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
/// `COORDINATOR_NOT_AVAILABLE`. As in Kafka 3.9.1's `AbstractCoordinator`, each member then
/// looks up the coordinator again, and heartbeats again after its backoff. The window is shorter
/// than the session, so each member keeps its partition and no member rejoins.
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
/// 3.9.1's `AbstractCoordinator` treats the code as an unexpected heartbeat error: the member
/// heartbeats again after its backoff, and does not look up the coordinator.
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
/// Checks that each member got at least one heartbeat answered `error` and kept its partition,
/// and that no member rejoined. From the first answer of `error` to the last, a member waits
/// [`RETRY_BACKOFF`] after each, so it sends at most one Heartbeat per backoff, plus two for the
/// ends of the span. It looks up the coordinator as often for `COORDINATOR_NOT_AVAILABLE`, and
/// never for any other error.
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
    scenario.barriers.hold("healed");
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
    // The first member to close makes the other rejoin, at the end of the scenario.
    let closing = recording
        .first_request(LeaveGroupRequest::KEY)
        .ok_or_else(|| anyhow!("no member left the group"))?;
    for member in &members {
        let faulted = recording
            .responses(member, HeartbeatRequest::KEY)
            .map(|answer| Ok((answer.error_code()? == error).then_some(answer.time)))
            .filter_map(Result::transpose)
            .collect::<Result<Vec<_>>>()?;
        let (Some(first), Some(last)) = (faulted.first().copied(), faulted.last().copied()) else {
            return Err(anyhow!("{member} got no heartbeat answered {error:?}"));
        };
        let span = last - first;
        let in_span = |exchange: &&Exchange| exchange.time >= first && exchange.time <= last;
        let heartbeats = recording
            .requests(member, HeartbeatRequest::KEY)
            .filter(in_span)
            .count();
        let lookups = recording
            .requests(member, FindCoordinatorRequest::KEY)
            .filter(in_span)
            .count();
        let bound = usize::try_from(span.as_millis() / RETRY_BACKOFF.as_millis())? + 2;

        println!(
            "{member}: {heartbeats} Heartbeat and {lookups} FindCoordinator in {span:?} of \
             {error:?}: {:.1} and {:.1} a second",
            rate(heartbeats, span),
            rate(lookups, span),
        );

        // Each answer of COORDINATOR_NOT_AVAILABLE to any request makes the member look up the
        // coordinator, so the bound on lookups holds only while heartbeats are the member's
        // only requests to the coordinator.
        for api_key in [OffsetFetchRequest::KEY, OffsetCommitRequest::KEY] {
            assert_eq!(
                0,
                recording.requests(member, api_key).filter(in_span).count(),
                "{member} sent API {api_key} to the coordinator in the window"
            );
        }
        ensure!(
            heartbeats <= bound,
            "{member}: {heartbeats} Heartbeat in {span:?}, more than {bound}"
        );
        if error == ErrorCode::CoordinatorNotAvailable {
            ensure!(
                (1..=bound).contains(&lookups),
                "{member}: {lookups} FindCoordinator in {span:?}, not 1 to {bound}"
            );
        } else {
            assert_eq!(0, lookups, "{member}: FindCoordinator in {span:?}");
        }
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
    scenario.barriers.hold("m2-removed");
    let mut actors = scenario.start();

    scenario.all_reached("stable", &mut actors).await?;
    cluster.observations().silence("m2");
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
    ensure!(
        answered(
            &recording,
            "m2",
            HeartbeatRequest::KEY,
            ErrorCode::UnknownMemberId
        )? > 0,
        "the coordinator did not answer a heartbeat of m2 UNKNOWN_MEMBER_ID"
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
/// first LeaveGroup of the recording. The first member to close makes the others rejoin, at
/// the end of the scenario, if they have not closed yet.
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

/// Returns how many answers of `api_key` that `member` received have the error code `error`.
fn answered(recording: &Recording, member: &str, api_key: i16, error: ErrorCode) -> Result<usize> {
    recording
        .responses(member, api_key)
        .map(|answer| answer.error_code().map(|code| code == error))
        .filter(|matched| !matches!(matched, Ok(false)))
        .collect::<Result<Vec<_>>>()
        .map(|matched| matched.len())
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
