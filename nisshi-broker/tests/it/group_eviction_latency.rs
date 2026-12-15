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

//! Measures how many members a consumer group holds, at a fixed storage latency, before the
//! coordinator removes a live member. Run it with `just measure-group-eviction`.
//!
//! Each heartbeat writes the member's contact time into the group record with a conditional
//! write. When the write loses to another member's write, the coordinator retries it, and the
//! member's contact time stays old until a write wins. Each request removes the members whose
//! session timeout has expired, so a live member that keeps losing is removed by another member's
//! request, and its next request gets `UNKNOWN_MEMBER_ID`. Kafka's classic group coordinator
//! counts a heartbeat as contact when the heartbeat arrives ([`handleHeartbeat`],
//! [`completeAndScheduleNextHeartbeatExpiration`]), so a slow write cannot remove a live member.
//!
//! The test runs [`GroupConsumer`] members through the coordinator, as the consumer group cases
//! of the storage integration suite do, with every storage call delayed by a fixed latency. The
//! client sends one request at a time and heartbeats every third of its session timeout, so about
//! one write wins per storage call, and the largest group that holds shrinks in proportion to the
//! latency. A member sleeps a third of the session after its write wins, so the coordinator
//! removes it when its next write waits more than about two thirds of the session, which puts
//! the limit near 0.45 times the session timeout divided by the latency. The engine is the in-memory object store, whose conditional write is an e-tag put, on
//! one coordinator. A SQL engine, or several coordinators that share one group, can hold a
//! different number of members.
//!
//! `cg_latency.rs` checks one member's join, sync and heartbeat with network latency between the
//! client and the coordinator. This file delays storage instead, because the removal comes from
//! the race between storage writes.
//!
//! The test client has a session timeout of 10 s and a rebalance timeout of 60 s. Kafka's Java
//! client defaults to 45 s and 3 s heartbeats, so these limits apply to a client that sets a
//! 10 s session timeout.
//!
//! These tests are ignored, because each latency's sweep takes up to two hours. They print a
//! Markdown table, and fail only when the harness fails, because a removed member is a result.
//! An environment variable changes the sweep:
//!
//! - `NISSHI_GROUP_EVICTION_MEMBERS`: a comma-separated list of group sizes to run once in each
//!   scenario, instead of the search.
//!
//! [`handleHeartbeat`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L842-L889
//! [`completeAndScheduleNextHeartbeatExpiration`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1282-L1293
//! [`GroupConsumer`]: nisshi_sans_io::consumer::GroupConsumer

#![cfg(feature = "dynostore")]

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fmt::{self, Display},
    time::Duration,
};

use nisshi_broker::{
    Error, NODE_ID, Result,
    coordinator::group::{Coordinator as _, administrator::Controller},
    service::coordinator::services,
};
use nisshi_sans_io::{
    Body, DescribeGroupsResponse, ErrorCode, MetadataResponse,
    leave_group_request::MemberIdentity,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
};
use nisshi_service::{BytesFrameLayer, ConsumerGroupLayer, FrameBytesLayer, FrameRouteService};
use nisshi_storage::LatencyIntroducingStorage;
use rama::{Layer as _, Service};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinHandle,
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::common::memory_storage;

const MEMBERS_VAR: &str = "NISSHI_GROUP_EVICTION_MEMBERS";

/// The test client's session timeout. `ConsumerGroupLayer` does not pass its own session timeout
/// to the client, so the client always uses its default, and each run checks that it still does.
const SESSION_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a group may take to form, or to form again after a member leaves. A join phase can
/// last up to the client's rebalance timeout of 60 s, and the sync and first heartbeats follow
/// it.
const FORMATION_LIMIT: Duration = Duration::from_secs(120);

/// How many session timeouts each point watches a formed group for.
const OBSERVED_SESSIONS: u32 = 3;

const PARTITIONS: i32 = 32;
const FIRST_MEMBERS: usize = 8;
const MAX_MEMBERS: usize = 256;

/// How many more times the search runs each of the two group sizes at the boundary.
const BOUNDARY_REPEATS: usize = 3;

/// Sweeps group sizes at 50 ms per storage call.
#[ignore = "a measurement that takes up to two hours; run it with just measure-group-eviction"]
#[tokio::test(flavor = "multi_thread")]
async fn members_held_at_50ms() -> Result<()> {
    sweep(Duration::from_millis(50)).await
}

/// Sweeps group sizes at 100 ms per storage call.
#[ignore = "a measurement that takes up to two hours; run it with just measure-group-eviction"]
#[tokio::test(flavor = "multi_thread")]
async fn members_held_at_100ms() -> Result<()> {
    sweep(Duration::from_millis(100)).await
}

/// Sweeps group sizes at 250 ms per storage call.
#[ignore = "a measurement that takes up to two hours; run it with just measure-group-eviction"]
#[tokio::test(flavor = "multi_thread")]
async fn members_held_at_250ms() -> Result<()> {
    sweep(Duration::from_millis(250)).await
}

/// Finds the largest steady group that holds at `latency`, then checks whether groups of that
/// size and of half of it survive a member's clean leave.
///
/// The search doubles the group from [`FIRST_MEMBERS`] until a run does not hold, because a live
/// member is removed or the group does not form. It then halves the gap until it is at most an
/// eighth of the size that held, and at least 4. It runs the two sizes at the boundary
/// [`BOUNDARY_REPEATS`] more times, because one run is one draw of the race. The leave check uses
/// the largest size that held in every run.
async fn sweep(latency: Duration) -> Result<()> {
    let session = SESSION_TIMEOUT;
    println!("{}", Point::HEADER);

    if let Some(sizes) = fixed_sizes()? {
        for members in sizes {
            for scenario in [Scenario::Steady, Scenario::Leave] {
                _ = run(scenario, latency, session, members).await?;
            }
        }

        return Ok(());
    }

    // For each group size, whether every steady run of it held.
    let mut always_held = BTreeMap::new();
    let mut steady = async |members| -> Result<bool> {
        let held = run(Scenario::Steady, latency, session, members)
            .await?
            .held();
        _ = always_held
            .entry(members)
            .and_modify(|always| *always &= held)
            .or_insert(held);
        Ok(held)
    };

    let mut held = None;
    let mut removed = None;
    let mut members = FIRST_MEMBERS;

    loop {
        if steady(members).await? {
            held = Some(members);

            if members >= MAX_MEMBERS {
                break;
            }

            members = (members * 2).min(MAX_MEMBERS);
        } else {
            removed = Some(members);
            break;
        }
    }

    if let (Some(mut low), Some(mut high)) = (held, removed) {
        while high - low > (low / 8).max(4) {
            let middle = low + (high - low) / 2;

            if steady(middle).await? {
                low = middle;
            } else {
                high = middle;
            }
        }

        for _ in 0..BOUNDARY_REPEATS {
            _ = steady(low).await?;
            _ = steady(high).await?;
        }
    }

    let largest_always_held = always_held
        .iter()
        .rev()
        .find_map(|(members, always)| always.then_some(*members));

    if let Some(held) = largest_always_held {
        for members in [held, held / 2] {
            _ = run(Scenario::Leave, latency, session, members).await?;
        }
    }

    Ok(())
}

fn fixed_sizes() -> Result<Option<Vec<usize>>> {
    match env::var(MEMBERS_VAR) {
        Ok(value) if !value.is_empty() => value
            .split(',')
            .map(|size| {
                size.trim()
                    .parse()
                    .map_err(|error| Error::Message(format!("{MEMBERS_VAR}={value}: {error}")))
            })
            .collect::<Result<Vec<_>>>()
            .map(Some),
        _ => Ok(None),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Scenario {
    /// Every member stays in the group.
    Steady,

    /// After the group forms, one member sends `LeaveGroup`, and the others rejoin.
    Leave,
}

impl Display for Scenario {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Steady => "steady",
            Self::Leave => "one leaves",
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Outcome {
    /// No member got an unexpected answer while the test watched the formed group, and
    /// `DescribeGroups` listed every member that had not left after the watch.
    Held,

    /// A member got an unexpected answer, or `DescribeGroups` left out a live member, which shows
    /// that the coordinator removed a live member.
    Removed,

    /// The group did not form within [`FORMATION_LIMIT`].
    NotFormed,
}

/// The first sign of a removal: the API that showed it, and the error code of its answer if the
/// answer carried one.
#[derive(Clone, Copy, Debug)]
struct Signal {
    api: &'static str,
    error_code: Option<ErrorCode>,
}

/// One run of a scenario at one storage latency and group size.
#[derive(Debug)]
struct Point {
    scenario: Scenario,
    latency: Duration,
    session: Duration,
    members: usize,
    outcome: Outcome,
    first_signal: Option<Signal>,
    unknown_member_ids: usize,
    described_members: Option<usize>,
    formed_in: Option<Duration>,
    slowest_heartbeat: Duration,
}

impl Point {
    const HEADER: &str = "| scenario | latency | session | members | outcome | first unexpected \
                          answer | UNKNOWN_MEMBER_ID | members at end | formed in | slowest \
                          heartbeat answer |\n|---|---|---|---|---|---|---|---|---|---|";

    fn held(&self) -> bool {
        self.outcome == Outcome::Held
    }
}

impl Display for Point {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let first_signal = self
            .first_signal
            .map(|signal| match signal.error_code {
                Some(error_code) => format!("{} {error_code:?}", signal.api),
                None => String::from(signal.api),
            })
            .unwrap_or_else(|| String::from("-"));
        let described_members = self
            .described_members
            .map(|members| members.to_string())
            .unwrap_or_else(|| String::from("-"));
        let formed_in = self
            .formed_in
            .map(|formed_in| format!("{:.1} s", formed_in.as_secs_f64()))
            .unwrap_or_else(|| String::from("-"));

        write!(
            f,
            "| {} | {} ms | {} s | {} | {:?} | {first_signal} | {} | {described_members} | \
             {formed_in} | {} ms ({:.2} of session) |",
            self.scenario,
            self.latency.as_millis(),
            self.session.as_secs(),
            self.members,
            self.outcome,
            self.unknown_member_ids,
            self.slowest_heartbeat.as_millis(),
            self.slowest_heartbeat.as_secs_f64() / self.session.as_secs_f64(),
        )
    }
}

/// An answer that a member got from the coordinator.
#[derive(Debug)]
struct Answer {
    member: usize,
    api: &'static str,
    error_code: ErrorCode,
    member_id: Option<String>,
    generation_id: Option<i32>,

    /// How long the coordinator took to answer a heartbeat.
    heartbeat_wait: Option<Duration>,
}

/// What the test knows of one member from its answers.
#[derive(Clone, Debug, Default)]
struct MemberView {
    member_id: Option<String>,
    generation_id: Option<i32>,

    /// Whether a heartbeat got `NONE` after the member's last join.
    heartbeating: bool,
}

/// The members' views, built from their answers.
struct Group {
    members: Vec<MemberView>,
    left: BTreeSet<usize>,
    unknown_member_ids: usize,
    slowest_heartbeat: Duration,
}

impl Group {
    fn new(members: usize) -> Self {
        Self {
            members: vec![MemberView::default(); members],
            left: BTreeSet::new(),
            unknown_member_ids: 0,
            slowest_heartbeat: Duration::ZERO,
        }
    }

    fn record(&mut self, answer: &Answer) {
        if answer.error_code == ErrorCode::UnknownMemberId {
            self.unknown_member_ids += 1;
        }

        if let Some(wait) = answer.heartbeat_wait {
            self.slowest_heartbeat = self.slowest_heartbeat.max(wait);
        }

        let view = &mut self.members[answer.member];

        if answer.member_id.is_some() {
            view.member_id.clone_from(&answer.member_id);
        }

        match (answer.api, answer.error_code) {
            ("JoinGroup", ErrorCode::None) => {
                view.generation_id = answer.generation_id;
                view.heartbeating = false;
            }

            ("Heartbeat", ErrorCode::None) => view.heartbeating = view.generation_id.is_some(),

            (_, ErrorCode::None) => {}

            _ => view.heartbeating = false,
        }
    }

    /// Returns the generation that every member still in the group heartbeats in, if they all
    /// heartbeat in one.
    fn formed_generation(&self) -> Option<i32> {
        let mut generations = self
            .members
            .iter()
            .enumerate()
            .filter(|(member, _)| !self.left.contains(member))
            .map(|(_, view)| view.heartbeating.then_some(view.generation_id).flatten());

        let first = generations.next().flatten()?;
        generations
            .all(|generation| generation == Some(first))
            .then_some(first)
    }
}

/// Reads answers into `group` until `done` holds, or until `deadline`. Returns the first answer
/// whose error code `expected` rejects, if one comes first.
async fn watch(
    answers: &mut UnboundedReceiver<Answer>,
    group: &mut Group,
    expected: impl Fn(ErrorCode) -> bool,
    deadline: Instant,
    done: impl Fn(&Group) -> bool,
) -> Result<Watched> {
    while !done(group) {
        let answer = match timeout_at(deadline, answers.recv()).await {
            Ok(Some(answer)) => answer,
            Ok(None) => return Err(Error::Message(String::from("every member stopped"))),
            Err(_elapsed) => return Ok(Watched::Deadline),
        };

        group.record(&answer);

        if !expected(answer.error_code) {
            return Ok(Watched::Unexpected(Signal {
                api: answer.api,
                error_code: Some(answer.error_code),
            }));
        }
    }

    Ok(Watched::Done)
}

enum Watched {
    Done,
    Deadline,
    Unexpected(Signal),
}

/// Runs `scenario` once with a new group of `members` on a new engine whose every call takes
/// `latency`, prints its row, and returns it.
async fn run(
    scenario: Scenario,
    latency: Duration,
    session: Duration,
    members: usize,
) -> Result<Point> {
    let latency_ms = u64::try_from(latency.as_millis())
        .map_err(|error| Error::Message(format!("latency {latency:?}: {error}")))?;

    // A range of one value makes every storage call take exactly `latency`.
    let storage =
        LatencyIntroducingStorage::new(memory_storage(Uuid::now_v7().to_string(), NODE_ID).await?)
            .with_latency(latency_ms..latency_ms + 1);

    let controller = Controller::with_storage(storage)?;
    let route = services(FrameRouteService::<Error>::builder(), controller.clone())
        .and_then(|builder| builder.build().map_err(Into::into))?;

    let group_id = format!("eviction-{}", Uuid::now_v7());
    let metadata = MetadataResponse::default().topics(Some(vec![
        MetadataResponseTopic::default()
            .name(Some(String::from("t")))
            .partitions(Some(
                (0..PARTITIONS)
                    .map(|partition| {
                        MetadataResponsePartition::default().partition_index(partition)
                    })
                    .collect(),
            )),
    ]));

    let stop = CancellationToken::new();
    let (sender, mut answers) = unbounded_channel();

    let mut tasks = (0..members)
        .map(|member| {
            let service = (
                ConsumerGroupLayer::new(group_id.clone(), ["t"], metadata.clone()),
                FrameBytesLayer,
                BytesFrameLayer::default(),
            )
                .into_layer(route.clone());

            let client_session = service.session_timeout()?;
            if client_session != session {
                return Err(Error::Message(format!(
                    "the client's session timeout is {client_session:?}, not {session:?}"
                )));
            }

            let token = stop.child_token();
            let task = tokio::spawn(member_loop(
                member,
                service,
                session,
                sender.clone(),
                token.clone(),
            ));
            Ok((Some(task), token))
        })
        .collect::<Result<Vec<_>>>()?;
    drop(sender);

    let started = Instant::now();
    let mut group = Group::new(members);
    let mut point = Point {
        scenario,
        latency,
        session,
        members,
        outcome: Outcome::NotFormed,
        first_signal: None,
        unknown_member_ids: 0,
        described_members: None,
        formed_in: None,
        slowest_heartbeat: Duration::ZERO,
    };

    // Before the group forms, a member can get UNKNOWN_MEMBER_ID when its pending member id
    // expires, or when it misses the sync deadline, so the search counts those answers but does
    // not stop on them.
    let formed = watch(
        &mut answers,
        &mut group,
        |_| true,
        started + FORMATION_LIMIT,
        |group| group.formed_generation().is_some(),
    )
    .await?;

    if matches!(formed, Watched::Done) {
        point.formed_in = Some(started.elapsed());
        group.slowest_heartbeat = Duration::ZERO;

        point.outcome = match observe(
            scenario,
            &controller,
            &group_id,
            &mut tasks,
            &mut answers,
            &mut group,
            session,
        )
        .await?
        {
            Some(signal) => {
                point.first_signal = Some(signal);
                Outcome::Removed
            }

            None => Outcome::Held,
        };
    }

    // DescribeGroups removes each member whose session timeout has expired before it answers. It
    // runs while the members still send heartbeats, so a missing member is one whose writes kept
    // losing until the end of the watch, not one that the test stopped.
    let described = described_members(&controller, &group_id).await?;
    point.described_members = Some(described);

    let expected_members = match scenario {
        Scenario::Steady => members,
        Scenario::Leave => members - 1,
    };

    if point.outcome == Outcome::Held && described < expected_members {
        point.outcome = Outcome::Removed;
        point.first_signal = Some(Signal {
            api: "DescribeGroups member missing",
            error_code: None,
        });
    }

    stop.cancel();
    for task in tasks.into_iter().filter_map(|(task, _)| task) {
        task.await
            .map_err(|error| Error::Message(format!("member task: {error}")))??;
    }

    point.unknown_member_ids = group.unknown_member_ids;
    point.slowest_heartbeat = group.slowest_heartbeat;

    println!("{point}");
    Ok(point)
}

/// Watches a formed group for [`OBSERVED_SESSIONS`] session timeouts, after one member leaves in
/// [`Scenario::Leave`]. Returns the first answer that shows a removal.
async fn observe(
    scenario: Scenario,
    controller: &Controller<impl nisshi_storage::Storage + Clone>,
    group_id: &str,
    tasks: &mut [(Option<JoinHandle<Result<()>>>, CancellationToken)],
    answers: &mut UnboundedReceiver<Answer>,
    group: &mut Group,
    session: Duration,
) -> Result<Option<Signal>> {
    if scenario == Scenario::Leave {
        let before = group.formed_generation();
        let leaver = 0;

        // The leaver's client stops before its `LeaveGroup`, as a closing consumer does, so that
        // it sends no request after it leaves.
        tasks[leaver].1.cancel();
        if let Some(task) = tasks[leaver].0.take() {
            task.await
                .map_err(|error| Error::Message(format!("member task: {error}")))??;
        }

        let member_id = group.members[leaver]
            .member_id
            .clone()
            .ok_or_else(|| Error::Message(String::from("the leaver has no member id")))?;
        _ = group.left.insert(leaver);

        _ = controller
            .leave(
                group_id,
                None,
                Some(&[MemberIdentity::default()
                    .member_id(member_id)
                    .reason(Some(String::from("the consumer is being closed")))]),
            )
            .await?;

        // The others learn of the rebalance from a heartbeat, and rejoin.
        let rejoined = watch(
            answers,
            group,
            |error_code| matches!(error_code, ErrorCode::None | ErrorCode::RebalanceInProgress),
            Instant::now() + FORMATION_LIMIT,
            |group| {
                group
                    .formed_generation()
                    .is_some_and(|generation| Some(generation) > before)
            },
        )
        .await?;

        match rejoined {
            Watched::Done => {}
            Watched::Unexpected(signal) => return Ok(Some(signal)),
            Watched::Deadline => {
                return Ok(Some(Signal {
                    api: "rejoin deadline",
                    error_code: None,
                }));
            }
        }
    }

    let watched = watch(
        answers,
        group,
        |error_code| error_code == ErrorCode::None,
        Instant::now() + session * OBSERVED_SESSIONS,
        |_| false,
    )
    .await?;

    Ok(match watched {
        Watched::Unexpected(signal) => Some(signal),
        Watched::Done | Watched::Deadline => None,
    })
}

/// Sends each request that the member's client makes and reports each answer, until `stop`.
async fn member_loop<S>(
    member: usize,
    service: S,
    session: Duration,
    answers: UnboundedSender<Answer>,
    stop: CancellationToken,
) -> Result<()>
where
    S: Service<Option<Body>, Output = Body, Error = Error>,
{
    // The client waits a third of its session timeout after each heartbeat answer, inside
    // `serve`, so the coordinator's share of a heartbeat is the rest.
    let heartbeat_pause = session / 3;
    let mut next = None;

    loop {
        let sent = Instant::now();
        let body = tokio::select! {
            () = stop.cancelled() => return Ok(()),
            body = service.serve(next.take()) => body?,
        };
        let elapsed = sent.elapsed();

        let answer = match &body {
            Body::JoinGroupResponse(response) => Answer {
                member,
                api: "JoinGroup",
                error_code: ErrorCode::try_from(response.error_code)?,
                member_id: Some(response.member_id.clone()).filter(|id| !id.is_empty()),
                generation_id: Some(response.generation_id),
                heartbeat_wait: None,
            },

            Body::SyncGroupResponse(response) => Answer {
                member,
                api: "SyncGroup",
                error_code: ErrorCode::try_from(response.error_code)?,
                member_id: None,
                generation_id: None,
                heartbeat_wait: None,
            },

            Body::HeartbeatResponse(response) => Answer {
                member,
                api: "Heartbeat",
                error_code: ErrorCode::try_from(response.error_code)?,
                member_id: None,
                generation_id: None,
                heartbeat_wait: Some(elapsed.saturating_sub(heartbeat_pause)),
            },

            otherwise => {
                return Err(Error::Message(format!(
                    "member {member} got {}",
                    otherwise.api_name()
                )));
            }
        };

        // The test has stopped reading when the receiver is gone.
        if answers.send(answer).is_err() {
            return Ok(());
        }

        next = Some(body);
    }
}

async fn described_members(
    controller: &Controller<impl nisshi_storage::Storage + Clone>,
    group_id: &str,
) -> Result<usize> {
    let response: DescribeGroupsResponse = controller
        .describe_groups(Some(&[group_id.to_owned()]), false)
        .await
        .and_then(|body| TryInto::try_into(body).map_err(Into::into))?;

    Ok(response
        .groups
        .unwrap_or_default()
        .first()
        .and_then(|group| group.members.as_ref())
        .map_or(0, Vec::len))
}
