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
//! client sends one request at a time and waits a third of its session only after a successful
//! heartbeat reply. The next heartbeat has about two thirds of a session to win a write. The
//! number of retries varies with contention. These measurements apply to one coordinator on
//! the in-memory object store, whose conditional write is an e-tag put. A SQL engine or several
//! coordinators sharing a group can hold a different number of members.
//!
//! `cg_latency.rs` checks one member's join, sync and heartbeat with network latency between the
//! client and the coordinator. This file delays storage instead, because the removal comes from
//! the race between storage writes.
//!
//! The test client has a session timeout of 10 s and a rebalance timeout of 60 s. Kafka's Java
//! client defaults to 45 s and 3 s heartbeats, so these limits apply to a client that sets a
//! 10 s session timeout.
//!
//! The three sweeps are ignored because each takes up to two hours. They print a Markdown
//! table and fail only when the harness fails. A removed member is a measurement.
//! An environment variable changes the sweep:
//!
//! - `NISSHI_GROUP_EVICTION_MEMBERS`: a comma-separated list of sizes (at least two members each)
//!   to run once per scenario instead of the search.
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
    Body, DescribeGroupsResponse, ErrorCode, Frame, FrameInput, LeaveGroupResponse,
    MetadataResponse,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
};
use nisshi_service::{BytesFrameLayer, ConsumerGroupLayer, FrameBytesLayer, FrameRouteService};
use nisshi_storage::{LatencyIntroducingStorage, Storage};
use nisshi_storage_integration_test::group;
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

/// The test client's session timeout. The test leaves the timeout unset on
/// [`ConsumerGroupLayer`], so each run checks for the client's default of 10 s.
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
/// member is removed or the group does not form. It halves the gap until it is at most the
/// larger of four members and one eighth of the lower size. It runs both boundary sizes
/// [`BOUNDARY_REPEATS`] more times, because one run is one draw of the race. The leave check uses
/// the largest size that held in every run.
async fn sweep(latency: Duration) -> Result<()> {
    println!("{}", Point::HEADER);

    if let Some(sizes) = fixed_sizes()? {
        for members in sizes {
            for scenario in [Scenario::Steady, Scenario::Leave] {
                _ = run(scenario, latency, members).await?;
            }
        }

        return Ok(());
    }

    let mut always_held = BTreeMap::new();
    let mut held = None;
    let mut removed = None;
    let mut members = FIRST_MEMBERS;

    loop {
        if run_steady(latency, members, &mut always_held).await? {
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

            if run_steady(latency, middle, &mut always_held).await? {
                low = middle;
            } else {
                high = middle;
            }
        }

        for _ in 0..BOUNDARY_REPEATS {
            _ = run_steady(latency, low, &mut always_held).await?;
            _ = run_steady(latency, high, &mut always_held).await?;
        }
    }

    let largest_always_held = always_held
        .iter()
        .rev()
        .find_map(|(members, always)| always.then_some(*members));

    if let Some(held) = largest_always_held {
        for members in [held, held / 2] {
            _ = run(Scenario::Leave, latency, members).await?;
        }
    }

    Ok(())
}

async fn run_steady(
    latency: Duration,
    members: usize,
    always_held: &mut BTreeMap<usize, bool>,
) -> Result<bool> {
    let held = run(Scenario::Steady, latency, members).await?.held();
    _ = always_held
        .entry(members)
        .and_modify(|always| *always &= held)
        .or_insert(held);
    Ok(held)
}

fn fixed_sizes() -> Result<Option<Vec<usize>>> {
    match env::var(MEMBERS_VAR) {
        Ok(value) if !value.is_empty() => parse_sizes(&value).map(Some),
        _ => Ok(None),
    }
}

fn parse_sizes(value: &str) -> Result<Vec<usize>> {
    value
        .split(',')
        .map(|size| {
            let members = size
                .trim()
                .parse::<usize>()
                .map_err(|error| Error::Message(format!("{MEMBERS_VAR}={value}: {error}")))?;
            if members < 2 {
                return Err(Error::Message(format!(
                    "{MEMBERS_VAR}={value}: at least two members are needed for one to leave"
                )));
            }
            Ok(members)
        })
        .collect()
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

    LeaveFailed,
    RejoinTimeout,
}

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
    slowest_heartbeat: Option<Duration>,
}

impl Point {
    const HEADER: &str = "| scenario | latency | session | members | outcome | first signal | \
                          UNKNOWN_MEMBER_ID (including formation) | members at end | formed in | \
                          slowest heartbeat reply after formation |\n\
                          |---|---|---|---|---|---|---|---|---|---|";

    fn new(scenario: Scenario, latency: Duration, members: usize) -> Self {
        Self {
            scenario,
            latency,
            session: SESSION_TIMEOUT,
            members,
            outcome: Outcome::NotFormed,
            first_signal: None,
            unknown_member_ids: 0,
            described_members: None,
            formed_in: None,
            slowest_heartbeat: None,
        }
    }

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

        let slowest = self
            .slowest_heartbeat
            .map(|wait| {
                format!(
                    "{} ms ({:.2} of session)",
                    wait.as_millis(),
                    wait.as_secs_f64() / self.session.as_secs_f64()
                )
            })
            .unwrap_or_else(|| String::from("-"));

        write!(
            f,
            "| {} | {} ms | {} s | {} | {:?} | {first_signal} | {} | {described_members} | \
             {formed_in} | {slowest} |",
            self.scenario,
            self.latency.as_millis(),
            self.session.as_secs(),
            self.members,
            self.outcome,
            self.unknown_member_ids,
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
    slowest_heartbeat: Option<Duration>,
}

impl Group {
    fn new(members: usize) -> Self {
        Self {
            members: vec![MemberView::default(); members],
            left: BTreeSet::new(),
            unknown_member_ids: 0,
            slowest_heartbeat: None,
        }
    }

    fn record(&mut self, answer: &Answer) {
        if answer.error_code == ErrorCode::UnknownMemberId {
            self.unknown_member_ids += 1;
        }

        if let Some(wait) = answer.heartbeat_wait {
            self.slowest_heartbeat = self.slowest_heartbeat.max(Some(wait));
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

#[derive(Debug)]
enum Watched {
    Done,
    Deadline,
    Unexpected(Signal),
}

/// Runs `scenario` once with a new group of `members` on a new engine whose every call takes
/// `latency`, prints its row, and returns it.
async fn run(scenario: Scenario, latency: Duration, members: usize) -> Result<Point> {
    let latency_ms = u64::try_from(latency.as_millis())
        .map_err(|error| Error::Message(format!("latency {latency:?}: {error}")))?;

    // A range of one value makes every storage call take exactly `latency`.
    let storage =
        LatencyIntroducingStorage::new(memory_storage(Uuid::now_v7().to_string(), NODE_ID).await?)
            .with_latency(latency_ms..latency_ms + 1);

    let mut controller = Controller::with_storage(storage)?;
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

    let mut point = Point::new(scenario, latency, members);
    let mut tasks = (0..members)
        .map(|member| {
            let service = ConsumerGroupLayer::new(group_id.clone(), ["t"], metadata.clone())
                .into_layer(ReportAnswers {
                    member,
                    answers: sender.clone(),
                    inner: (FrameBytesLayer, BytesFrameLayer::default()).into_layer(route.clone()),
                });

            let client_session = service.session_timeout()?;
            if client_session != point.session {
                return Err(Error::Message(format!(
                    "the client's session timeout is {client_session:?}, expected {:?}",
                    point.session
                )));
            }

            let token = stop.child_token();
            let task = tokio::spawn(member_loop(service, token.clone()));
            Ok(MemberTask {
                task: Some(task),
                stop: token,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    drop(sender);

    let measured = point
        .measure(&mut controller, &group_id, &mut tasks, &mut answers)
        .await;

    stop.cancel();
    point.finish(tasks, measured).await?;
    println!("{point}");
    Ok(point)
}

struct MemberTask {
    task: Option<JoinHandle<Result<()>>>,
    stop: CancellationToken,
}

impl MemberTask {
    async fn join(&mut self) -> Result<()> {
        if let Some(task) = self.task.take() {
            task.await??;
        }
        Ok(())
    }
}

impl Point {
    /// Reports a member failure before a measurement error because the last failure closes
    /// the answers channel and can hide the cause.
    async fn finish(&self, tasks: Vec<MemberTask>, measured: Result<()>) -> Result<()> {
        let mut failure = None;
        for (member, mut task) in tasks.into_iter().enumerate() {
            if let Err(error) = task.join().await {
                _ = failure.get_or_insert_with(|| format!("member {member}: {error}"));
            }
        }
        failure
            .map_or_else(|| measured.map_err(|error| error.to_string()), Err)
            .map_err(|error| {
                Error::Message(format!(
                    "{}, {:?}, {} members: {error}",
                    self.scenario, self.latency, self.members
                ))
            })
    }

    async fn measure(
        &mut self,
        controller: &mut Controller<impl Storage + Clone>,
        group_id: &str,
        tasks: &mut [MemberTask],
        answers: &mut UnboundedReceiver<Answer>,
    ) -> Result<()> {
        let started = Instant::now();
        let mut group = Group::new(self.members);

        // Before formation a pending member ID can expire, or a member can miss the sync
        // deadline. Count UNKNOWN_MEMBER_ID then without ending the run.
        let formed = watch(
            answers,
            &mut group,
            |_| true,
            started + FORMATION_LIMIT,
            |group| group.formed_generation().is_some(),
        )
        .await?;

        if matches!(formed, Watched::Done) {
            self.formed_in = Some(started.elapsed());
            group.slowest_heartbeat = None;
            self.observe(controller, group_id, tasks, answers, &mut group)
                .await?;
            self.slowest_heartbeat = group.slowest_heartbeat;
        } else {
            self.first_signal = Some(Signal {
                api: "formation deadline",
                error_code: None,
            });
        }
        self.unknown_member_ids = group.unknown_member_ids;

        // DescribeGroups expires stale members. Keep sending heartbeats during the lookup
        // so that stopping the test cannot cause an eviction.
        let response: DescribeGroupsResponse = controller
            .describe_groups(Some(&[group_id.to_owned()]), false)
            .await?
            .try_into()?;
        let described = described_members(&response, group_id)?;
        self.described_members = Some(described);
        if self.held() && described < self.members - group.left.len() {
            self.outcome = Outcome::Removed;
            self.first_signal = Some(Signal {
                api: "DescribeGroups member missing",
                error_code: None,
            });
        }
        Ok(())
    }

    async fn observe(
        &mut self,
        controller: &mut Controller<impl Storage + Clone>,
        group_id: &str,
        tasks: &mut [MemberTask],
        answers: &mut UnboundedReceiver<Answer>,
        group: &mut Group,
    ) -> Result<()> {
        if self.scenario == Scenario::Leave {
            let leaver = 0;

            // Stop the client first so it sends no request after it leaves.
            tasks[leaver].stop.cancel();
            tasks[leaver].join().await?;
            let member_id = group.members[leaver]
                .member_id
                .as_deref()
                .ok_or_else(|| Error::Message(String::from("the leaver has no member id")))?;
            let response = group::leave(controller, group_id, member_id, None).await?;
            if let Some(signal) = leave_failure(&response, member_id)? {
                if signal.error_code == Some(ErrorCode::UnknownMemberId) {
                    group.unknown_member_ids += 1;
                }
                // Heartbeats continue after the leave fails. Later replies fall outside the sample.
                for _ in 0..answers.len() {
                    let Ok(answer) = answers.try_recv() else {
                        break;
                    };
                    group.record(&answer);
                }
                self.outcome = Outcome::LeaveFailed;
                self.first_signal = Some(signal);
                return Ok(());
            }
            let before = group.formed_generation();
            _ = group.left.insert(leaver);

            if !self.wait_for_rejoin(answers, group, before).await? {
                return Ok(());
            }
        }

        let watched = watch(
            answers,
            group,
            |code| code == ErrorCode::None,
            Instant::now() + self.session * OBSERVED_SESSIONS,
            |_| false,
        )
        .await?;

        if let Watched::Unexpected(signal) = watched {
            self.outcome = Outcome::Removed;
            self.first_signal = Some(signal);
        } else {
            self.outcome = Outcome::Held;
        }
        Ok(())
    }

    async fn wait_for_rejoin(
        &mut self,
        answers: &mut UnboundedReceiver<Answer>,
        group: &mut Group,
        before: Option<i32>,
    ) -> Result<bool> {
        let rejoined = watch(
            answers,
            group,
            |code| matches!(code, ErrorCode::None | ErrorCode::RebalanceInProgress),
            Instant::now() + FORMATION_LIMIT,
            |group| {
                group
                    .formed_generation()
                    .is_some_and(|generation| Some(generation) > before)
            },
        )
        .await?;

        match rejoined {
            Watched::Done => Ok(true),
            Watched::Unexpected(signal) => {
                self.outcome = Outcome::Removed;
                self.first_signal = Some(signal);
                Ok(false)
            }
            Watched::Deadline => {
                self.outcome = Outcome::RejoinTimeout;
                self.first_signal = Some(Signal {
                    api: "rejoin deadline",
                    error_code: None,
                });
                Ok(false)
            }
        }
    }
}

fn leave_failure(response: &LeaveGroupResponse, member_id: &str) -> Result<Option<Signal>> {
    let mut code = ErrorCode::try_from(response.error_code)?;
    if code == ErrorCode::None {
        let Some(member) = response
            .members
            .iter()
            .flatten()
            .find(|member| member.member_id == member_id)
        else {
            return Ok(Some(Signal {
                api: "LeaveGroup member missing",
                error_code: None,
            }));
        };
        code = ErrorCode::try_from(member.error_code)?;
    }
    Ok((code != ErrorCode::None).then_some(Signal {
        api: "LeaveGroup",
        error_code: Some(code),
    }))
}

fn described_members(response: &DescribeGroupsResponse, group_id: &str) -> Result<usize> {
    let group = response
        .groups
        .iter()
        .flatten()
        .find(|group| group.group_id == group_id)
        .ok_or_else(|| Error::Message(format!("DescribeGroups omitted {group_id}")))?;
    let code = ErrorCode::try_from(group.error_code)?;
    if code != ErrorCode::None {
        return Err(Error::Message(format!(
            "DescribeGroups for {group_id} returned {code:?}"
        )));
    }
    group.members.as_ref().map(Vec::len).ok_or_else(|| {
        Error::Message(format!(
            "DescribeGroups omitted the member list for {group_id}"
        ))
    })
}

async fn member_loop(
    service: impl Service<Option<Body>, Output = Body, Error = Error>,
    stop: CancellationToken,
) -> Result<()> {
    let mut next = None;
    loop {
        tokio::select! {
            () = stop.cancelled() => return Ok(()),
            body = service.serve(next.take()) => next = Some(body?),
        }
    }
}

/// Reports each reply as soon as it arrives. The client pauses for a third of the session
/// only after a successful heartbeat. If the watch ends during that pause, waiting for the
/// client would make the observer miss the reply.
struct ReportAnswers<S> {
    member: usize,
    answers: UnboundedSender<Answer>,
    inner: S,
}

impl<S> Service<FrameInput> for ReportAnswers<S>
where
    S: Service<FrameInput, Output = Frame, Error = Error>,
{
    type Output = Frame;
    type Error = Error;

    async fn serve(&self, input: FrameInput) -> Result<Frame> {
        let sent = Instant::now();
        let frame = self.inner.serve(input).await?;
        let elapsed = sent.elapsed();
        let member = self.member;
        let answer = match &frame.body {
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
                heartbeat_wait: Some(elapsed),
            },

            otherwise => {
                return Err(Error::Message(format!(
                    "member {member} got {}",
                    otherwise.api_name()
                )));
            }
        };

        _ = self.answers.send(answer);
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use nisshi_sans_io::{
        Header, HeartbeatResponse, describe_groups_response::DescribedGroup,
        leave_group_response::MemberResponse,
    };
    use rama::service::service_fn;

    use super::*;

    #[test]
    fn fixed_sizes_require_a_survivor_in_every_group() -> Result<()> {
        assert_eq!(vec![2, 8], parse_sizes("2, 8")?);
        for sizes in ["0", "1,8", "8,1", "8,"] {
            assert!(parse_sizes(sizes).is_err(), "{sizes}");
        }
        Ok(())
    }

    #[test]
    fn leave_requires_success_for_both_the_request_and_the_leaver() -> Result<()> {
        let member = MemberResponse::default().member_id("leaver".into());
        let accepted = LeaveGroupResponse::default().members(Some(vec![member.clone()]));
        assert!(leave_failure(&accepted, "leaver")?.is_none());
        assert!(leave_failure(&accepted, "other")?.is_some());

        let rejected = accepted.error_code(ErrorCode::NotCoordinator.into());
        assert_eq!(
            Some(ErrorCode::NotCoordinator),
            leave_failure(&rejected, "leaver")?.unwrap().error_code
        );

        let expired = LeaveGroupResponse::default().members(Some(vec![
            member.error_code(ErrorCode::UnknownMemberId.into()),
        ]));
        assert_eq!(
            Some(ErrorCode::UnknownMemberId),
            leave_failure(&expired, "leaver")?.unwrap().error_code
        );
        Ok(())
    }

    #[test]
    fn only_a_successful_lookup_can_report_an_empty_group() -> Result<()> {
        let missing = DescribedGroup::default().group_id("g".into()).members(None);
        let empty = missing.clone().members(Some(vec![]));
        let failed = empty
            .clone()
            .error_code(ErrorCode::CoordinatorNotAvailable.into());
        for groups in [None, Some(vec![missing]), Some(vec![failed])] {
            assert!(
                described_members(&DescribeGroupsResponse::default().groups(groups), "g").is_err()
            );
        }
        let response = DescribeGroupsResponse::default().groups(Some(vec![empty]));
        assert!(described_members(&response, "other").is_err());
        assert_eq!(0, described_members(&response, "g")?);
        Ok(())
    }

    #[tokio::test]
    async fn rejected_leave_keeps_queued_survivor_heartbeats() -> Result<()> {
        let storage = memory_storage(Uuid::now_v7().to_string(), NODE_ID).await?;
        let mut controller = Controller::with_storage(storage)?;
        let mut point = Point::new(Scenario::Leave, Duration::ZERO, 3);
        let mut group = Group::new(point.members);
        // The coordinator has no record of the leaver, so it rejects the leave.
        group.members[0].member_id = Some("leaver".into());
        let mut tasks = [MemberTask {
            task: None,
            stop: CancellationToken::new(),
        }];
        let (sender, mut answers) = unbounded_channel();
        for (member, error_code, wait) in [
            (1, ErrorCode::UnknownMemberId, 10),
            (2, ErrorCode::None, 20),
        ] {
            sender
                .send(Answer {
                    member,
                    api: "Heartbeat",
                    error_code,
                    member_id: None,
                    generation_id: None,
                    heartbeat_wait: Some(Duration::from_millis(wait)),
                })
                .unwrap();
        }

        point
            .observe(&mut controller, "g", &mut tasks, &mut answers, &mut group)
            .await?;

        assert_eq!(Outcome::LeaveFailed, point.outcome);
        assert_matches!(
            point.first_signal,
            Some(Signal {
                api: "LeaveGroup",
                error_code: Some(ErrorCode::UnknownMemberId),
            })
        );
        // Both the leaver and one survivor got UNKNOWN_MEMBER_ID.
        assert_eq!(2, group.unknown_member_ids);
        assert_eq!(Some(Duration::from_millis(20)), group.slowest_heartbeat);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn rejoin_deadline_has_its_own_outcome_without_a_heartbeat_sample() -> Result<()> {
        let mut point = Point::new(Scenario::Leave, Duration::from_millis(50), 2);
        let (_sender, mut answers) = unbounded_channel();
        let mut group = Group::new(2);
        _ = group.left.insert(0);
        assert!(
            !point
                .wait_for_rejoin(&mut answers, &mut group, Some(1))
                .await?
        );
        assert_eq!(Outcome::RejoinTimeout, point.outcome);
        assert!(point.to_string().ends_with("| - |"));
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn observer_records_a_successful_heartbeat_before_the_client_returns() -> Result<()> {
        let (sender, mut answers) = unbounded_channel();
        let service = ConsumerGroupLayer::new("g", ["t"], MetadataResponse::default()).into_layer(
            ReportAnswers {
                member: 0,
                answers: sender,
                // Skip group setup by answering the first request with a successful heartbeat.
                inner: service_fn(|_: FrameInput| async {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    Ok::<_, Error>(Frame {
                        size: 0,
                        header: Header::Response { correlation_id: 0 },
                        body: HeartbeatResponse::default()
                            .error_code(ErrorCode::None.into())
                            .into(),
                    })
                }),
            },
        );

        let mut group = Group::new(1);
        // The reply arrives inside the watch, but the client pause ends outside it.
        let deadline = Instant::now() + Duration::from_secs(2);
        let watched = tokio::select! {
            reply = service.serve(None) => panic!("client returned first: {reply:?}"),
            watched = watch(
                &mut answers,
                &mut group,
                |code| code == ErrorCode::None,
                deadline,
                |group| group.slowest_heartbeat.is_some(),
            ) => watched?,
        };
        assert_matches!(watched, Watched::Done);
        assert_eq!(Some(Duration::from_secs(1)), group.slowest_heartbeat);
        Ok(())
    }

    #[tokio::test]
    async fn member_failure_survives_channel_closure_with_run_details() {
        let point = Point::new(Scenario::Leave, Duration::from_millis(50), 2);
        let (sender, mut answers) = unbounded_channel::<Answer>();
        let task = tokio::spawn(async move {
            drop(sender);
            Err(Error::Api(ErrorCode::NotCoordinator))
        });
        let mut group = Group::new(2);
        let measured = watch(
            &mut answers,
            &mut group,
            |_| true,
            Instant::now() + FORMATION_LIMIT,
            |_| false,
        )
        .await
        .map(|_| ());
        let tasks = vec![MemberTask {
            task: Some(task),
            stop: CancellationToken::new(),
        }];
        let error = point.finish(tasks, measured).await.unwrap_err().to_string();
        for detail in ["one leaves", "50ms", "2 members", "NotCoordinator"] {
            assert!(error.contains(detail), "{error}");
        }
    }
}
