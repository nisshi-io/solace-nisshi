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

//! Runs coordinator requests against one group's state machine on a [`ReplayClock`], as
//! `Controller` runs them, without storage and without waiting.

use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use nisshi_broker::coordinator::group::{
    OffsetCommit,
    administrator::{GroupCoordinatorConfig, JoinRequest, Reply, SyncRequest, Wrapper},
};
use nisshi_sans_io::ErrorCode;
use nisshi_storage::GroupDetail;

use super::{
    clock::ReplayClock,
    request::{Answer, Join, Request},
    steps,
};
use crate::consumer_scenario::recording::{Direction, Recording};

/// The longest time from a request to its answer that the replay treats as the time the
/// coordinator took to process it. A longer one means that the coordinator held the request.
///
/// The faithful replay steps a request at the time the proxy received it, and the coordinator
/// read its clock somewhere between that and the answer. So when a deadline falls that close to
/// a request, the replay may see the other side of it. The retries of [`Replay::run`] look only
/// inside this window: a retry inside a hold would test the replay's own deadline instead.
const PROCESSING_LIMIT: Duration = Duration::from_millis(100);

/// The step from a deadline that the state machine does not act on at that exact time to the
/// next time the replay settles the group. `Controller` wakes at a deadline, and reads the
/// group again a little later if nothing changed.
const AFTER_DEADLINE: Duration = Duration::from_millis(1);

/// How many deadlines in a row may pass with no change before the replay stops waking held
/// requests at deadlines, until the next request.
const IDLE_DEADLINE_LIMIT: usize = 10;

/// A coordinator request of a recording, or one that a probe makes up.
#[derive(Clone, Debug)]
pub(crate) struct Call {
    pub(crate) client_id: String,
    pub(crate) connection: Option<u64>,
    /// When the proxy received the request.
    pub(crate) sent: Duration,
    /// When the proxy received the answer, or `None` for a request that got none.
    pub(crate) answered: Option<Duration>,
    pub(crate) request: Request,
    /// The answer that the client received, or `None` for a request that a probe makes up.
    pub(crate) recorded: Option<Answer>,
}

impl Call {
    /// Returns a request that a probe makes up, which has no recorded answer to compare.
    pub(crate) fn made_up(client_id: &str, sent: Duration, request: Request) -> Self {
        Self {
            client_id: client_id.to_owned(),
            connection: None,
            sent,
            answered: None,
            request,
            recorded: None,
        }
    }

    /// Returns how long the coordinator took to answer the request, when it answered within
    /// [`PROCESSING_LIMIT`].
    fn processing_window(&self) -> Option<Duration> {
        self.answered
            .map(|answered| answered.saturating_sub(self.sent))
            .filter(|window| *window <= PROCESSING_LIMIT)
    }

    fn describe(&self) -> String {
        format!(
            "{} {} at {:?}",
            self.client_id,
            self.request.name(),
            self.sent
        )
    }
}

/// Returns the coordinator requests of `recording` with their answers, in the order the proxy
/// received them.
///
/// A request answered `COORDINATOR_NOT_AVAILABLE` or `COORDINATOR_LOAD_IN_PROGRESS` is left out:
/// the scenarios inject those faults around the state machine, so the request never changed the
/// group.
pub(crate) fn calls(recording: &Recording) -> Result<Vec<Call>> {
    let mut answers = BTreeMap::new();
    for exchange in recording.exchanges() {
        if exchange.direction == Direction::Response {
            _ = answers.insert((exchange.connection, exchange.correlation_id), exchange);
        }
    }

    let mut calls = Vec::new();
    for exchange in recording.exchanges() {
        if exchange.direction != Direction::Request {
            continue;
        }
        let Some(request) = Request::decode(
            exchange.api_key,
            exchange.api_version,
            exchange.client_id.as_deref(),
            exchange.body(),
        )
        .with_context(|| format!("reading a request at {:?}", exchange.time))?
        else {
            continue;
        };
        let answer = answers.get(&(exchange.connection, exchange.correlation_id));
        let recorded = answer
            .map(|answer| {
                Answer::decode(exchange.api_key, answer.body())
                    .map(|answer| answer.for_version(exchange.api_version))
            })
            .transpose()
            .with_context(|| format!("reading an answer to the request at {:?}", exchange.time))?;
        if recorded.as_ref().is_some_and(|answer| {
            matches!(
                answer.error_code(),
                ErrorCode::CoordinatorNotAvailable | ErrorCode::CoordinatorLoadInProgress
            )
        }) {
            continue;
        }
        calls.push(Call {
            client_id: exchange.client_id.clone().unwrap_or_default(),
            connection: Some(exchange.connection),
            sent: exchange.time,
            answered: answer.map(|answer| answer.time),
            request,
            recorded,
        });
    }
    // The proxy stamps a request before it waits to write it, so the file's order can differ
    // from the order of the times.
    calls.sort_by_key(|call| call.sent);
    Ok(calls)
}

/// The recorded member ids and the ids that the replay gave the same members.
///
/// The coordinator makes each member id from the client id and a random UUID, so the replay's
/// ids differ from the recording's, and the replay renames each recorded request.
#[derive(Clone, Debug, Default)]
struct MemberIds {
    replayed: BTreeMap<String, String>,
    recorded: BTreeMap<String, String>,
}

impl MemberIds {
    /// Pairs `recorded` with `replayed`, or fails when either is already paired with another.
    fn pair(&mut self, recorded: &str, replayed: &str) -> Result<()> {
        if recorded.is_empty() && replayed.is_empty() {
            return Ok(());
        }
        let known = (self.replayed.get(recorded), self.recorded.get(replayed));
        match known {
            (None, None) => {
                _ = self
                    .replayed
                    .insert(recorded.to_owned(), replayed.to_owned());
                _ = self
                    .recorded
                    .insert(replayed.to_owned(), recorded.to_owned());
                Ok(())
            }
            (Some(known), _) if known == replayed => Ok(()),
            _ => bail!(
                "the recorded member id {recorded:?} and the replayed {replayed:?} name different \
                 members"
            ),
        }
    }

    /// Returns the replay's id of the member that the recording calls `recorded`.
    fn replayed(&self, recorded: &str) -> String {
        self.replayed
            .get(recorded)
            .cloned()
            .unwrap_or_else(|| recorded.to_owned())
    }

    /// Pairs the member ids of a recorded answer with those of the replayed one.
    fn pair_answers(&mut self, recorded: &Answer, replayed: &Answer) -> Result<()> {
        if let (
            Answer::Join {
                member_id: recorded_id,
                leader: recorded_leader,
                members: recorded_members,
                ..
            },
            Answer::Join {
                member_id: replayed_id,
                leader: replayed_leader,
                members: replayed_members,
                ..
            },
        ) = (recorded, replayed)
        {
            self.pair(recorded_id, replayed_id)?;
            self.pair(recorded_leader, replayed_leader)?;
            if recorded_members.len() == replayed_members.len() {
                for (recorded, replayed) in recorded_members.iter().zip(replayed_members) {
                    self.pair(&recorded.member_id, &replayed.member_id)?;
                }
            }
        }
        Ok(())
    }

    /// Returns `answer` with each replayed member id that a recorded id pairs with renamed to it.
    fn as_recorded(&self, answer: &Answer) -> Answer {
        let mut renamed = answer.clone();
        if let Answer::Join {
            leader,
            member_id,
            members,
            ..
        } = &mut renamed
        {
            for id in [leader, member_id]
                .into_iter()
                .chain(members.iter_mut().map(|member| &mut member.member_id))
            {
                if let Some(recorded) = self.recorded.get(id) {
                    id.clone_from(recorded);
                }
            }
        }
        renamed
    }
}

/// A request that the state machine holds until the group changes, as `Controller` holds it.
#[derive(Clone, Debug)]
struct Held {
    call: Call,
    /// The member id that the state machine gave the request, which a JoinGroup without one
    /// gets when it is first held.
    member_id: String,
}

/// What a step of the state machine did with a request.
enum Outcome {
    Held { member_id: String },
    Answered(Answer),
}

/// One group's state machine, the requests that it holds, and the replay's clock.
#[derive(Clone, Debug)]
pub(crate) struct Replay {
    group_id: String,
    clock: ReplayClock,
    config: GroupCoordinatorConfig,
    group: Wrapper,
    /// The time of the last step.
    now: Duration,
    ids: MemberIds,
    held: Vec<Held>,
    /// Whether to compare each answer with the recorded one. A probe that changes the requests
    /// turns it off, because the recorded answers then no longer apply.
    compare: bool,
    /// The last JoinGroup of each member that the state machine answered, by the replay's member
    /// id, so that a probe can send it again.
    joins: BTreeMap<String, Join>,
    /// What the replay did beyond the recorded steps: each retry, and each deadline it stopped
    /// waking.
    notes: Vec<String>,
}

impl Replay {
    pub(crate) fn new(group_id: &str, config: GroupCoordinatorConfig) -> Self {
        Self {
            group_id: group_id.to_owned(),
            clock: ReplayClock::default(),
            config,
            group: steps::empty_group(),
            now: Duration::ZERO,
            ids: MemberIds::default(),
            held: Vec::new(),
            compare: true,
            joins: BTreeMap::new(),
            notes: Vec::new(),
        }
    }

    /// Stops comparing answers with the recorded ones.
    pub(crate) fn stop_comparing(&mut self) {
        self.compare = false;
    }

    pub(crate) fn group(&self) -> &Wrapper {
        &self.group
    }

    pub(crate) fn notes(&self) -> &[String] {
        &self.notes
    }

    /// Returns the last JoinGroup of the member that the replay calls `member_id`.
    pub(crate) fn join_of(&self, member_id: &str) -> Option<&Join> {
        self.joins.get(member_id)
    }

    /// Returns whether the state machine holds a request of the member that the replay calls
    /// `member_id`.
    pub(crate) fn holds(&self, member_id: &str) -> bool {
        self.held.iter().any(|held| held.member_id == member_id)
    }

    /// Returns whether the state machine holds any request.
    pub(crate) fn holds_any(&self) -> bool {
        !self.held.is_empty()
    }

    /// Returns the group as a request at `at` would find it, without changing the replay.
    pub(crate) fn group_at(&self, at: Duration) -> Wrapper {
        steps::settle_with_sessions(self.group.clone(), &self.group_id, self.clock.at(at))
    }

    /// Returns the group's members as a request at `at` would find them.
    pub(crate) fn members_at(&self, at: Duration) -> BTreeSet<String> {
        members(&self.group_at(at))
    }

    /// Replays `calls`, which are in the order the proxy received them, and fails at the first
    /// answer that differs from the recorded one, or that the replay gives later than the
    /// recording.
    ///
    /// When an answer differs, the replay tries the request again before it fails, each time
    /// inside a processing window (see [`PROCESSING_LIMIT`]). It retries at the earlier of this
    /// request's answer and the next request's answer, or just before a deadline inside that
    /// window. It may swap the request with a neighbour on another connection when their windows
    /// overlap. It takes at most one swap for each difference and notes each retry it takes.
    pub(crate) fn run(&mut self, calls: &[Call]) -> Result<()> {
        let mut next = 0;
        // The replay before the last call that it took on its own, and that call.
        let mut previous: Option<(Self, &Call)> = None;
        while let Some(call) = calls.get(next) {
            let before = self.clone();
            let Err(error) = self.take(call) else {
                previous = Some((before, call));
                next += 1;
                continue;
            };
            let error = error.context(format!("replaying {}", call.describe()));
            let retried = before.retried(call, calls.get(next + 1)).or_else(|| {
                previous
                    .as_ref()
                    .and_then(|(earlier, previous)| earlier.swapped(previous, call))
                    .map(|swapped| (swapped, 1))
            });
            match retried {
                Some((retried, taken)) => {
                    *self = retried;
                    next += taken;
                    previous = None;
                }
                None => return Err(error),
            }
        }
        self.finish()
    }

    /// Returns the replay after `call` taken before `previous`, at their earliest common time, or
    /// `None` when that does not give the recorded answers, or when `call` arrived after
    /// `previous`'s processing window. A held request's window is [`PROCESSING_LIMIT`], because
    /// its recorded answer shows only the end of the hold.
    fn swapped(&self, previous: &Call, call: &Call) -> Option<Self> {
        let window = previous.processing_window().unwrap_or(PROCESSING_LIMIT);
        let at = call.sent.max(self.now);
        if previous.connection == call.connection || at > previous.sent + window {
            return None;
        }
        let mut swapped = self.clone();
        (swapped.take_at(call, at).is_ok() && swapped.take_at(previous, at).is_ok()).then(|| {
            swapped.notes.push(format!(
                "took {} before {}, both at {at:?}, inside a {window:?} processing window",
                call.describe(),
                previous.describe()
            ));
            swapped
        })
    }

    /// Returns the replay after `call` taken again inside its processing window, and how many
    /// calls that took, or `None` when no retry gives the recorded answers.
    fn retried(&self, call: &Call, following: Option<&Call>) -> Option<(Self, usize)> {
        if let Some(window) = call.processing_window() {
            let end = following
                .and_then(|next| next.answered)
                .map_or(call.sent + window, |answer| answer.min(call.sent + window));
            let before_deadline = steps::next_deadline(&self.group)
                .map(|at| self.clock.since_start(at))
                .filter(|deadline| *deadline <= end)
                .and_then(|deadline| deadline.checked_sub(AFTER_DEADLINE));
            for at in std::iter::once(end).chain(before_deadline) {
                let mut retried = self.clone();
                if retried.take_at(call, at).is_ok() {
                    retried.notes.push(format!(
                        "retried {} at {at:?}, inside its {window:?} processing window",
                        call.describe()
                    ));
                    return Some((retried, 1));
                }
            }
        }
        self.swapped(call, following?).map(|swapped| (swapped, 2))
    }

    /// Waits for each request still held to get its recorded answer, and fails if one does not.
    fn finish(&mut self) -> Result<()> {
        if let Some(last) = self.held.iter().filter_map(|held| held.call.answered).max() {
            self.advance(last + AFTER_DEADLINE)?;
        }
        Ok(())
    }

    /// Takes `call` as soon as both the proxy and the replay are ready.
    pub(crate) fn take(&mut self, call: &Call) -> Result<Option<Answer>> {
        self.take_at(call, call.sent.max(self.now))
    }

    /// Takes `call` at `at`: wakes the held requests at each deadline before `at`, runs the
    /// request, then wakes them again if the group changed. Returns the answer, or `None` when
    /// the state machine holds the request.
    fn take_at(&mut self, call: &Call, at: Duration) -> Result<Option<Answer>> {
        ensure!(
            at >= self.now && at >= call.sent && call.answered.is_none_or(|answer| at <= answer),
            "cannot process {} at {at:?} with the clock at {:?} and recorded answer at {:?}",
            call.describe(),
            self.now,
            call.answered
        );
        self.advance(at)?;
        self.now = at;
        let request = call
            .request
            .clone()
            .renamed(|member_id| self.ids.replayed(member_id));
        let before = self.group.clone();
        let answer = match self.step(&request, at)? {
            Outcome::Held { member_id } => {
                self.held.push(Held {
                    call: call.clone(),
                    member_id,
                });
                None
            }
            Outcome::Answered(answer) => {
                self.answered(call, &request, &answer, at)?;
                Some(answer)
            }
        };
        if self.group != before {
            self.wake(at)?;
        }
        Ok(answer)
    }

    /// Wakes the held requests at each time the group changes by itself before `to`, as
    /// `Controller` wakes them at the group's next deadline. Fails when a held request is still
    /// held past the time the recording answered it.
    pub(crate) fn advance(&mut self, to: Duration) -> Result<()> {
        let mut idle = 0;
        while self.holds_any() && idle < IDLE_DEADLINE_LIMIT {
            let Some(deadline) = steps::next_deadline(&self.group) else {
                break;
            };
            let deadline = self.clock.since_start(deadline);
            let at = if deadline > self.now {
                deadline
            } else {
                self.now + AFTER_DEADLINE
            };
            let answered_by = self.held.iter().filter_map(|held| held.call.answered).min();
            if at >= to || answered_by.is_some_and(|answered_by| at > answered_by) {
                break;
            }
            self.now = at;
            let before = self.group.clone();
            self.group =
                steps::settle_with_sessions(self.group.clone(), &self.group_id, self.clock.at(at));
            self.wake(at)?;
            idle = if self.group == before { idle + 1 } else { 0 };
            if idle == IDLE_DEADLINE_LIMIT {
                self.notes.push(format!(
                    "stopped waking held requests at {at:?}: {idle} deadlines in a row changed \
                     nothing"
                ));
            }
        }
        if let Some(late) = self
            .held
            .iter()
            .find(|held| held.call.answered.is_some_and(|answered| answered < to))
        {
            let recorded = late
                .call
                .recorded
                .as_ref()
                .map(Answer::error_code)
                .unwrap_or(ErrorCode::None);
            bail!(
                "the replay still held {} at {to:?}, which the recording answered {recorded:?} at \
                 {:?}{}",
                late.call.describe(),
                late.call.answered.unwrap_or_default(),
                if recorded == ErrorCode::RebalanceInProgress {
                    ": `Controller` may have answered it at its hold limit, which the replay does \
                     not model"
                } else {
                    ""
                }
            );
        }
        Ok(())
    }

    /// Runs each held request again at `at`, in the order the recording answered them, until a
    /// round changes nothing, as `Controller` runs a held request again when the group changes.
    fn wake(&mut self, at: Duration) -> Result<()> {
        loop {
            self.held
                .sort_by_key(|held| held.call.answered.unwrap_or(Duration::MAX));
            let before = self.group.clone();
            let mut still_held = Vec::new();
            for held in std::mem::take(&mut self.held) {
                let request = held
                    .call
                    .request
                    .clone()
                    .renamed(|member_id| self.ids.replayed(member_id))
                    .rejoining_as(&held.member_id);
                match self.step(&request, at)? {
                    Outcome::Held { member_id } => still_held.push(Held { member_id, ..held }),
                    Outcome::Answered(answer) => {
                        self.answered(&held.call, &request, &answer, at)?;
                    }
                }
            }
            self.held.extend(still_held);
            if self.group == before {
                return Ok(());
            }
        }
    }

    /// Records what an answer taught the replay, and compares it with the recorded answer.
    fn answered(
        &mut self,
        call: &Call,
        request: &Request,
        answer: &Answer,
        at: Duration,
    ) -> Result<()> {
        if let (
            Request::Join(join),
            Answer::Join {
                error_code: ErrorCode::None,
                member_id,
                ..
            },
        ) = (request, answer)
        {
            let mut join = join.clone();
            join.member_id.clone_from(member_id);
            _ = self.joins.insert(member_id.clone(), join);
        }

        let Some(recorded) = &call.recorded else {
            return Ok(());
        };
        self.ids.pair_answers(recorded, answer)?;
        if !self.compare {
            return Ok(());
        }
        let replayed = self.ids.as_recorded(answer);
        let replayed = match request {
            Request::Join(join) => replayed.for_version(join.api_version),
            Request::Sync(sync) => replayed.for_version(sync.api_version),
            _ => replayed,
        };
        ensure!(
            *recorded == replayed,
            "{} was answered differently\n  recorded: {recorded:?}\n  replayed: {replayed:?}",
            call.describe()
        );
        if let Some(answered) = call.answered {
            ensure!(
                at <= answered,
                "the replay answered {} at {at:?}, after the recording did at {answered:?}",
                call.describe()
            );
        }
        Ok(())
    }

    /// Runs one step of the state machine at `at`.
    fn step(&mut self, request: &Request, at: Duration) -> Result<Outcome> {
        let now = self.clock.at(at);
        let group = self.group.clone();
        let group_id = self.group_id.as_str();
        let (group, outcome) = match request {
            Request::Join(join) => {
                let (group, reply) = steps::join(
                    group,
                    group_id,
                    now,
                    &JoinRequest {
                        api_version: join.api_version,
                        client_id: join.client_id.as_deref(),
                        client_host: None,
                        group_id,
                        session_timeout_ms: join.session_timeout_ms,
                        rebalance_timeout_ms: join.rebalance_timeout_ms,
                        member_id: &join.member_id,
                        group_instance_id: join.group_instance_id.as_deref(),
                        protocol_type: &join.protocol_type,
                        protocols: Some(&join.protocols),
                        reason: join.reason.as_deref(),
                    },
                    self.config,
                );
                (group, Outcome::of(reply, Answer::join)?)
            }
            Request::Sync(sync) => {
                let (group, reply) = steps::sync(
                    group,
                    group_id,
                    now,
                    &SyncRequest {
                        group_id,
                        generation_id: sync.generation_id,
                        member_id: &sync.member_id,
                        group_instance_id: sync.group_instance_id.as_deref(),
                        protocol_type: sync.protocol_type.as_deref(),
                        protocol_name: sync.protocol_name.as_deref(),
                        assignments: Some(&sync.assignments),
                    },
                );
                (group, Outcome::of(reply, Answer::sync)?)
            }
            Request::Heartbeat(heartbeat) => {
                let (group, body) = steps::heartbeat(
                    group,
                    group_id,
                    now,
                    heartbeat.generation_id,
                    &heartbeat.member_id,
                    heartbeat.group_instance_id.as_deref(),
                );
                (group, Outcome::Answered(Answer::heartbeat(body)?))
            }
            Request::Leave(leave) => {
                let (group, body) = steps::leave(
                    group,
                    group_id,
                    now,
                    leave.member_id.as_deref(),
                    leave.members.as_deref(),
                );
                (group, Outcome::Answered(Answer::leave(body)?))
            }
            Request::Commit(commit) => {
                let (group, error_code) = steps::commit(
                    group,
                    now,
                    &OffsetCommit {
                        group_id,
                        generation_id_or_member_epoch: commit.generation_id_or_member_epoch,
                        member_id: commit.member_id.as_deref(),
                        group_instance_id: commit.group_instance_id.as_deref(),
                        retention_time_ms: None,
                        topics: None,
                        is_transactional: false,
                    },
                );
                (
                    group,
                    Outcome::Answered(Answer::Codes(vec![error_code.unwrap_or(ErrorCode::None)])),
                )
            }
        };
        self.group = group;
        Ok(outcome)
    }
}

impl Outcome {
    fn of(
        reply: Reply,
        answer: impl FnOnce(nisshi_sans_io::Body) -> Result<Answer>,
    ) -> Result<Self> {
        Ok(match reply {
            Reply::Ready(body) => Self::Answered(answer(body)?),
            Reply::Held { member_id } => Self::Held { member_id },
        })
    }
}

/// Returns the member ids of `group`.
pub(crate) fn members(group: &Wrapper) -> BTreeSet<String> {
    GroupDetail::from(group).members.into_keys().collect()
}

/// Returns the instance id of the member `member_id` of `group`, or `None` for a dynamic one.
pub(crate) fn instance_of(group: &Wrapper, member_id: &str) -> Result<Option<String>> {
    GroupDetail::from(group)
        .members
        .get(member_id)
        .map(|member| member.join_response.group_instance_id.clone())
        .ok_or_else(|| anyhow!("{member_id} is not a member"))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use nisshi_sans_io::{
        join_group_request::JoinGroupRequestProtocol,
        sync_group_request::SyncGroupRequestAssignment,
    };

    use super::*;
    use crate::consumer_scenario::replay::request::{Heartbeat, Sync};

    const GROUP: &str = "g";

    /// The last contact of the one member of [`formed`].
    const LAST_CONTACT: Duration = Duration::from_secs(4);

    /// The session timeout of the one member of [`formed`].
    const SESSION_TIMEOUT: Duration = Duration::from_secs(6);

    /// Returns a replay of a stable group of one static member, whose last contact is a heartbeat
    /// at [`LAST_CONTACT`], and the member's id.
    fn formed() -> Result<(Replay, String)> {
        let mut replay = Replay::new(GROUP, GroupCoordinatorConfig::default());
        let join = static_join()?;
        ensure!(
            replay
                .take(&Call::made_up("m1", Duration::ZERO, Request::Join(join)))?
                .is_none(),
            "a static member's first join is held for the initial delay"
        );
        replay.advance(Duration::from_secs(3) + AFTER_DEADLINE * 2)?;
        let member_id = members(replay.group())
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("no member"))?;
        let synced = replay.take(&Call::made_up(
            "m1",
            Duration::from_secs(3) + AFTER_DEADLINE * 2,
            Request::Sync(Sync {
                api_version: 5,
                group_id: GROUP.to_owned(),
                generation_id: 1,
                member_id: member_id.clone(),
                group_instance_id: Some("s1".to_owned()),
                protocol_type: Some("consumer".to_owned()),
                protocol_name: Some("range".to_owned()),
                assignments: vec![
                    SyncGroupRequestAssignment::default()
                        .member_id(member_id.clone())
                        .assignment(Bytes::from_static(b"a")),
                ],
            }),
        ))?;
        ensure!(
            synced.as_ref().map(Answer::error_code) == Some(ErrorCode::None),
            "sync: {synced:?}"
        );
        _ = replay.take(&heartbeat(&member_id, LAST_CONTACT, None))?;
        Ok((replay, member_id))
    }

    /// Returns the first JoinGroup of the static member `s1`.
    fn static_join() -> Result<Join> {
        Ok(Join {
            api_version: 9,
            client_id: Some("m1".to_owned()),
            group_id: GROUP.to_owned(),
            session_timeout_ms: i32::try_from(SESSION_TIMEOUT.as_millis())?,
            rebalance_timeout_ms: 300_000,
            member_id: String::new(),
            group_instance_id: Some("s1".to_owned()),
            protocol_type: "consumer".to_owned(),
            protocols: vec![
                JoinGroupRequestProtocol::default()
                    .name("range".into())
                    .metadata(Bytes::from_static(b"m")),
            ],
            reason: None,
        })
    }

    /// Returns a heartbeat of `member_id` that the proxy received at `sent`, with `answer`
    /// recorded 5 ms later, or with no recorded answer for `None`.
    fn heartbeat(member_id: &str, sent: Duration, answer: Option<ErrorCode>) -> Call {
        Call {
            client_id: "m1".to_owned(),
            connection: Some(1),
            sent,
            answered: answer.map(|_| sent + Duration::from_millis(5)),
            request: Request::Heartbeat(Heartbeat {
                group_id: GROUP.to_owned(),
                generation_id: 1,
                member_id: member_id.to_owned(),
                group_instance_id: Some("s1".to_owned()),
            }),
            recorded: answer.map(|code| Answer::Codes(vec![code])),
        }
    }

    #[test]
    fn an_answer_from_across_a_deadline_inside_the_processing_window_passes() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let deadline = LAST_CONTACT + SESSION_TIMEOUT;
        replay.run(&[heartbeat(
            &member_id,
            deadline - Duration::from_millis(2),
            Some(ErrorCode::UnknownMemberId),
        )])?;
        ensure!(
            replay
                .notes()
                .iter()
                .any(|note| note.starts_with("retried")),
            "no retry noted: {:?}",
            replay.notes()
        );
        Ok(())
    }

    #[test]
    fn a_restarted_leader_must_make_the_recorded_assignment_decision() -> Result<()> {
        let (mut replay, _) = formed()?;
        let mut restart = Call::made_up(
            "m1",
            LAST_CONTACT + AFTER_DEADLINE,
            Request::Join(static_join()?),
        );
        let mut recorded = replay
            .clone()
            .take(&restart)?
            .context("the restart was held")?;
        restart.recorded = Some(recorded.clone());
        replay.clone().run(std::slice::from_ref(&restart))?;

        let Answer::Join {
            skip_assignment, ..
        } = &mut recorded
        else {
            bail!("unexpected restart answer: {recorded:?}");
        };
        assert!(*skip_assignment);
        *skip_assignment = false;
        restart.recorded = Some(recorded);
        let error = replay.run(&[restart]).unwrap_err();
        assert!(format!("{error:#}").contains("answered differently"));
        Ok(())
    }

    #[test]
    fn a_heartbeat_sent_after_expiry_cannot_succeed_on_retry() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let late = LAST_CONTACT + SESSION_TIMEOUT + Duration::from_millis(2);
        assert!(
            replay
                .run(&[heartbeat(&member_id, late, Some(ErrorCode::None))])
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn a_retry_cannot_move_a_later_request_past_its_recorded_answer() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let deadline = LAST_CONTACT + SESSION_TIMEOUT;
        let earlier = heartbeat(
            &member_id,
            deadline - Duration::from_millis(2),
            Some(ErrorCode::UnknownMemberId),
        );
        let later = Call {
            connection: Some(2),
            answered: Some(deadline),
            ..heartbeat(
                &member_id,
                deadline - AFTER_DEADLINE,
                Some(ErrorCode::UnknownMemberId),
            )
        };
        assert!(replay.run(&[earlier, later]).is_err());
        Ok(())
    }

    #[test]
    fn a_retry_can_share_the_earlier_answer_of_the_next_heartbeat() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let deadline = LAST_CONTACT + SESSION_TIMEOUT;
        let earlier = heartbeat(
            &member_id,
            deadline - Duration::from_millis(2),
            Some(ErrorCode::UnknownMemberId),
        );
        let answered = deadline + Duration::from_millis(2);
        let later = Call {
            connection: Some(2),
            answered: Some(answered),
            ..heartbeat(
                &member_id,
                deadline - AFTER_DEADLINE,
                Some(ErrorCode::UnknownMemberId),
            )
        };
        replay.run(&[earlier, later])?;
        assert_eq!(answered, replay.now);
        Ok(())
    }

    #[test]
    fn a_successful_heartbeat_keeps_the_leader_past_the_old_deadline() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let sent = LAST_CONTACT + Duration::from_secs(1);
        let check = sent + SESSION_TIMEOUT - AFTER_DEADLINE;
        assert!(!replay.members_at(check).contains(&member_id));
        replay.run(&[heartbeat(&member_id, sent, Some(ErrorCode::None))])?;
        assert!(replay.members_at(check).contains(&member_id));
        Ok(())
    }

    #[test]
    fn overlapping_calls_can_share_the_time_of_a_retry() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let deadline = LAST_CONTACT + SESSION_TIMEOUT;
        let earlier = heartbeat(
            &member_id,
            deadline - Duration::from_millis(2),
            Some(ErrorCode::UnknownMemberId),
        );
        let later = heartbeat(
            &member_id,
            deadline - AFTER_DEADLINE,
            Some(ErrorCode::UnknownMemberId),
        );
        let retried_at = earlier.answered;
        replay.run(&[earlier, later])?;
        assert_eq!(retried_at, Some(replay.now));
        Ok(())
    }

    #[test]
    fn a_join_wakes_at_a_deadline_less_than_a_millisecond_away() -> Result<()> {
        let config = GroupCoordinatorConfig::default();
        let deadline = config.initial_rebalance_delay;
        let mut replay = Replay::new(GROUP, config);
        let join = Call {
            answered: Some(deadline + Duration::from_micros(500)),
            ..Call::made_up("m1", Duration::ZERO, Request::Join(static_join()?))
        };
        _ = replay.take(&join)?;
        _ = replay.take(&heartbeat(
            "other",
            deadline - Duration::from_micros(200),
            None,
        ))?;
        replay.finish()?;
        assert_eq!(deadline, replay.now);
        assert!(!replay.holds_any());
        Ok(())
    }

    #[test]
    fn a_deadline_moved_by_more_than_the_processing_window_fails() -> Result<()> {
        let (mut replay, member_id) = formed()?;
        let deadline = LAST_CONTACT + SESSION_TIMEOUT;
        let replayed = replay.run(&[heartbeat(
            &member_id,
            deadline - Duration::from_millis(50),
            Some(ErrorCode::UnknownMemberId),
        )]);
        ensure!(replayed.is_err(), "the replay passed a deadline 50 ms away");
        Ok(())
    }

    /// Returns the replay of [`formed`] after a second static member's join at `joined`, which
    /// starts a rebalance, and a heartbeat of the first member at `joined + gap` that the
    /// recording answered with no error.
    fn heartbeat_after_a_join(gap: Duration) -> Result<Replay> {
        let (mut replay, member_id) = formed()?;
        let joined = Duration::from_secs(5);
        let join = Join {
            client_id: Some("m2".to_owned()),
            group_instance_id: Some("s2".to_owned()),
            ..static_join()?
        };
        let join = Call {
            connection: Some(2),
            ..Call::made_up("m2", joined, Request::Join(join))
        };
        replay
            .run(&[
                join,
                heartbeat(&member_id, joined + gap, Some(ErrorCode::None)),
            ])
            .map(|()| replay)
    }

    #[test]
    fn a_heartbeat_that_the_coordinator_took_before_an_earlier_join_passes() -> Result<()> {
        let replay = heartbeat_after_a_join(Duration::from_millis(3))?;
        ensure!(
            replay.notes().iter().any(|note| note.starts_with("took")),
            "no swap noted: {:?}",
            replay.notes()
        );
        Ok(())
    }

    #[test]
    fn a_heartbeat_after_an_earlier_join_s_processing_window_is_not_swapped() -> Result<()> {
        let replayed = heartbeat_after_a_join(PROCESSING_LIMIT + Duration::from_millis(50));
        ensure!(
            replayed.is_err(),
            "the replay swapped a heartbeat with a join 150 ms before it"
        );
        Ok(())
    }

    #[test]
    fn a_held_request_answered_later_than_recorded_fails() -> Result<()> {
        let mut replay = Replay::new(GROUP, GroupCoordinatorConfig::default());
        let join = static_join()?;
        let call = Call {
            answered: Some(Duration::from_secs(2)),
            recorded: Some(Answer::Join {
                error_code: ErrorCode::None,
                generation_id: 1,
                protocol_type: None,
                protocol_name: None,
                skip_assignment: false,
                leader: String::new(),
                member_id: String::new(),
                members: Vec::new(),
            }),
            ..Call::made_up("m1", Duration::ZERO, Request::Join(join))
        };
        let replayed = replay.run(&[call]);
        ensure!(
            replayed
                .as_ref()
                .is_err_and(|error| format!("{error:#}").contains("still held")),
            "a join held for the 3 s initial delay passed a recorded answer at 2 s: {replayed:?}"
        );
        Ok(())
    }
}
