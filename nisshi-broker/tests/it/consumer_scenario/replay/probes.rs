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

//! Probes that change one member's requests in a replay and check that the state machine acts at
//! the deadline that the change should reach, to the millisecond.
//!
//! Each probe replays the recording up to the first time the group is stable with two members or
//! more, stops comparing recorded answers there, and drives the group with requests that it makes
//! up at exact times. The expected times come from the recorded requests and the coordinator's
//! settings, never from the state machine. Each check is "not yet at the deadline less 1 ms, done
//! at the deadline plus 1 ms": Kafka 3.9.1 acts at the deadline and Nisshi acts on a session 1 ms
//! later, and the check holds for both, so it fails on a change of a timeout, not on a move to
//! Kafka's boundary. SOL-162349 tracks that difference.

use std::{collections::BTreeSet, time::Duration};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use bytes::Bytes;
use nisshi_broker::coordinator::group::administrator::{GroupCoordinatorConfig, Wrapper};
use nisshi_sans_io::{ErrorCode, sync_group_request::SyncGroupRequestAssignment};

use super::{
    engine::{self, Call, Replay},
    request::{Answer, Heartbeat, Join, Request, Sync},
};

/// A deadline check that a probe makes.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) enum Probe {
    /// A dynamic member that stops sending is removed at its session timeout.
    Session,
    /// A static member that stops sending is removed at its session timeout.
    StaticSession,
    /// A dynamic member that does not rejoin is removed when the join phase ends.
    Join,
    /// A static member that does not rejoin is kept when the join phase ends.
    StaticJoin,
    /// A member that does not sync is removed at the sync deadline.
    Sync,
    /// The first join phase of an empty group lasts for the initial delay, extended once for a
    /// member that joins during it.
    InitialDelay,
}

/// The time between two heartbeats that a probe makes up, well inside every scenario's session
/// timeout.
const KEEP_ALIVE: Duration = Duration::from_secs(1);

/// The step before and after a deadline at which a probe checks the group.
const BESIDE: Duration = Duration::from_millis(1);

/// The client id of the member that a probe adds.
const PROBE_CLIENT: &str = "probe";

/// What every probe of one group reads from the recording.
struct Recorded<'a> {
    group_id: &'a str,
    config: GroupCoordinatorConfig,
    calls: &'a [Call],
    /// The session timeout that Nisshi applies to the group: that of the member that formed it.
    /// Kafka applies each member's own. SOL-162349 tracks the difference.
    session_timeout: Duration,
    /// The largest rebalance timeout of a member's JoinGroup: the group's rebalance timeout.
    rebalance_timeout: Duration,
}

/// Runs every probe that the calls of `group_id` allow, and returns the probes that ran.
pub(crate) fn run(
    group_id: &str,
    config: GroupCoordinatorConfig,
    calls: &[Call],
) -> Result<BTreeSet<Probe>> {
    let joins = calls
        .iter()
        .filter_map(|call| match &call.request {
            Request::Join(join) => Some(join),
            _ => None,
        })
        .collect::<Vec<_>>();
    let Some(first) = joins.first() else {
        return Ok(BTreeSet::new());
    };
    let recorded = Recorded {
        group_id,
        config,
        calls,
        session_timeout: millis(first.session_timeout_ms)?,
        rebalance_timeout: joins
            .iter()
            .map(|join| millis(join.rebalance_timeout_ms))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .max()
            .unwrap_or_default(),
    };
    ensure!(
        recorded.session_timeout > KEEP_ALIVE * 2,
        "a session timeout of {:?} is too short for the probes' heartbeats",
        recorded.session_timeout
    );

    let mut ran = BTreeSet::new();
    ran.extend(
        recorded
            .initial_delay()
            .context("the initial delay probe")?,
    );
    let Some((stable, at)) = recorded.stable()? else {
        return Ok(ran);
    };
    for victim in engine::members(stable.group()) {
        let is_static = engine::instance_of(stable.group(), &victim)?.is_some();
        recorded
            .session(stable.clone(), at, &victim)
            .with_context(|| format!("the session probe of {victim}"))?;
        _ = ran.insert(if is_static {
            Probe::StaticSession
        } else {
            Probe::Session
        });
        recorded
            .join(stable.clone(), at, &victim, is_static)
            .with_context(|| format!("the join deadline probe of {victim}"))?;
        _ = ran.insert(if is_static {
            Probe::StaticJoin
        } else {
            Probe::Join
        });
        recorded
            .sync(stable.clone(), at, &victim)
            .with_context(|| format!("the sync deadline probe of {victim}"))?;
        _ = ran.insert(Probe::Sync);
    }
    Ok(ran)
}

impl Recorded<'_> {
    /// Replays the recording up to the first time the group is stable with two members or more
    /// and holds no request, and returns the replay and that time.
    fn stable(&self) -> Result<Option<(Replay, Duration)>> {
        let mut replay = Replay::new(self.group_id, self.config);
        replay.stop_comparing();
        for call in self.calls {
            _ = replay.take(call)?;
            if matches!(replay.group(), Wrapper::Formed(_))
                && engine::members(replay.group()).len() >= 2
                && !replay.holds_any()
            {
                return Ok(Some((replay, call.sent)));
            }
        }
        Ok(None)
    }

    /// Checks that the group removes `victim` one session timeout after a successful heartbeat
    /// while the other members keep sending heartbeats.
    fn session(&self, mut replay: Replay, at: Duration, victim: &str) -> Result<()> {
        let last_contact = at + KEEP_ALIVE;
        let answer = heartbeat(&mut replay, victim, last_contact)?;
        ensure!(
            answer.as_ref().map(Answer::error_code) == Some(ErrorCode::None),
            "heartbeat from {victim} at {last_contact:?} failed: {answer:?}"
        );
        let deadline = last_contact + self.session_timeout;
        let others = engine::members(replay.group())
            .into_iter()
            .filter(|member| member != victim)
            .collect::<Vec<_>>();
        keep_alive(&mut replay, &others, last_contact, deadline - BESIDE)?;

        ensure!(
            replay.members_at(deadline - BESIDE).contains(victim),
            "the group removed {victim} before its session timeout ended at {deadline:?}"
        );
        let after = replay.group_at(deadline + BESIDE);
        ensure!(
            !engine::members(&after).contains(victim),
            "the group kept {victim} after its session timeout ended at {deadline:?}"
        );
        ensure!(
            after.join_phase().is_some(),
            "the group started no rebalance when it removed {victim}"
        );
        Ok(())
    }

    /// Checks the [join deadline] when `victim` keeps sending heartbeats but skips the rejoin.
    /// Kafka 3.9.1 removes dynamic members that miss the deadline. It keeps a static member's
    /// subscription and [elects a leader] among the members that rejoined.
    ///
    /// [join deadline]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1538-L1554
    /// [elects a leader]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupMetadata.scala#L290-L310
    fn join(&self, mut replay: Replay, at: Duration, victim: &str, is_static: bool) -> Result<()> {
        let generation_id = replay.group().generation_id();
        let start = at + BESIDE;
        let members = engine::members(replay.group());
        let probe = self.add_member(&mut replay, start, victim)?;
        for member in members.iter().filter(|member| *member != victim) {
            rejoin(&mut replay, start, member)?;
        }
        ensure!(
            replay.group().join_phase().is_some(),
            "a new member did not start a rebalance"
        );
        let deadline = start + self.rebalance_timeout;
        keep_alive(
            &mut replay,
            &[victim.to_owned()],
            start + BESIDE,
            deadline - BESIDE,
        )?;

        let before = replay.group_at(deadline - BESIDE);
        ensure!(
            before.join_phase().is_some() && engine::members(&before).contains(victim),
            "the join phase ended before its deadline at {deadline:?}"
        );
        let after = replay.group_at(deadline + BESIDE);
        ensure!(
            after.join_phase().is_none() && after.generation_id() == generation_id + 1,
            "the join phase did not end with a new generation at its deadline at {deadline:?}"
        );
        let mut expected = members;
        _ = expected.insert(probe);
        if is_static {
            ensure!(
                after.leader().is_some_and(|leader| leader != victim),
                "the static member {victim} that did not rejoin is still the leader"
            );
        } else {
            _ = expected.remove(victim);
        }
        let survivors = engine::members(&after);
        ensure!(
            survivors == expected,
            "expected {expected:?} after the join deadline, found {survivors:?}"
        );
        Ok(())
    }

    /// Checks the [sync deadline] when only `victim` skips the sync. Kafka 3.9.1 starts
    /// [the timer] at the end of the join phase and removes only members still due to sync.
    ///
    /// [sync deadline]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1659-L1687
    /// [the timer]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1630-L1636
    fn sync(&self, mut replay: Replay, at: Duration, victim: &str) -> Result<()> {
        let start = at + BESIDE;
        let members = engine::members(replay.group());
        let probe = self.add_member(&mut replay, start, "")?;
        for member in &members {
            rejoin(&mut replay, start, member)?;
        }
        ensure!(
            !replay.holds_any() && replay.group().join_phase().is_none(),
            "the join phase did not end when every member rejoined"
        );
        let generation_id = replay.group().generation_id();
        let leader = replay
            .group()
            .leader()
            .map(str::to_owned)
            .ok_or_else(|| anyhow!("the group has no leader"))?;
        let everyone = engine::members(replay.group());
        let mut syncing = everyone
            .iter()
            .filter(|member| member.as_str() != victim)
            .collect::<Vec<_>>();
        syncing.sort_by_key(|member| **member != leader);
        for member in syncing {
            let assignments = if *member == leader {
                everyone
                    .iter()
                    .map(|member| {
                        SyncGroupRequestAssignment::default()
                            .member_id(member.clone())
                            .assignment(Bytes::from_static(b"probe"))
                    })
                    .collect()
            } else {
                Vec::new()
            };
            let join = replay
                .join_of(member)
                .cloned()
                .ok_or_else(|| anyhow!("{member} never joined"))?;
            _ = replay.take(&Call::made_up(
                join.client_id.as_deref().unwrap_or(PROBE_CLIENT),
                start,
                Request::Sync(Sync {
                    api_version: 5,
                    group_id: self.group_id.to_owned(),
                    generation_id,
                    member_id: member.clone(),
                    group_instance_id: join.group_instance_id.clone(),
                    protocol_type: Some(join.protocol_type.clone()),
                    protocol_name: join.protocols.first().map(|protocol| protocol.name.clone()),
                    assignments,
                }),
            ))?;
        }
        let deadline = start + self.rebalance_timeout;
        let awake = everyone
            .into_iter()
            .filter(|member| !replay.holds(member))
            .collect::<Vec<_>>();
        keep_alive(&mut replay, &awake, start + BESIDE, deadline - BESIDE)?;

        ensure!(
            replay.members_at(deadline - BESIDE).contains(victim),
            "the group removed {victim} before the sync deadline at {deadline:?}"
        );
        let after = replay.group_at(deadline + BESIDE);
        let mut expected = members;
        _ = expected.insert(probe);
        _ = expected.remove(victim);
        let survivors = engine::members(&after);
        ensure!(
            survivors == expected,
            "expected {expected:?} after the sync deadline, found {survivors:?}"
        );
        ensure!(
            after.join_phase().is_some(),
            "the group started no rebalance when it removed {victim} at the sync deadline"
        );
        Ok(())
    }

    /// The first member of the recording joins an empty group, and a new member joins halfway
    /// through the initial delay. The join phase then lasts for a second delay, capped by the
    /// rebalance timeout.
    ///
    /// Kafka 3.9.1's default coordinator extends the delay this way only at generation 0, and
    /// Nisshi extends it at every generation of an empty group, so this probe checks generation
    /// 0 only. SOL-162349 tracks the difference.
    fn initial_delay(&self) -> Result<Option<Probe>> {
        let Some((first, start)) = self.calls.iter().find_map(|call| match &call.request {
            Request::Join(join) => Some((join.clone(), call.sent)),
            _ => None,
        }) else {
            return Ok(None);
        };
        let delay = self.config.initial_rebalance_delay;
        if self.rebalance_timeout < delay * 2 {
            return Ok(None);
        }
        let mut replay = Replay::new(self.group_id, self.config);
        _ = join_new(
            &mut replay,
            start,
            Join {
                member_id: String::new(),
                ..first.clone()
            },
        )?;
        _ = join_new(&mut replay, start + delay / 2, probe_join(first))?;

        let deadline = start + delay * 2;
        let before = replay.group_at(deadline - BESIDE);
        ensure!(
            before.generation_id() == 0 && before.join_phase().is_some(),
            "the initial join phase ended before its extended deadline at {deadline:?}"
        );
        let after = replay.group_at(deadline + BESIDE);
        ensure!(
            after.generation_id() == 1 && engine::members(&after).len() == 2,
            "the initial join phase did not end with both members at its extended deadline at \
             {deadline:?}: {after}"
        );
        Ok(Some(Probe::InitialDelay))
    }

    /// Adds a new member at `at`, with the subscription of a member other than `unlike`, and
    /// returns its member id.
    fn add_member(&self, replay: &mut Replay, at: Duration, unlike: &str) -> Result<String> {
        let template = engine::members(replay.group())
            .into_iter()
            .filter(|member| member != unlike)
            .find_map(|member| replay.join_of(&member).cloned())
            .ok_or_else(|| anyhow!("no member to copy a subscription from"))?;
        join_new(replay, at, probe_join(template))
    }
}

/// Returns a JoinGroup of a new dynamic member with `template`'s subscription and timeouts.
fn probe_join(template: Join) -> Join {
    Join {
        client_id: Some(PROBE_CLIENT.to_owned()),
        member_id: String::new(),
        group_instance_id: None,
        ..template
    }
}

/// Sends `join`, a JoinGroup without a member id, and sends it again with the member id that a
/// `MEMBER_ID_REQUIRED` answer gives. Returns the member id.
fn join_new(replay: &mut Replay, at: Duration, join: Join) -> Result<String> {
    let client_id = join.client_id.clone().unwrap_or_default();
    let members = engine::members(replay.group());
    let answer = replay.take(&Call::made_up(&client_id, at, Request::Join(join.clone())))?;
    let member_id = match answer {
        Some(Answer::Join {
            error_code: ErrorCode::MemberIdRequired,
            member_id,
            ..
        }) => member_id,
        // A static member gets its member id without `MEMBER_ID_REQUIRED`, and is held.
        None => {
            return engine::members(replay.group())
                .into_iter()
                .find(|member| !members.contains(member) && replay.holds(member))
                .ok_or_else(|| anyhow!("{client_id} joined, but is not a held member"));
        }
        Some(answer) => bail!("{client_id} joined with the answer {answer:?}"),
    };
    _ = replay.take(&Call::made_up(
        &client_id,
        at,
        Request::Join(Join {
            member_id: member_id.clone(),
            ..join
        }),
    ))?;
    Ok(member_id)
}

/// Sends the last JoinGroup of `member` again at `at`.
fn rejoin(replay: &mut Replay, at: Duration, member: &str) -> Result<()> {
    let join = replay
        .join_of(member)
        .cloned()
        .ok_or_else(|| anyhow!("{member} never joined"))?;
    let client_id = join.client_id.clone().unwrap_or_default();
    _ = replay.take(&Call::made_up(&client_id, at, Request::Join(join)))?;
    Ok(())
}

/// Sends a heartbeat from each of `members` every [`KEEP_ALIVE`] from `from` until before
/// `until`, at the group's generation at the time. A member that the group removed sends no
/// more, so that the probe's own check reports the removal.
fn keep_alive(
    replay: &mut Replay,
    members: &[String],
    from: Duration,
    until: Duration,
) -> Result<()> {
    let mut at = from;
    while at < until {
        for member in members {
            if !engine::members(replay.group()).contains(member) {
                continue;
            }
            _ = heartbeat(replay, member, at)?;
        }
        at += KEEP_ALIVE;
    }
    Ok(())
}

fn heartbeat(replay: &mut Replay, member: &str, at: Duration) -> Result<Option<Answer>> {
    let instance = engine::instance_of(replay.group(), member)?;
    let generation_id = replay.group().generation_id();
    replay.take(&Call::made_up(
        member,
        at,
        Request::Heartbeat(Heartbeat {
            group_id: String::new(),
            generation_id,
            member_id: member.to_owned(),
            group_instance_id: instance,
        }),
    ))
}

fn millis(milliseconds: i32) -> Result<Duration> {
    Ok(Duration::from_millis(u64::try_from(milliseconds)?))
}
