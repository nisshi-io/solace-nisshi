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

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Debug},
    hash::{Hash, Hasher},
    time::{Duration, SystemTime},
};

use bytes::Bytes;
use nisshi_sans_io::{
    Body, ErrorCode,
    join_group_request::JoinGroupRequestProtocol,
    join_group_response::{JoinGroupResponse, JoinGroupResponseMember},
    leave_group_request::MemberIdentity,
    leave_group_response::{LeaveGroupResponse, MemberResponse},
    sync_group_response::SyncGroupResponse,
};
use nisshi_storage::{
    GroupDetail, GroupMember, GroupRebalance, GroupState, InitialDelay, JoinPhase, PendingSync,
};
use tracing::{debug, info, instrument, warn};
use uuid::Uuid;

use super::{
    GroupCoordinatorConfig,
    request::{GroupProtocol, JoinRequest, OffsetCommit, SyncRequest},
    response,
};

/// The session timeout that the coordinator uses for a group stored with a session timeout that
/// is not positive. `JoinGroup` rejects such a timeout, but a group stored by an older broker can
/// still carry one.
const FALLBACK_SESSION_TIMEOUT: Duration = Duration::from_secs(45);

/// The first `JoinGroup` version that answers a dynamic member without a member id with
/// `MEMBER_ID_REQUIRED`, as Kafka's [`requiresKnownMemberId`] decides. An older client
/// gets its member id with the response that ends the join phase.
///
/// [`requiresKnownMemberId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/JoinGroupRequest.java#L100
const MEMBER_ID_REQUIRED_VERSION: i16 = 4;

/// The first `JoinGroup` version whose response can tell a restarted static leader to skip the
/// assignment, as Kafka's [`supportsSkippingAssignment`] decides.
///
/// [`supportsSkippingAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/JoinGroupRequest.java#L154
const SKIP_ASSIGNMENT_VERSION: i16 = 9;

/// The coordinator's answer to a `JoinGroup` or a `SyncGroup`.
#[derive(Clone, Debug, PartialEq)]
pub enum Reply {
    /// The response to send now.
    Ready(Body),

    /// The coordinator waits for the group's phase to change. After storing the group,
    /// use [`Wrapper::resume_join`] for a held join or repeat [`Group::sync`] for a held sync.
    /// A `JoinGroup` without a member id gets one here.
    Held { member_id: String },
}

/// What [`Group::expire_member`] did with the member that it was asked to expire.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpireOutcome {
    Removed,

    /// The member waits in a join phase or for the leader's assignment, so its session can't
    /// expire. Kafka treats such a member as heartbeating, because a client doesn't heartbeat while
    /// its `JoinGroup` or `SyncGroup` is held.
    Parked,

    /// The group has no member with this id. A pending member id, which `JoinGroup` gives with
    /// `MEMBER_ID_REQUIRED`, is not a member: [`Wrapper::settle`] forgets it at its deadline.
    NotAMember,
}

/// A wait of a group that ends at a deadline, as one of Kafka's timers for the group.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Deadline {
    /// The join phase, which Kafka's `DelayedJoin` or `InitialDelayedJoin` ends.
    Join,
    /// The wait for each member's `SyncGroup`, which Kafka's `DelayedSync` ends.
    Sync,
    /// The wait for a pending member id to join, which Kafka's `DelayedHeartbeat` ends.
    PendingMember(String),
}

/// A wait as the group stores it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StoredDeadline {
    pub deadline: Deadline,
    /// The stored wall-clock time. Every broker reads the same value, so it identifies the wait.
    /// A step that starts a new wait stores a new value.
    pub at: SystemTime,
    /// How long the wait lasts from when a coordinator first reads `at`.
    pub length: Duration,
}

/// The waits that a caller has timed out, each with the stored value that identifies it. A
/// caller collects them from `(Deadline, SystemTime)` pairs.
///
/// A caller times each wait on its own clock and tells the group which have passed. The group
/// ignores an entry whose stored value isn't the one it holds for that wait, so an entry about an
/// earlier wait can't end a later wait of the same kind.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PassedDeadlines(BTreeSet<(Deadline, SystemTime)>);

impl PassedDeadlines {
    fn has(&self, deadline: Deadline, at: SystemTime) -> bool {
        self.0.contains(&(deadline, at))
    }
}

impl FromIterator<(Deadline, SystemTime)> for PassedDeadlines {
    fn from_iter<I: IntoIterator<Item = (Deadline, SystemTime)>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

/// A consumer group's state machine. Each step takes the group, the time and the step's input.
/// It returns the group's next state and the result of the step.
///
/// A step does not read the clock or storage, and it never waits, so a caller can run it between
/// a read of the group and a conditional write of the result.
pub trait Group: Debug {
    type JoinState;
    type SyncState;
    type HeartbeatState;
    type LeaveState;
    type OffsetCommitState;
    type ExpireState;

    /// Handles `JoinGroup` with a session timeout checked by [`super::SessionTimeout::new`].
    fn join(
        self,
        now: SystemTime,
        request: &JoinRequest<'_>,
        initial_rebalance_delay: Duration,
    ) -> (Self::JoinState, Reply);

    fn sync(self, now: SystemTime, request: &SyncRequest<'_>) -> (Self::SyncState, Reply);

    fn heartbeat(
        self,
        now: SystemTime,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> (Self::HeartbeatState, Body);

    fn leave(
        self,
        now: SystemTime,
        group_id: &str,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> (Self::LeaveState, Body);

    /// Checks an `OffsetCommit` against the group, and records the committing member's contact.
    /// Returns the error code that rejects the commit, or `None` when the commit may store its
    /// offsets. The check stores no offsets: the coordinator stores them only after its
    /// conditional write of the group lands, so that it never stores offsets of a member that
    /// another broker has removed.
    fn check_offset_commit(
        self,
        now: SystemTime,
        detail: &OffsetCommit<'_>,
    ) -> (Self::OffsetCommitState, Option<ErrorCode>);

    /// Removes `member_id` for an expired session. As in Kafka's
    /// [`expireClassicGroupMemberHeartbeat`], a member keeps its place while its `JoinGroup`
    /// or `SyncGroup` is parked. Kafka [times out] a new member after [five minutes] in a join
    /// phase. Nisshi keeps it because the rebalance timeout already limits the join phase.
    ///
    /// As in Kafka's [`removeMemberAndUpdateClassicGroup`], a removal starts a rebalance
    /// if the group has no join phase. During a join phase, a removal ends the phase if every
    /// remaining member has joined and no member id is pending.
    ///
    /// In a stable group the removal also drops members who haven't sent `SyncGroup`, if
    /// `passed` holds the group's sync wait, as [`Wrapper::settle`] takes it. If the group still
    /// awaits the leader's assignment, those members stay for the new join phase.
    ///
    /// Use [`Wrapper::expire_members`] when several sessions lapse together. This step
    /// doesn't check the last contact. Ending a join phase restarts every remaining session.
    /// If the group awaits the leader's assignment, starting a rebalance restarts the sessions
    /// of members who sent `SyncGroup`. In a stable group it restarts none.
    ///
    /// [times out]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4586-L4591
    /// [five minutes]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorConfig.java#L256
    /// [`expireClassicGroupMemberHeartbeat`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4423-L4458
    /// [`removeMemberAndUpdateClassicGroup`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4473-L4493
    fn expire_member(
        self,
        now: SystemTime,
        member_id: &str,
        passed: &PassedDeadlines,
    ) -> (Self::ExpireState, ExpireOutcome);
}

#[derive(Clone, Debug)]
pub enum Wrapper {
    Forming(Inner<Forming>),
    Formed(Inner<Formed>),
}

impl fmt::Display for Wrapper {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Wrapper::Forming(inner) => write!(f, "wrap: {}", inner),
            Wrapper::Formed(inner) => write!(f, "wrap: {}", inner),
        }
    }
}

impl PartialEq for Wrapper {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Forming(sinner), Self::Forming(oinner)) => sinner == oinner,
            (Self::Formed(sinner), Self::Formed(oinner)) => sinner == oinner,
            _ => false,
        }
    }
}

impl Hash for Wrapper {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::Forming(inner) => {
                state.write_u8(3);
                inner.hash(state)
            }
            Self::Formed(inner) => {
                state.write_u8(5);
                inner.hash(state)
            }
        }
    }
}

impl From<Inner<Forming>> for Wrapper {
    fn from(value: Inner<Forming>) -> Self {
        Self::Forming(value)
    }
}

impl From<Inner<Formed>> for Wrapper {
    fn from(value: Inner<Formed>) -> Self {
        Self::Formed(value)
    }
}

impl From<&Wrapper> for GroupDetail {
    fn from(value: &Wrapper) -> Self {
        match value {
            Wrapper::Forming(inner) => GroupDetail {
                session_timeout_ms: inner.session_timeout_ms,
                rebalance_timeout_ms: inner.rebalance_timeout_ms,
                members: inner
                    .members
                    .iter()
                    .map(|(member_id, member)| (member_id.clone(), member.into()))
                    .collect(),
                generation_id: inner.generation_id,
                skip_assignment: inner.skip_assignment,
                inception: inner.inception,
                state: GroupState::Forming {
                    protocol_type: inner.state.protocol_type().map(ToOwned::to_owned),
                    protocol_name: inner.state.protocol_name().map(ToOwned::to_owned),
                    leader: inner.state.leader().map(ToOwned::to_owned),
                },
                rebalance: Box::new(GroupRebalance {
                    join_phase: inner.state.join_phase.clone(),
                    pending_sync: inner.pending_sync.clone(),
                    pending_members: inner.pending_members.clone(),
                }),
            },

            Wrapper::Formed(inner) => GroupDetail {
                session_timeout_ms: inner.session_timeout_ms,
                rebalance_timeout_ms: inner.rebalance_timeout_ms,
                members: inner
                    .members
                    .iter()
                    .map(|(member_id, member)| (member_id.clone(), member.into()))
                    .collect(),
                generation_id: inner.generation_id,
                skip_assignment: inner.skip_assignment,
                inception: inner.inception,
                state: GroupState::Formed {
                    protocol_type: inner.state.protocol_type.clone(),
                    protocol_name: inner.state.protocol_name.clone(),
                    leader: inner.state.leader.clone(),
                    assignments: inner.state.assignments.clone(),
                },
                rebalance: Box::new(GroupRebalance {
                    join_phase: None,
                    pending_sync: inner.pending_sync.clone(),
                    pending_members: inner.pending_members.clone(),
                }),
            },
        }
    }
}

impl Wrapper {
    pub fn from_group_detail(group_detail: GroupDetail) -> Self {
        let GroupRebalance {
            join_phase,
            pending_sync,
            pending_members,
        } = *group_detail.rebalance;

        match group_detail.state {
            GroupState::Forming {
                protocol_type,
                protocol_name,
                mut leader,
            } => {
                if let Some(ref leader_id) = leader
                    && !group_detail.members.contains_key(leader_id)
                {
                    _ = leader.take();
                }

                let mut inner = Inner {
                    session_timeout_ms: group_detail.session_timeout_ms,
                    rebalance_timeout_ms: group_detail.rebalance_timeout_ms,
                    members: group_detail
                        .members
                        .iter()
                        .map(|(member_id, member)| (member_id.clone(), member.into()))
                        .collect(),
                    generation_id: group_detail.generation_id,
                    state: Forming {
                        join_phase,
                        ..Forming::from_parts(protocol_type, protocol_name, leader)
                    },
                    skip_assignment: group_detail.skip_assignment,
                    inception: group_detail.inception,
                    pending_members,
                    pending_sync,
                };

                // A broker that stored the group without its rebalance state held each request
                // for a fixed time. Its forming group with members has no deadline, so the
                // coordinator gives it a join phase that every member must rejoin. The deadline
                // comes from the stored group, so that each read of the group finds the same value,
                // which identifies the wait.
                if inner.state.join_phase.is_none()
                    && inner.pending_sync.is_none()
                    && !inner.members.is_empty()
                {
                    let last_contact = inner
                        .members
                        .values()
                        .filter_map(|member| member.last_contact)
                        .max()
                        .unwrap_or(inner.inception);

                    inner.state.join_phase = Some(JoinPhase {
                        deadline: last_contact + inner.rebalance_timeout(),
                        joined: BTreeSet::new(),
                        initial_delay: None,
                    });
                }

                Self::Forming(inner)
            }

            GroupState::Formed {
                protocol_type,
                protocol_name,
                leader,
                assignments,
            } => Self::Formed(Inner {
                session_timeout_ms: group_detail.session_timeout_ms,
                rebalance_timeout_ms: group_detail.rebalance_timeout_ms,
                members: group_detail
                    .members
                    .iter()
                    .map(|(member_id, member)| (member_id.clone(), member.into()))
                    .collect(),
                generation_id: group_detail.generation_id,
                state: Formed {
                    protocol_type,
                    protocol_name,
                    leader,
                    assignments,
                },
                skip_assignment: group_detail.skip_assignment,
                inception: group_detail.inception,
                pending_members,
                pending_sync,
            }),
        }
    }

    pub fn generation_id(&self) -> i32 {
        match self {
            Self::Forming(inner) => inner.generation_id,
            Self::Formed(inner) => inner.generation_id,
        }
    }

    pub fn inception(&self) -> SystemTime {
        match self {
            Self::Forming(inner) => inner.inception,
            Self::Formed(inner) => inner.inception,
        }
    }

    pub fn session_timeout_ms(&self) -> i32 {
        match self {
            Self::Forming(inner) => inner.session_timeout_ms,
            Self::Formed(inner) => inner.session_timeout_ms,
        }
    }

    pub fn rebalance_timeout_ms(&self) -> Option<i32> {
        match self {
            Self::Forming(inner) => inner.rebalance_timeout_ms,
            Self::Formed(inner) => inner.rebalance_timeout_ms,
        }
    }

    pub fn protocol_type(&self) -> Option<&str> {
        match self {
            Self::Forming(inner) => inner.state.protocol_type(),
            Self::Formed(inner) => Some(inner.state.protocol_type.as_str()),
        }
    }

    pub fn protocol_name(&self) -> Option<&str> {
        match self {
            Self::Forming(inner) => inner.state.protocol_name(),
            Self::Formed(inner) => Some(inner.state.protocol_name.as_str()),
        }
    }

    pub fn leader(&self) -> Option<&str> {
        match self {
            Self::Forming(inner) => inner.state.leader(),
            Self::Formed(inner) => Some(inner.state.leader.as_str()),
        }
    }

    pub fn skip_assignment(&self) -> Option<&bool> {
        match self {
            Self::Forming(inner) => inner.skip_assignment.as_ref(),
            Self::Formed(inner) => inner.skip_assignment.as_ref(),
        }
    }

    fn rebalance_timeout(&self) -> Duration {
        match self {
            Self::Forming(inner) => inner.rebalance_timeout(),
            Self::Formed(inner) => inner.rebalance_timeout(),
        }
    }

    /// Returns the hold limit of a request to this group: the longest time that the coordinator
    /// holds the request, twice the larger of the group's rebalance timeout and
    /// `rebalance_timeout_ms`. Each broker starts a new timer for a phase it first reads.
    /// Repeated handoffs can extend the phase past this limit. The coordinator answers the
    /// held request at the limit so the client can rejoin.
    pub fn hold_limit(&self, rebalance_timeout_ms: Option<i32>) -> Duration {
        rebalance_timeout_ms
            .and_then(positive_millis)
            .unwrap_or_default()
            .max(self.rebalance_timeout())
            .saturating_mul(2)
    }

    /// Returns the members and the pending member ids that the join phase waits for.
    pub fn waiting_for(&self) -> Vec<String> {
        match self {
            Self::Forming(inner) => inner
                .state
                .join_phase
                .as_ref()
                .map(|join_phase| {
                    inner
                        .members
                        .keys()
                        .filter(|member_id| !join_phase.joined.contains(*member_id))
                        .chain(inner.pending_members.keys())
                        .cloned()
                        .collect()
                })
                .unwrap_or_default(),

            Self::Formed(_) => Vec::new(),
        }
    }

    /// Returns the join phase in progress, if the group is in Kafka's `PreparingRebalance`.
    pub fn join_phase(&self) -> Option<&JoinPhase> {
        match self {
            Self::Forming(inner) => inner.state.join_phase.as_ref(),
            Self::Formed(_) => None,
        }
    }

    /// Uses stored wall times for sessions and waits, including an extension of the initial
    /// delay if both deadlines have passed. Ending a join phase restarts every remaining
    /// session, even if a static member didn't rejoin.
    #[instrument(skip(self, now))]
    pub fn settle_with_sessions(self, group_id: &str, now: SystemTime) -> Self {
        let passed = self.waits().filter(|(_, at)| *at <= now).collect();
        let settled = self
            .expire_lapsed_sessions(now, &passed)
            .settle(group_id, now, &passed);
        if let Some(phase) = settled.join_phase()
            && phase.deadline <= now
        {
            let extension = PassedDeadlines::from_iter([(Deadline::Join, phase.deadline)]);
            settled.settle(group_id, now, &extension)
        } else {
            settled
        }
    }

    fn expire_lapsed_sessions(self, now: SystemTime, passed: &PassedDeadlines) -> Self {
        let mut member_ids = self.member_ids();
        member_ids.retain(|member_id| {
            self.last_contact(member_id).is_none_or(|last_contact| {
                now.duration_since(last_contact).unwrap_or_default()
                    >= self.session_timeout(member_id)
            })
        });

        self.expire_members(now, member_ids.iter().map(String::as_str), passed)
            .0
    }

    /// Expires the given members together before a rebalance can restart any sessions.
    /// Returns [`ExpireOutcome::Removed`] if at least one member leaves. The group keeps
    /// members waiting in `JoinGroup` or `SyncGroup` even when it removes others in the same batch.
    pub fn expire_members<'a>(
        self,
        now: SystemTime,
        expired: impl IntoIterator<Item = &'a str>,
        passed: &PassedDeadlines,
    ) -> (Self, ExpireOutcome) {
        match self {
            Self::Forming(inner) => {
                let (inner, outcome) = inner.expire_members(now, expired);
                (Self::Forming(inner), outcome)
            }
            Self::Formed(inner) => inner.expire_members(now, expired, passed),
        }
    }

    /// Returns the next deadline for the group or a member whose request isn't parked.
    /// If a member has no last contact, it has no deadline. Unless its request is parked,
    /// [settlement](Self::settle_with_sessions) removes it at once.
    pub fn next_change(&self) -> Option<SystemTime> {
        self.member_ids()
            .iter()
            .filter(|member_id| !self.is_parked(member_id))
            .filter_map(|member_id| {
                self.last_contact(member_id)
                    .map(|last_contact| last_contact + self.session_timeout(member_id))
            })
            .chain(self.waits().map(|(_, at)| at))
            .min()
    }

    /// Returns the reply for an accepted join without applying its request again.
    ///
    /// Kafka [replaces the waiting callback] when another join updates the member.
    /// Nisshi brokers can hold both requests on separate connections, so each reads
    /// the current membership. Replaying the older request could undo the update
    /// or start a new rebalance after the leader has synced.
    ///
    /// [replaces the waiting callback]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupMetadata.scala#L518-L535
    pub fn resume_join(&self, member_id: &str, group_instance_id: Option<&str>) -> Reply {
        match self {
            Self::Forming(inner) => {
                if let Err(error) = inner.validate_member(member_id, group_instance_id) {
                    return join_error(member_id, error);
                }
                if let Some(phase) = &inner.state.join_phase
                    && !phase.joined.contains(member_id)
                {
                    return join_error(member_id, ErrorCode::RebalanceInProgress);
                }
                inner.reply_to_joined(member_id)
            }
            Self::Formed(inner) => {
                if let Err(error) = inner.validate_member(member_id, group_instance_id) {
                    return join_error(member_id, error);
                }
                Reply::Ready(inner.join_response(member_id, &inner.state.leader, false))
            }
        }
    }

    /// Applies the waits in `passed`. When a join wait expires, the phase can end or start
    /// another delay. Time any new waits on the returned group. A pending id expires at the
    /// end of its wait. Members that miss the sync wait leave the group. `now` only stamps what
    /// the changes write: the deadline of a wait that they start, and the contacts that they
    /// restart. It doesn't expire sessions. If a session has expired, call
    /// [`Group::expire_member`] first.
    ///
    /// The caller times each wait from [`Self::deadlines`], and builds `passed` from the group
    /// that it passes here, after its session expiries, because an expiry can start a new wait.
    /// An entry whose stored value isn't the group's changes nothing.
    ///
    /// Call this before each request and again when the first wait ends. A join phase can end
    /// while every member waits for a reply.
    #[instrument(skip(self, now, passed))]
    pub fn settle(self, group_id: &str, now: SystemTime, passed: &PassedDeadlines) -> Self {
        match self {
            Self::Forming(mut inner) => {
                let was_completing_rebalance = inner.is_completing_rebalance();
                let forgot_pending = inner.forget_pending_members(passed);

                if inner.state.join_phase.is_some() {
                    // Even during the initial delay, Kafka ends the join phase if the last
                    // pending member id expires and every member has joined.
                    if forgot_pending {
                        inner.complete_join_if_all_joined(now);
                    }

                    inner.end_join_phase_after_deadline(now, passed);
                } else if was_completing_rebalance && inner.remove_members_pending_sync(passed) {
                    inner.rebalance_after_removal(now);
                }

                Self::Forming(inner)
            }

            Self::Formed(mut inner) => {
                _ = inner.forget_pending_members(passed);

                if !inner.remove_members_pending_sync(passed) {
                    Self::Formed(inner)
                } else {
                    inner.rebalance_after_removal(now)
                }
            }
        }
    }

    /// Returns each wait that the group stores, with the length that it lasts from when a
    /// coordinator first reads it, as Kafka gives each timer a length when it schedules it.
    ///
    /// A join phase lasts the group's rebalance timeout, or its delay while the group forms from
    /// empty, and the sync wait lasts the rebalance timeout. The group doesn't store a pending
    /// member id's session timeout, so its wait lasts until the stored expiry by the wall clock at
    /// `now`, at most `config.max_session_timeout`, and none once the expiry has passed. The
    /// issuing broker uses the requested session timeout from the start of the join instead,
    /// because its wall clock can change during the write.
    pub fn deadlines(
        &self,
        now: SystemTime,
        config: &GroupCoordinatorConfig,
    ) -> Vec<StoredDeadline> {
        let rebalance_timeout = self.rebalance_timeout();
        self.waits()
            .map(|(deadline, at)| {
                let length = match &deadline {
                    Deadline::Join => self
                        .join_phase()
                        .and_then(|phase| phase.initial_delay)
                        .map_or(rebalance_timeout, |delay| {
                            Duration::from_millis(delay.delay_ms)
                        }),
                    Deadline::Sync => rebalance_timeout,
                    Deadline::PendingMember(_) => at
                        .duration_since(now)
                        .unwrap_or_default()
                        .min(config.max_session_timeout),
                };
                StoredDeadline {
                    deadline,
                    at,
                    length,
                }
            })
            .collect()
    }

    fn waits(&self) -> impl Iterator<Item = (Deadline, SystemTime)> {
        let (sync, pending) = match self {
            Self::Forming(inner) => (&inner.pending_sync, &inner.pending_members),
            Self::Formed(inner) => (&inner.pending_sync, &inner.pending_members),
        };
        self.join_phase()
            .map(|phase| (Deadline::Join, phase.deadline))
            .into_iter()
            .chain(sync.as_ref().map(|wait| (Deadline::Sync, wait.deadline)))
            .chain(
                pending
                    .iter()
                    .map(|(member, expiry)| (Deadline::PendingMember(member.clone()), *expiry)),
            )
    }

    /// Returns whether `member_id` waits in a join phase or for the leader's assignment, so that
    /// [`Group::expire_member`] refuses to expire it.
    pub fn is_parked(&self, member_id: &str) -> bool {
        match self {
            Self::Forming(inner) => {
                inner.members.contains_key(member_id) && inner.is_parked(member_id)
            }
            Self::Formed(_) => false,
        }
    }

    /// Returns the member's session timeout. If the member has none, use the group
    /// timeout, or 45 seconds if the group timeout is zero or negative.
    pub fn session_timeout(&self, member_id: &str) -> Duration {
        match self {
            Self::Forming(inner) => inner.session_timeout_of(member_id),
            Self::Formed(inner) => inner.session_timeout_of(member_id),
        }
    }

    pub fn contains_member(&self, member_id: &str) -> bool {
        match self {
            Self::Forming(inner) => inner.members.contains_key(member_id),
            Self::Formed(inner) => inner.members.contains_key(member_id),
        }
    }

    /// Returns the id of each member of the group.
    pub fn member_ids(&self) -> Vec<String> {
        match self {
            Self::Forming(inner) => inner.members.keys().cloned().collect(),
            Self::Formed(inner) => inner.members.keys().cloned().collect(),
        }
    }

    /// Returns when `member_id` last made contact with the coordinator, or `None` if it isn't a
    /// member or the group stores no contact for it.
    ///
    /// Every broker reads the same wall-clock time. If the clock steps, the age of this
    /// contact can differ from the elapsed time.
    pub fn last_contact(&self, member_id: &str) -> Option<SystemTime> {
        match self {
            Self::Forming(inner) => inner.members.get(member_id),
            Self::Formed(inner) => inner.members.get(member_id),
        }
        .and_then(|member| member.last_contact)
    }
}

impl Group for Wrapper {
    type JoinState = Wrapper;
    type SyncState = Wrapper;
    type HeartbeatState = Wrapper;
    type LeaveState = Wrapper;
    type OffsetCommitState = Wrapper;
    type ExpireState = Wrapper;

    fn join(
        self,
        now: SystemTime,
        request: &JoinRequest<'_>,
        initial_rebalance_delay: Duration,
    ) -> (Wrapper, Reply) {
        match self {
            Self::Forming(inner) => {
                let (state, reply) = inner.join(now, request, initial_rebalance_delay);
                (state.into(), reply)
            }

            Self::Formed(inner) => inner.join(now, request, initial_rebalance_delay),
        }
    }

    fn expire_member(
        self,
        now: SystemTime,
        member_id: &str,
        passed: &PassedDeadlines,
    ) -> (Wrapper, ExpireOutcome) {
        match self {
            Self::Forming(inner) => {
                let (state, expiry) = inner.expire_member(now, member_id, passed);
                (state.into(), expiry)
            }

            Self::Formed(inner) => inner.expire_member(now, member_id, passed),
        }
    }

    fn sync(self, now: SystemTime, request: &SyncRequest<'_>) -> (Wrapper, Reply) {
        match self {
            Wrapper::Forming(inner) => inner.sync(now, request),

            Wrapper::Formed(inner) => {
                let (state, reply) = inner.sync(now, request);
                (state.into(), reply)
            }
        }
    }

    fn leave(
        self,
        now: SystemTime,
        group_id: &str,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> (Wrapper, Body) {
        match self {
            Wrapper::Forming(inner) => {
                let (state, body) = inner.leave(now, group_id, member_id, members);
                (state.into(), body)
            }

            Wrapper::Formed(inner) => inner.leave(now, group_id, member_id, members),
        }
    }

    fn check_offset_commit(
        self,
        now: SystemTime,
        detail: &OffsetCommit<'_>,
    ) -> (Wrapper, Option<ErrorCode>) {
        match self {
            Wrapper::Forming(inner) => {
                let (state, error_code) = inner.check_offset_commit(now, detail);
                (state.into(), error_code)
            }

            Wrapper::Formed(inner) => {
                let (state, error_code) = inner.check_offset_commit(now, detail);
                (state.into(), error_code)
            }
        }
    }

    fn heartbeat(
        self,
        now: SystemTime,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> (Wrapper, Body) {
        debug!(
            ?now,
            ?group_id,
            ?generation_id,
            ?member_id,
            ?group_instance_id
        );

        match self {
            Wrapper::Forming(inner) => {
                let (state, body) =
                    inner.heartbeat(now, group_id, generation_id, member_id, group_instance_id);
                (state.into(), body)
            }

            Wrapper::Formed(inner) => {
                let (state, body) =
                    inner.heartbeat(now, group_id, generation_id, member_id, group_instance_id);
                (state.into(), body)
            }
        }
    }
}

/// Kafka's Empty, PreparingRebalance and CompletingRebalance states. A group with a join phase is
/// in PreparingRebalance. Without one, a group with members is in CompletingRebalance, and a group
/// without members is Empty.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Forming {
    protocol: Option<Protocol>,
    join_phase: Option<JoinPhase>,
}

/// The protocol a forming group has settled on, and its leader if it has one.
///
/// A group takes its protocol from the first member to join, and only then
/// chooses a leader, so a leader without a protocol cannot be represented.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Protocol {
    protocol_type: String,
    protocol_name: String,
    leader: Option<String>,
}

impl Forming {
    /// Build from the stored group record, which keeps the three parts
    /// separately. A record without both a type and a name has no protocol,
    /// and so no leader.
    fn from_parts(
        protocol_type: Option<String>,
        protocol_name: Option<String>,
        leader: Option<String>,
    ) -> Self {
        Self {
            protocol: protocol_type
                .zip(protocol_name)
                .map(|(protocol_type, protocol_name)| Protocol {
                    protocol_type,
                    protocol_name,
                    leader,
                }),
            join_phase: None,
        }
    }

    fn protocol_type(&self) -> Option<&str> {
        self.protocol
            .as_ref()
            .map(|protocol| protocol.protocol_type.as_str())
    }

    fn protocol_name(&self) -> Option<&str> {
        self.protocol
            .as_ref()
            .map(|protocol| protocol.protocol_name.as_str())
    }

    fn leader(&self) -> Option<&str> {
        self.protocol
            .as_ref()
            .and_then(|protocol| protocol.leader.as_deref())
    }

    fn set_leader(&mut self, leader: Option<String>) {
        if let Some(protocol) = self.protocol.as_mut() {
            protocol.leader = leader;
        }
    }
}

impl fmt::Display for Forming {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Forming({}/{}/{}/{})",
            self.protocol_type().unwrap_or("?"),
            self.protocol_name().unwrap_or("?"),
            self.leader().unwrap_or("?"),
            self.join_phase
                .as_ref()
                .map_or("-".to_owned(), |join_phase| join_phase
                    .joined
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", "))
        )
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Formed {
    protocol_type: String,
    protocol_name: String,
    leader: String,
    assignments: BTreeMap<String, Bytes>,
}

impl fmt::Display for Formed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Formed({}/{}/{}/[{}])",
            self.protocol_type,
            self.protocol_name,
            self.leader,
            self.assignments
                .keys()
                .cloned()
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

#[derive(Clone, Debug, PartialEq, Hash)]
pub struct Inner<S> {
    /// The session timeout of the member that formed the group. A member stored without a
    /// session timeout of its own lapses on it, and the group takes it as its rebalance timeout
    /// when no member gave one.
    session_timeout_ms: i32,
    /// The largest rebalance timeout of a member that joined since the group was last empty.
    /// Kafka uses the largest rebalance timeout of the current members. Nisshi doesn't store a
    /// timeout for each member, so a member that leaves can't shorten the group's timeout until
    /// the group is empty again.
    rebalance_timeout_ms: Option<i32>,
    members: BTreeMap<String, Member>,
    generation_id: i32,
    state: S,
    skip_assignment: Option<bool>,
    inception: SystemTime,
    pending_members: BTreeMap<String, SystemTime>,
    pending_sync: Option<PendingSync>,
}

impl<S> fmt::Display for Inner<S>
where
    S: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "state: {}, generation: {}, members: [{}]",
            self.state,
            self.generation_id,
            self.members.keys().cloned().collect::<Vec<_>>().join(", ")
        )
    }
}

impl Default for Inner<Forming> {
    fn default() -> Self {
        Self::new()
    }
}

impl Inner<Forming> {
    /// Returns an empty group, created now by the system clock.
    pub fn new() -> Self {
        Self::new_at(SystemTime::now())
    }

    /// Returns an empty group created at `now`. Pass the time on the clock that runs the group.
    ///
    /// If a stored group is still forming and has members but neither a join phase nor a pending
    /// sync, [`Wrapper::from_group_detail`] sets a join deadline. It adds the rebalance timeout to
    /// the latest contact, or to the creation time if every member lacks a last contact.
    pub fn new_at(now: SystemTime) -> Self {
        Self {
            session_timeout_ms: Default::default(),
            rebalance_timeout_ms: Default::default(),
            members: Default::default(),
            generation_id: 0,
            state: Forming::default(),
            skip_assignment: Some(false),
            inception: now,
            pending_members: Default::default(),
            pending_sync: None,
        }
    }
}

/// Returns `milliseconds` as a duration, or `None` if it is not positive.
pub(super) fn positive_millis(milliseconds: i32) -> Option<Duration> {
    u64::try_from(milliseconds)
        .ok()
        .filter(|milliseconds| *milliseconds > 0)
        .map(Duration::from_millis)
}

fn new_member_id(prefix: Option<&str>) -> String {
    match prefix {
        Some(prefix) => format!("{prefix}-{}", Uuid::new_v4()),
        None => format!("{}", Uuid::new_v4()),
    }
}

/// Returns a `JoinGroup` reply that reports `error_code` to `member_id`.
fn join_error(member_id: &str, error_code: ErrorCode) -> Reply {
    Reply::Ready(response::join_error(member_id, error_code))
}

/// Returns a `SyncGroup` reply that reports `error_code`.
fn sync_error(error_code: ErrorCode) -> Reply {
    Reply::Ready(response::sync_error(error_code))
}

impl<S> Inner<S>
where
    S: Debug,
{
    fn session_timeout(&self) -> Duration {
        positive_millis(self.session_timeout_ms).unwrap_or(FALLBACK_SESSION_TIMEOUT)
    }

    /// Returns the session timeout of `member_id`, or the group's if the member has none of its
    /// own, as Kafka times each member on its own [`sessionTimeoutMs`].
    ///
    /// [`sessionTimeoutMs`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1282-L1284
    fn session_timeout_of(&self, member_id: &str) -> Duration {
        self.members
            .get(member_id)
            .and_then(|member| member.session_timeout_ms)
            .and_then(positive_millis)
            .unwrap_or_else(|| self.session_timeout())
    }

    /// The time that the coordinator gives each phase of a rebalance.
    fn rebalance_timeout(&self) -> Duration {
        self.rebalance_timeout_ms
            .and_then(positive_millis)
            .unwrap_or_else(|| self.session_timeout())
    }

    fn member_list(&self) -> Vec<JoinGroupResponseMember> {
        self.members
            .values()
            .map(|member| member.join_response.clone())
            .collect()
    }

    fn static_member_id(&self, group_instance_id: &str) -> Option<&str> {
        self.members.iter().find_map(|(member_id, member)| {
            (member.join_response.group_instance_id.as_deref() == Some(group_instance_id))
                .then_some(member_id.as_str())
        })
    }

    /// Checks that `member_id` is a member, and that it is the member that holds
    /// `group_instance_id`, as Kafka's [`validateMember`] does.
    ///
    /// [`validateMember`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/classic/ClassicGroup.java#L793
    fn validate_member(
        &self,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Result<(), ErrorCode> {
        if let Some(group_instance_id) = group_instance_id {
            match self.static_member_id(group_instance_id) {
                None => return Err(ErrorCode::UnknownMemberId),
                Some(existing) if existing != member_id => {
                    info!(
                        member_id,
                        group_instance_id, existing, "fenced by the existing static member"
                    );
                    return Err(ErrorCode::FencedInstanceId);
                }
                Some(_) => {}
            }
        }

        if self.members.contains_key(member_id) {
            Ok(())
        } else {
            Err(ErrorCode::UnknownMemberId)
        }
    }

    fn has_joined_with(&self, member_id: &str, metadata: &Bytes) -> bool {
        self.members
            .get(member_id)
            .is_some_and(|member| member.join_response.metadata == *metadata)
    }

    /// Raises the group's rebalance timeout to `rebalance_timeout_ms` if that is larger.
    fn raise_rebalance_timeout(&mut self, rebalance_timeout_ms: i32) {
        self.rebalance_timeout_ms = Some(
            self.rebalance_timeout_ms
                .map_or(rebalance_timeout_ms, |current| {
                    current.max(rebalance_timeout_ms)
                }),
        );
    }

    /// Adds or updates the member `member_id` from `request`.
    fn upsert_member(
        &mut self,
        now: SystemTime,
        member_id: &str,
        request: &JoinRequest<'_>,
        metadata: &Bytes,
    ) {
        self.raise_rebalance_timeout(request.rebalance_timeout_ms);

        let member = self
            .members
            .entry(member_id.to_owned())
            .or_insert_with(|| Member {
                join_response: JoinGroupResponseMember::default()
                    .member_id(member_id.to_owned())
                    .group_instance_id(request.group_instance_id.map(ToOwned::to_owned)),
                ..Member::default()
            });

        member.join_response.metadata = metadata.clone();
        member.last_contact = Some(now);
        member.session_timeout_ms = Some(request.session_timeout.as_millis());
        member.client_id = request.client_id.unwrap_or_default().to_owned();
        member.client_host = request.client_host.unwrap_or_default().to_owned();
    }

    /// Forgets each pending member id whose wait has passed. Returns whether it forgot one.
    fn forget_pending_members(&mut self, passed: &PassedDeadlines) -> bool {
        let before = self.pending_members.len();
        self.pending_members.retain(|member_id, expires| {
            let keep = !passed.has(Deadline::PendingMember(member_id.clone()), *expires);
            if !keep {
                info!(
                    member_id,
                    "forgot pending member id after its session timeout"
                );
            }
            keep
        });
        before > self.pending_members.len()
    }

    /// Removes `member_ids` from the members waiting to sync.
    fn forget_pending_sync(&mut self, member_ids: &[&str]) {
        if let Some(pending_sync) = self.pending_sync.as_mut() {
            for member_id in member_ids {
                _ = pending_sync.members.remove(*member_id);
            }

            if pending_sync.members.is_empty() {
                self.pending_sync = None;
            }
        }
    }

    /// Removes each member that has not sent `SyncGroup` when the sync wait has passed, static members
    /// too, as Kafka's [`expirePendingSync`] does. Returns whether it removed any member.
    ///
    /// [`expirePendingSync`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4854
    fn remove_members_pending_sync(&mut self, passed: &PassedDeadlines) -> bool {
        match self.pending_sync.take() {
            Some(pending_sync) if passed.has(Deadline::Sync, pending_sync.deadline) => {
                info!(members = ?pending_sync.members, "removed members that didn't sync");

                let before = self.members.len();
                for member_id in &pending_sync.members {
                    _ = self.members.remove(member_id);
                }
                self.members.len() != before
            }

            pending_sync => {
                self.pending_sync = pending_sync;
                false
            }
        }
    }

    /// Answers a member that is leaving, and removes it or its pending member id. Returns whether
    /// the leave was valid.
    fn remove_leaving(
        &mut self,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> (MemberResponse, bool) {
        let response = MemberResponse::default()
            .member_id(member_id.to_owned())
            .group_instance_id(group_instance_id.map(ToOwned::to_owned));

        let removing = match group_instance_id {
            Some(group_instance_id) => match self.static_member_id(group_instance_id) {
                None => Err(ErrorCode::UnknownMemberId),
                Some(existing) if !member_id.is_empty() && existing != member_id => {
                    Err(ErrorCode::FencedInstanceId)
                }
                Some(existing) => Ok(existing.to_owned()),
            },

            None if self.pending_members.remove(member_id).is_some() => {
                return (response.error_code(ErrorCode::None.into()), true);
            }

            None if self.members.contains_key(member_id) => Ok(member_id.to_owned()),

            None => Err(ErrorCode::UnknownMemberId),
        };

        match removing {
            Ok(removing) => {
                _ = self.members.remove(&removing);
                self.forget_pending_sync(&[removing.as_str()]);
                info!(member_id = removing, "left the group");
                (response.error_code(ErrorCode::None.into()), true)
            }

            Err(error_code) => (response.error_code(error_code.into()), false),
        }
    }

    /// Answers each leaving member, and removes it or its pending member id. Returns whether a
    /// leave was valid.
    fn remove_leaving_members(
        &mut self,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> (Vec<MemberResponse>, bool) {
        let mut any_left = false;

        let responses = match member_id {
            Some(member_id) => {
                let (response, left) = self.remove_leaving(member_id, None);
                any_left |= left;
                vec![response]
            }

            None => members
                .unwrap_or_default()
                .iter()
                .map(|member| {
                    let (response, left) =
                        self.remove_leaving(&member.member_id, member.group_instance_id.as_deref());
                    any_left |= left;
                    response
                })
                .collect(),
        };

        (responses, any_left)
    }

    /// Fences an offset commit as Kafka's [`validateOffsetCommit`] does. A commit without a
    /// generation or a member, from a simple consumer or an admin client, needs an empty
    /// group. Any other commit must come from a member in the group's current generation. A
    /// member that commits while the group waits for the leader's assignment gets
    /// `REBALANCE_IN_PROGRESS`, unless the commit is transactional, which Kafka does not hold
    /// to the group's state.
    ///
    /// [`validateOffsetCommit`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/classic/ClassicGroup.java#L825
    #[instrument(skip(self, now, detail), fields(generation_id = detail.generation_id_or_member_epoch, member_id = detail.member_id))]
    fn offset_commit_fence(
        &mut self,
        now: SystemTime,
        detail: &OffsetCommit<'_>,
        is_completing_rebalance: bool,
    ) -> Option<ErrorCode> {
        let generation_id = detail.generation_id_or_member_epoch.unwrap_or(-1);
        let member_id = detail.member_id.unwrap_or_default();

        if generation_id < 0 && self.members.is_empty() {
            return None;
        }

        if generation_id >= 0 || !member_id.is_empty() || detail.group_instance_id.is_some() {
            if let Err(error_code) = self.validate_member(member_id, detail.group_instance_id) {
                return Some(error_code);
            }

            if generation_id != self.generation_id {
                return Some(ErrorCode::IllegalGeneration);
            }
        } else if !self.members.is_empty() {
            return Some(ErrorCode::UnknownMemberId);
        }

        if is_completing_rebalance && !detail.is_transactional {
            return Some(ErrorCode::RebalanceInProgress);
        }

        if !detail.is_transactional
            && let Some(member) = self.members.get_mut(member_id)
        {
            member.last_contact = Some(now);
        }

        None
    }
}

impl Inner<Forming> {
    /// Returns whether the member has a parked `JoinGroup` or `SyncGroup`.
    fn is_parked(&self, member_id: &str) -> bool {
        match self.state.join_phase.as_ref() {
            Some(join_phase) => join_phase.joined.contains(member_id),
            None => self
                .pending_sync
                .as_ref()
                .is_none_or(|pending_sync| !pending_sync.members.contains(member_id)),
        }
    }

    fn replace_missing_leader(&mut self) {
        if self
            .state
            .leader()
            .is_some_and(|leader| !self.members.contains_key(leader))
        {
            let leader = self.members.keys().next().cloned();
            self.state.set_leader(leader);
        }
    }

    fn expire_members<'a>(
        mut self,
        now: SystemTime,
        member_ids: impl IntoIterator<Item = &'a str>,
    ) -> (Self, ExpireOutcome) {
        let mut outcome = ExpireOutcome::NotAMember;
        for member_id in member_ids {
            if !self.members.contains_key(member_id) {
                continue;
            }
            if self.is_parked(member_id) {
                tracing::trace!(member_id, "kept a parked member after its session timeout");
                if outcome == ExpireOutcome::NotAMember {
                    outcome = ExpireOutcome::Parked;
                }
            } else {
                _ = self.members.remove(member_id);
                outcome = ExpireOutcome::Removed;
            }
        }

        // Rebalancing can unpark members and restart their sessions. Decide which
        // members to keep while the whole group is still in the same phase.
        if outcome == ExpireOutcome::Removed {
            self.rebalance_after_removal(now);
        }
        (self, outcome)
    }

    fn rebalance_after_removal(&mut self, now: SystemTime) {
        self.replace_missing_leader();
        if self.state.join_phase.is_none() {
            self.prepare_rebalance(now);
        }
        self.complete_join_if_all_joined(now);
    }

    fn forget_removed_members(&mut self) {
        self.replace_missing_leader();

        if let Some(join_phase) = self.state.join_phase.as_mut() {
            join_phase
                .joined
                .retain(|member_id| self.members.contains_key(member_id));
        }

        let members = &self.members;
        if let Some(pending_sync) = self.pending_sync.as_mut() {
            pending_sync
                .members
                .retain(|member_id| members.contains_key(member_id));
        }
    }

    fn is_completing_rebalance(&self) -> bool {
        self.state.join_phase.is_none() && !self.members.is_empty()
    }

    /// Starts a join phase in a group with members, which ends when every member has rejoined, or
    /// at the rebalance timeout, as Kafka's [`prepareRebalance`] does. Each member waiting to
    /// sync gets `REBALANCE_IN_PROGRESS`, and its session starts again.
    ///
    /// [`prepareRebalance`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4627
    fn prepare_rebalance(&mut self, now: SystemTime) {
        // A member with a SyncGroup in progress couldn't heartbeat while it waited. Kafka
        // answers the request when the rebalance starts and then reschedules the member's
        // heartbeat, so the member gets a full session timeout to rejoin.
        if self.is_completing_rebalance() {
            self.restart_sessions_of_synced_members(now);
        }

        self.start_join_phase(now);
    }

    /// Restarts the session of each member that has sent `SyncGroup` in this rebalance: each
    /// member that `pending_sync` doesn't list, which is every member when it is `None`. Such a
    /// member waits for the leader's assignment and can't heartbeat while it waits, so its
    /// session starts again when its `SyncGroup` is answered, as Kafka's
    /// [`propagateAssignment`] reschedules each member's heartbeat.
    ///
    /// [`propagateAssignment`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4787-L4796
    fn restart_sessions_of_synced_members(&mut self, now: SystemTime) {
        let pending_sync = self
            .pending_sync
            .as_ref()
            .map(|pending_sync| &pending_sync.members);

        for (member_id, member) in &mut self.members {
            if pending_sync.is_none_or(|pending_sync| !pending_sync.contains(member_id)) {
                member.last_contact = Some(now);
            }
        }
    }

    /// Starts a join phase that ends when every member has rejoined, or at the rebalance timeout.
    fn start_join_phase(&mut self, now: SystemTime) {
        info!(generation_id = self.generation_id, "preparing to rebalance");

        self.pending_sync = None;
        self.state.join_phase = Some(JoinPhase {
            deadline: now + self.rebalance_timeout(),
            joined: BTreeSet::new(),
            initial_delay: None,
        });
    }

    /// Starts the join phase of an empty group, which lasts for `initial_rebalance_delay`, so that
    /// other members can join the same generation.
    ///
    /// Kafka 3.9.1's default coordinator extends the delay for new members only at generation 0
    /// ([`addMemberAndRebalance`]). Kafka 4.0's default coordinator, and 3.9.1 with the new
    /// coordinator enabled, extend it at any generation after the group was empty
    /// ([`addMemberThenRebalanceOrCompleteJoin`]). Nisshi follows 3.9.1's default, the version
    /// that it implements.
    ///
    /// [`addMemberAndRebalance`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1329-L1331
    /// [`addMemberThenRebalanceOrCompleteJoin`]: https://github.com/apache/kafka/blob/4.0.0/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L5159-L5162
    fn prepare_initial_rebalance(&mut self, now: SystemTime, initial_rebalance_delay: Duration) {
        info!(
            generation_id = self.generation_id,
            "preparing the initial rebalance"
        );

        self.pending_sync = None;
        self.state.join_phase = Some(JoinPhase {
            deadline: now + initial_rebalance_delay,
            joined: BTreeSet::new(),
            initial_delay: Some(InitialDelay {
                delay_ms: u64::try_from(initial_rebalance_delay.as_millis()).unwrap_or(u64::MAX),
                remaining_ms: u64::try_from(
                    self.rebalance_timeout()
                        .saturating_sub(initial_rebalance_delay)
                        .as_millis(),
                )
                .unwrap_or(u64::MAX),
                new_member_added: false,
            }),
        });
    }

    fn all_members_joined(&self) -> bool {
        self.pending_members.is_empty()
            && self.state.join_phase.as_ref().is_some_and(|join_phase| {
                self.members.len() <= join_phase.joined.len()
                    && self
                        .members
                        .keys()
                        .all(|member_id| join_phase.joined.contains(member_id))
            })
    }

    /// Ends the join phase if every member has joined and no member id is pending, as Kafka does
    /// when a member joins, except in the join phase of an empty group, which lasts for its delay.
    fn complete_join_if_all_joined_after_join(&mut self, now: SystemTime) {
        if self
            .state
            .join_phase
            .as_ref()
            .is_some_and(|join_phase| join_phase.initial_delay.is_none())
        {
            self.complete_join_if_all_joined(now);
        }
    }

    /// Ends the join phase if every member has joined and no member id is pending, as Kafka does
    /// when a member's session or a pending member id expires, also in the join phase of an empty
    /// group.
    fn complete_join_if_all_joined(&mut self, now: SystemTime) {
        if self.all_members_joined() {
            self.complete_join(now);
        }
    }

    /// Ends the join phase if `passed` holds it. If another new member joined during the delay
    /// at generation zero, the group gets another delay within the rebalance timeout. The next
    /// delay has its own deadline. A broker times it from the first read, as Kafka
    /// schedules the next delay when the last one fires.
    fn end_join_phase_after_deadline(&mut self, now: SystemTime, passed: &PassedDeadlines) {
        if let Some(join_phase) = self.state.join_phase.as_mut()
            && passed.has(Deadline::Join, join_phase.deadline)
        {
            // Older brokers can store the extension flag at any generation.
            if self.generation_id == 0
                && let Some(initial_delay) = join_phase.initial_delay.as_mut()
                && initial_delay.new_member_added
                && initial_delay.remaining_ms > 0
            {
                let delay_ms = initial_delay.delay_ms.min(initial_delay.remaining_ms);

                info!(delay_ms, "extending the initial rebalance for new members");

                initial_delay.remaining_ms = initial_delay
                    .remaining_ms
                    .saturating_sub(initial_delay.delay_ms);
                initial_delay.delay_ms = delay_ms;
                initial_delay.new_member_added = false;
                join_phase.deadline += Duration::from_millis(delay_ms);
            } else {
                self.complete_join(now);
            }
        }
    }

    /// Ends the join phase, as Kafka's [`completeClassicGroupJoin`] does. The coordinator
    /// removes each dynamic member that has not rejoined, and keeps each static member with its
    /// old subscription. If a member joined, the group starts its next generation and waits for
    /// the leader's assignment. A group without members becomes empty.
    ///
    /// [`completeClassicGroupJoin`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4306
    fn complete_join(&mut self, now: SystemTime) {
        let Some(join_phase) = self.state.join_phase.take() else {
            return;
        };

        let generation_id = self.generation_id;

        self.members.retain(|member_id, member| {
            let keep = join_phase.joined.contains(member_id)
                || member.join_response.group_instance_id.is_some();

            if !keep {
                info!(member_id, generation_id, "removed after it didn't rejoin");
            }

            keep
        });

        if !self.members.is_empty()
            && !self
                .members
                .keys()
                .any(|member_id| join_phase.joined.contains(member_id))
        {
            // Only static members that didn't rejoin remain. Kafka waits for another rebalance
            // timeout, until their sessions expire.
            info!(
                generation_id,
                "no member rejoined, waiting another rebalance timeout"
            );

            let mut deadline = now + self.rebalance_timeout();
            // A wall clock step can give the replacement wait the expired timer's identity.
            if deadline == join_phase.deadline {
                deadline += Duration::from_millis(1);
            }
            self.state.join_phase = Some(JoinPhase {
                deadline,
                joined: BTreeSet::new(),
                initial_delay: None,
            });

            return;
        }

        if !self
            .state
            .leader()
            .is_some_and(|leader| join_phase.joined.contains(leader))
        {
            let leader = self
                .members
                .keys()
                .find(|member_id| join_phase.joined.contains(*member_id))
                .cloned();

            self.state.set_leader(leader);
        }

        self.generation_id += 1;

        if self.members.is_empty() {
            info!(generation_id = self.generation_id, "the group is now empty");

            self.state.protocol = None;
            self.pending_sync = None;
        } else {
            info!(
                generation_id = self.generation_id,
                members = self.members.len(),
                leader = self.state.leader(),
                "completed the join phase"
            );

            for member in self.members.values_mut() {
                member.last_contact = Some(now);
            }

            self.pending_sync = Some(PendingSync {
                deadline: now + self.rebalance_timeout(),
                members: self.members.keys().cloned().collect(),
            });
        }
    }

    /// Records that `member_id` joined in the join phase.
    fn mark_joined(&mut self, member_id: &str) {
        if let Some(join_phase) = self.state.join_phase.as_mut() {
            _ = join_phase.joined.insert(member_id.to_owned());
        }
    }

    /// Answers a member that has joined: at once if the join phase has ended, otherwise when it
    /// ends.
    fn reply_to_joined(&self, member_id: &str) -> Reply {
        if self.state.join_phase.is_none() && self.members.contains_key(member_id) {
            Reply::Ready(self.join_response(member_id))
        } else {
            Reply::Held {
                member_id: member_id.to_owned(),
            }
        }
    }

    fn join_response(&self, member_id: &str) -> Body {
        let leader = self.state.leader().unwrap_or_default();

        debug!(join_outcome = ?ErrorCode::None, member_id, leader, generation_id = self.generation_id);

        JoinGroupResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(ErrorCode::None.into())
            .generation_id(self.generation_id)
            .protocol_type(self.state.protocol_type().map(ToOwned::to_owned))
            .protocol_name(self.state.protocol_name().map(ToOwned::to_owned))
            .leader(leader.to_owned())
            .skip_assignment(self.skip_assignment)
            .member_id(member_id.to_owned())
            .members(Some(if leader == member_id {
                self.member_list()
            } else {
                [].into()
            }))
            .into()
    }

    /// Adds a member, and starts a rebalance or ends the join phase, as Kafka's
    /// [`addMemberThenRebalanceOrCompleteJoin`] does.
    ///
    /// [`addMemberThenRebalanceOrCompleteJoin`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4557
    fn add_member(
        mut self,
        now: SystemTime,
        member_id: &str,
        request: &JoinRequest<'_>,
        protocol: &JoinGroupRequestProtocol,
        initial_rebalance_delay: Duration,
    ) -> (Self, Reply) {
        let is_empty = self.members.is_empty() && self.state.join_phase.is_none();

        if self.state.protocol.is_none() {
            self.state.protocol = Some(Protocol {
                protocol_type: request.protocol_type.to_owned(),
                protocol_name: protocol.name.clone(),
                leader: None,
            });

            self.session_timeout_ms = request.session_timeout.as_millis();
            self.rebalance_timeout_ms = None;
        }

        info!(
            member_id,
            generation_id = self.generation_id,
            "adding member"
        );

        self.upsert_member(now, member_id, request, &protocol.metadata);

        if self.state.leader().is_none() {
            self.state.set_leader(Some(member_id.to_owned()));
        }

        match self.state.join_phase.as_mut() {
            Some(join_phase) => {
                if self.generation_id == 0
                    && let Some(initial_delay) = join_phase.initial_delay.as_mut()
                {
                    initial_delay.new_member_added = true;
                }
            }

            None if is_empty => self.prepare_initial_rebalance(now, initial_rebalance_delay),
            None => self.prepare_rebalance(now),
        }

        self.mark_joined(member_id);
        self.complete_join_if_all_joined_after_join(now);
        let reply = self.reply_to_joined(member_id);
        (self, reply)
    }

    /// Updates an existing member that rejoins, and starts a rebalance or ends the join phase.
    fn update_member(
        mut self,
        now: SystemTime,
        member_id: &str,
        request: &JoinRequest<'_>,
        metadata: &Bytes,
    ) -> (Self, Reply) {
        let is_waiting = self
            .state
            .join_phase
            .as_ref()
            .is_some_and(|join_phase| join_phase.joined.contains(member_id))
            && self.has_joined_with(member_id, metadata);

        if is_waiting {
            // The member is parked until the join phase ends, so a duplicate join can
            // change its session timeout without restarting its session.
            if let Some(member) = self.members.get_mut(member_id) {
                member.session_timeout_ms = Some(request.session_timeout.as_millis());
            }
        } else {
            self.upsert_member(now, member_id, request, metadata);

            if self.state.join_phase.is_none() {
                self.prepare_rebalance(now);
            }

            self.mark_joined(member_id);
            self.complete_join_if_all_joined_after_join(now);
        }

        let reply = self.reply_to_joined(member_id);
        (self, reply)
    }

    /// Gives the member that holds `group_instance_id` the member id `new_member_id`, so that a
    /// restarted static member takes the place of its earlier instance, as Kafka's
    /// [`updateStaticMemberThenRebalanceOrCompleteJoin`] does. A forming group then rebalances,
    /// because the leader may already hold the old member id.
    ///
    /// [`updateStaticMemberThenRebalanceOrCompleteJoin`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4938
    fn replace_static_member(
        mut self,
        now: SystemTime,
        old_member_id: &str,
        new_member_id: &str,
        request: &JoinRequest<'_>,
        metadata: &Bytes,
    ) -> (Self, Reply) {
        info!(old_member_id, new_member_id, "replacing static member");

        if let Some(mut member) = self.members.remove(old_member_id) {
            member.join_response.member_id = new_member_id.to_owned();
            _ = self.members.insert(new_member_id.to_owned(), member);
        }

        if self.state.leader() == Some(old_member_id) {
            self.state.set_leader(Some(new_member_id.to_owned()));
        }

        let was_joined = self
            .state
            .join_phase
            .as_mut()
            .is_some_and(|join_phase| join_phase.joined.remove(old_member_id));

        self.upsert_member(now, new_member_id, request, metadata);

        if self.state.join_phase.is_none() {
            self.prepare_rebalance(now);
        } else if was_joined {
            debug!(new_member_id, "the replaced member had joined");
        }

        self.mark_joined(new_member_id);
        self.complete_join_if_all_joined_after_join(now);
        let reply = self.reply_to_joined(new_member_id);
        (self, reply)
    }
}

impl Inner<Formed> {
    fn expire_members<'a>(
        mut self,
        now: SystemTime,
        member_ids: impl IntoIterator<Item = &'a str>,
        passed: &PassedDeadlines,
    ) -> (Wrapper, ExpireOutcome) {
        let mut removed = false;
        for member_id in member_ids {
            removed |= self.members.remove(member_id).is_some();
        }
        if !removed {
            return (self.into(), ExpireOutcome::NotAMember);
        }

        // Starting a rebalance clears the sync deadline. Remove members who missed it
        // before they can enter the new join phase.
        _ = self.remove_members_pending_sync(passed);
        (self.rebalance_after_removal(now), ExpireOutcome::Removed)
    }

    fn rebalance_after_removal(self, now: SystemTime) -> Wrapper {
        let mut forming = self.into_preparing_rebalance(now);
        forming.complete_join_if_all_joined(now);
        forming.into()
    }

    /// Returns the group in a join phase that starts now, with its protocol and its leader if the
    /// leader is still a member.
    fn into_preparing_rebalance(self, now: SystemTime) -> Inner<Forming> {
        let leader = self
            .members
            .contains_key(&self.state.leader)
            .then_some(self.state.leader)
            .or_else(|| self.members.keys().next().cloned());

        let mut forming = Inner {
            session_timeout_ms: self.session_timeout_ms,
            rebalance_timeout_ms: self.rebalance_timeout_ms,
            members: self.members,
            generation_id: self.generation_id,
            state: Forming {
                protocol: Some(Protocol {
                    protocol_type: self.state.protocol_type,
                    protocol_name: self.state.protocol_name,
                    leader,
                }),
                join_phase: None,
            },
            skip_assignment: self.skip_assignment,
            inception: self.inception,
            pending_members: self.pending_members,
            pending_sync: None,
        };

        // A stable group holds no SyncGroup, so no member's session starts again, as Kafka's
        // `prepareRebalance` answers held syncs only in COMPLETING_REBALANCE.
        forming.start_join_phase(now);
        forming
    }

    fn join_response(&self, member_id: &str, leader: &str, skip_assignment: bool) -> Body {
        debug!(join_outcome = ?ErrorCode::None, member_id, leader, generation_id = self.generation_id);

        JoinGroupResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(ErrorCode::None.into())
            .generation_id(self.generation_id)
            .protocol_type(Some(self.state.protocol_type.clone()))
            .protocol_name(Some(self.state.protocol_name.clone()))
            .leader(leader.to_owned())
            .skip_assignment(Some(skip_assignment))
            .member_id(member_id.to_owned())
            .members(Some(if leader == member_id {
                self.member_list()
            } else {
                [].into()
            }))
            .into()
    }

    fn sync_response(&self, member_id: &str) -> Reply {
        debug!(sync_outcome = ?ErrorCode::None, sync_assignment = self.state.assignments.contains_key(member_id));

        Reply::Ready(
            SyncGroupResponse::default()
                .throttle_time_ms(Some(0))
                .error_code(ErrorCode::None.into())
                .protocol_type(Some(self.state.protocol_type.clone()))
                .protocol_name(Some(self.state.protocol_name.clone()))
                .assignment(
                    self.state
                        .assignments
                        .get(member_id)
                        .cloned()
                        .unwrap_or(Bytes::from_static(b"")),
                )
                .into(),
        )
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Member {
    join_response: JoinGroupResponseMember,
    last_contact: Option<SystemTime>,
    client_id: String,
    client_host: String,
    session_timeout_ms: Option<i32>,
}

impl From<&Member> for GroupMember {
    fn from(member: &Member) -> Self {
        Self {
            join_response: member.join_response.clone(),
            last_contact: member.last_contact,
            client_id: member.client_id.clone(),
            client_host: member.client_host.clone(),
            session_timeout_ms: member.session_timeout_ms,
        }
    }
}

impl From<&GroupMember> for Member {
    fn from(member: &GroupMember) -> Self {
        Self {
            join_response: member.join_response.clone(),
            last_contact: member.last_contact,
            client_id: member.client_id.clone(),
            client_host: member.client_host.clone(),
            session_timeout_ms: member.session_timeout_ms,
        }
    }
}

/// How a `JoinGroup` without a member id joins.
enum NewMember {
    /// A dynamic member gets a member id with `MEMBER_ID_REQUIRED`, and joins with it.
    Pending(String),
    /// A dynamic member of a client too old for `MEMBER_ID_REQUIRED`, or a static member whose
    /// group instance id the group doesn't hold, joins at once.
    Added(String),
    /// A static member whose group instance id the group holds takes that member's place.
    Replacing { old: String, new: String },
}

impl NewMember {
    /// Decides how `request`, a `JoinGroup` without a member id, joins, as Kafka's
    /// [`classicGroupJoinNewDynamicMember`] and `classicGroupJoinNewStaticMember` decide.
    /// `static_member_id` is the member that holds the request's group instance id.
    ///
    /// [`classicGroupJoinNewDynamicMember`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4084
    fn of(request: &JoinRequest<'_>, static_member_id: Option<&str>) -> Self {
        match request.group_instance_id {
            Some(group_instance_id) => {
                let new = new_member_id(Some(group_instance_id));

                match static_member_id {
                    Some(old) => NewMember::Replacing {
                        old: old.to_owned(),
                        new,
                    },
                    None => NewMember::Added(new),
                }
            }

            None if request.api_version >= MEMBER_ID_REQUIRED_VERSION => {
                NewMember::Pending(new_member_id(request.client_id))
            }

            None => NewMember::Added(new_member_id(request.client_id)),
        }
    }
}

fn member_id_required(member_id: String) -> Reply {
    debug!(member_id, join_outcome = ?ErrorCode::MemberIdRequired);

    Reply::Ready(
        JoinGroupResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(ErrorCode::MemberIdRequired.into())
            .generation_id(-1)
            .protocol_type(None)
            .protocol_name(Some("".into()))
            .leader("".into())
            .skip_assignment(Some(false))
            .member_id(member_id)
            .members(Some([].into()))
            .into(),
    )
}

impl Group for Inner<Forming> {
    type JoinState = Inner<Forming>;
    type SyncState = Wrapper;
    type HeartbeatState = Inner<Forming>;
    type LeaveState = Inner<Forming>;
    type OffsetCommitState = Inner<Forming>;
    type ExpireState = Inner<Forming>;

    /// Handles `JoinGroup` as Kafka's [`classicGroupJoinExistingMember`] and the methods it calls
    /// do, in Kafka's Empty, PreparingRebalance and CompletingRebalance states.
    ///
    /// [`classicGroupJoinExistingMember`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L4134
    fn join(
        mut self,
        now: SystemTime,
        request: &JoinRequest<'_>,
        initial_rebalance_delay: Duration,
    ) -> (Self::JoinState, Reply) {
        debug!(?request);

        let protocol =
            match request.joining_protocol(self.state.protocol.as_ref().map(|protocol| {
                GroupProtocol {
                    protocol_type: &protocol.protocol_type,
                    protocol_name: &protocol.protocol_name,
                }
            })) {
                Ok(protocol) => protocol,
                Err(error_code) => return (self, join_error(request.member_id, error_code)),
            };

        if request.member_id.is_empty() {
            return match NewMember::of(
                request,
                request
                    .group_instance_id
                    .and_then(|group_instance_id| self.static_member_id(group_instance_id)),
            ) {
                NewMember::Pending(member_id) => {
                    _ = self
                        .pending_members
                        .insert(member_id.clone(), now + request.session_timeout.duration());
                    (self, member_id_required(member_id))
                }

                NewMember::Added(member_id) => {
                    self.add_member(now, &member_id, request, protocol, initial_rebalance_delay)
                }

                NewMember::Replacing { old, new } => {
                    self.replace_static_member(now, &old, &new, request, &protocol.metadata)
                }
            };
        }

        if self.pending_members.remove(request.member_id).is_some() {
            return self.add_member(
                now,
                request.member_id,
                request,
                protocol,
                initial_rebalance_delay,
            );
        }

        if let Err(error_code) = self.validate_member(request.member_id, request.group_instance_id)
        {
            return (self, join_error(request.member_id, error_code));
        }

        if self.is_completing_rebalance()
            && self.has_joined_with(request.member_id, &protocol.metadata)
        {
            // A member that rejoins with the same metadata while the group waits for the leader's
            // assignment, perhaps because it lost the response, gets the current generation.
            let body = self.join_response(request.member_id);
            return (self, Reply::Ready(body));
        }

        self.update_member(now, request.member_id, request, &protocol.metadata)
    }

    /// Handles `SyncGroup` as Kafka's [`classicGroupSyncToClassicGroup`] does. The leader's
    /// assignment ends the rebalance, and each other member waits for it.
    ///
    /// [`classicGroupSyncToClassicGroup`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L5099
    fn sync(mut self, now: SystemTime, request: &SyncRequest<'_>) -> (Self::SyncState, Reply) {
        debug!(?request);

        if let Err(error_code) = self.validate_member(request.member_id, request.group_instance_id)
        {
            return (self.into(), sync_error(error_code));
        }

        if request.generation_id != self.generation_id {
            return (self.into(), sync_error(ErrorCode::IllegalGeneration));
        }

        if request
            .protocol_type
            .zip(self.state.protocol_type())
            .is_some_and(|(requested, group)| requested != group)
            || request
                .protocol_name
                .zip(self.state.protocol_name())
                .is_some_and(|(requested, group)| requested != group)
        {
            return (
                self.into(),
                sync_error(ErrorCode::InconsistentGroupProtocol),
            );
        }

        if self.state.join_phase.is_some() {
            return (self.into(), sync_error(ErrorCode::RebalanceInProgress));
        }

        self.forget_pending_sync(&[request.member_id]);

        let Some(Protocol {
            protocol_type,
            protocol_name,
            leader: Some(leader),
        }) = self.state.protocol.clone()
        else {
            return (self.into(), sync_error(ErrorCode::RebalanceInProgress));
        };

        if leader != request.member_id {
            return (
                self.into(),
                Reply::Held {
                    member_id: request.member_id.to_owned(),
                },
            );
        }

        // Kafka gives each member that the leader didn't assign to an empty assignment.
        let mut assignments = request
            .assignments
            .unwrap_or_default()
            .iter()
            .filter(|assignment| self.members.contains_key(&assignment.member_id))
            .map(|assignment| (assignment.member_id.clone(), assignment.assignment.clone()))
            .collect::<BTreeMap<_, _>>();

        for member_id in self.members.keys() {
            _ = assignments
                .entry(member_id.clone())
                .or_insert_with(|| Bytes::from_static(b""));
        }

        self.restart_sessions_of_synced_members(now);

        info!(
            generation_id = self.generation_id,
            leader, "the group is stable"
        );

        let formed = Inner {
            session_timeout_ms: self.session_timeout_ms,
            rebalance_timeout_ms: self.rebalance_timeout_ms,
            members: self.members,
            generation_id: self.generation_id,
            state: Formed {
                protocol_type,
                protocol_name,
                leader,
                assignments,
            },
            skip_assignment: self.skip_assignment,
            inception: self.inception,
            pending_members: self.pending_members,
            pending_sync: self.pending_sync,
        };

        let reply = formed.sync_response(request.member_id);
        (formed.into(), reply)
    }

    /// Handles `Heartbeat` as Kafka's [`classicGroupHeartbeatToClassicGroup`] does: a heartbeat
    /// during the join phase tells the member to rejoin.
    ///
    /// [`classicGroupHeartbeatToClassicGroup`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L5366
    fn heartbeat(
        mut self,
        now: SystemTime,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> (Self::HeartbeatState, Body) {
        debug!(group_id, generation_id, member_id, group_instance_id);

        if let Err(error_code) = self.validate_member(member_id, group_instance_id) {
            return (self, response::heartbeat(error_code));
        }

        if generation_id != self.generation_id {
            return (self, response::heartbeat(ErrorCode::IllegalGeneration));
        }

        if let Some(member) = self.members.get_mut(member_id) {
            member.last_contact = Some(now);
        }

        let error_code = if self.state.join_phase.is_some() {
            ErrorCode::RebalanceInProgress
        } else {
            ErrorCode::None
        };

        (self, response::heartbeat(error_code))
    }

    fn leave(
        mut self,
        now: SystemTime,
        group_id: &str,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> (Self::LeaveState, Body) {
        debug!(?group_id, member_id, ?members);

        let was_completing_rebalance = self.is_completing_rebalance();
        let (members, any_left) = self.remove_leaving_members(member_id, members);

        // A valid leave starts a rebalance of a group that waits for the leader's assignment, and
        // can end a join phase, except during the initial delay, as Kafka's
        // `classicGroupLeaveToClassicGroup` does. The leave of a pending member id counts too.
        if any_left {
            if was_completing_rebalance {
                self.rebalance_after_removal(now);
            } else {
                self.forget_removed_members();
                self.complete_join_if_all_joined_after_join(now);
            }
        }

        let body = LeaveGroupResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(ErrorCode::None.into())
            .members(Some(members))
            .into();

        (self, body)
    }

    #[instrument(skip(self, now, detail), fields(generation_id = detail.generation_id_or_member_epoch, member_id = detail.member_id))]
    fn check_offset_commit(
        mut self,
        now: SystemTime,
        detail: &OffsetCommit<'_>,
    ) -> (Self::OffsetCommitState, Option<ErrorCode>) {
        let is_completing_rebalance = self.is_completing_rebalance();
        let error_code = self.offset_commit_fence(now, detail, is_completing_rebalance);
        debug!(offset_commit_outcome = ?error_code);
        (self, error_code)
    }

    fn expire_member(
        self,
        now: SystemTime,
        member_id: &str,
        _passed: &PassedDeadlines,
    ) -> (Self::ExpireState, ExpireOutcome) {
        self.expire_members(now, [member_id])
    }
}

impl Group for Inner<Formed> {
    type JoinState = Wrapper;
    type SyncState = Inner<Formed>;
    type HeartbeatState = Inner<Formed>;
    type LeaveState = Wrapper;
    type OffsetCommitState = Inner<Formed>;
    type ExpireState = Wrapper;

    /// Handles `JoinGroup` in Kafka's Stable state. A follower that rejoins with the same metadata
    /// gets the current generation. The leader, or a member with new metadata, starts a rebalance,
    /// and so does a new member.
    fn join(
        mut self,
        now: SystemTime,
        request: &JoinRequest<'_>,
        initial_rebalance_delay: Duration,
    ) -> (Self::JoinState, Reply) {
        debug!(?request);

        let protocol = match request.joining_protocol(Some(GroupProtocol {
            protocol_type: &self.state.protocol_type,
            protocol_name: &self.state.protocol_name,
        })) {
            Ok(protocol) => protocol,
            Err(error_code) => return (self.into(), join_error(request.member_id, error_code)),
        };

        if request.member_id.is_empty() {
            return match NewMember::of(
                request,
                request
                    .group_instance_id
                    .and_then(|group_instance_id| self.static_member_id(group_instance_id)),
            ) {
                NewMember::Pending(member_id) => {
                    _ = self
                        .pending_members
                        .insert(member_id.clone(), now + request.session_timeout.duration());
                    (self.into(), member_id_required(member_id))
                }

                NewMember::Added(member_id) => {
                    let (forming, reply) = self.into_preparing_rebalance(now).add_member(
                        now,
                        &member_id,
                        request,
                        protocol,
                        initial_rebalance_delay,
                    );
                    (forming.into(), reply)
                }

                NewMember::Replacing { old, new } => {
                    // A restarted static member takes its earlier instance's place, and gets that
                    // instance's assignment, without a rebalance.
                    let current_leader = self.state.leader.clone();

                    if let Some(mut member) = self.members.remove(&old) {
                        member.join_response.member_id = new.clone();
                        _ = self.members.insert(new.clone(), member);
                    }

                    if let Some(assignment) = self.state.assignments.remove(&old) {
                        _ = self.state.assignments.insert(new.clone(), assignment);
                    }

                    if self.state.leader == old {
                        self.state.leader = new.clone();
                    }

                    if let Some(pending_sync) = self.pending_sync.as_mut()
                        && pending_sync.members.remove(&old)
                    {
                        _ = pending_sync.members.insert(new.clone());
                    }

                    self.upsert_member(now, &new, request, &protocol.metadata);

                    info!(old, new, "replaced static member without a rebalance");

                    // From version 9, the response tells a restarted leader to skip the
                    // assignment. An older leader learns the old leader id, so that it syncs as a
                    // follower and does not assign again.
                    let body = if request.api_version >= SKIP_ASSIGNMENT_VERSION {
                        let is_leader = self.state.leader == new;
                        self.join_response(&new, &self.state.leader, is_leader)
                    } else {
                        self.join_response(&new, &current_leader, false)
                    };

                    (self.into(), Reply::Ready(body))
                }
            };
        }

        if self.pending_members.remove(request.member_id).is_some() {
            let (forming, reply) = self.into_preparing_rebalance(now).add_member(
                now,
                request.member_id,
                request,
                protocol,
                initial_rebalance_delay,
            );
            return (forming.into(), reply);
        }

        if let Err(error_code) = self.validate_member(request.member_id, request.group_instance_id)
        {
            return (self.into(), join_error(request.member_id, error_code));
        }

        if self.state.leader != request.member_id
            && self.has_joined_with(request.member_id, &protocol.metadata)
        {
            let body = self.join_response(request.member_id, &self.state.leader, false);
            return (self.into(), Reply::Ready(body));
        }

        info!(
            member_id = request.member_id,
            leader = self.state.leader,
            "rejoin starts a rebalance"
        );

        let (forming, reply) = self.into_preparing_rebalance(now).update_member(
            now,
            request.member_id,
            request,
            &protocol.metadata,
        );

        (forming.into(), reply)
    }

    fn sync(mut self, now: SystemTime, request: &SyncRequest<'_>) -> (Self::SyncState, Reply) {
        debug!(?request);

        if let Err(error_code) = self.validate_member(request.member_id, request.group_instance_id)
        {
            return (self, sync_error(error_code));
        }

        if request.generation_id != self.generation_id {
            return (self, sync_error(ErrorCode::IllegalGeneration));
        }

        if request
            .protocol_type
            .is_some_and(|protocol_type| protocol_type != self.state.protocol_type)
            || request
                .protocol_name
                .is_some_and(|protocol_name| protocol_name != self.state.protocol_name)
        {
            return (self, sync_error(ErrorCode::InconsistentGroupProtocol));
        }

        if self
            .pending_sync
            .as_ref()
            .is_some_and(|pending_sync| pending_sync.members.contains(request.member_id))
        {
            self.forget_pending_sync(&[request.member_id]);

            if let Some(member) = self.members.get_mut(request.member_id) {
                member.last_contact = Some(now);
            }
        }

        let reply = self.sync_response(request.member_id);
        (self, reply)
    }

    fn heartbeat(
        mut self,
        now: SystemTime,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> (Self::HeartbeatState, Body) {
        debug!(group_id, generation_id, member_id, group_instance_id);

        if let Err(error_code) = self.validate_member(member_id, group_instance_id) {
            return (self, response::heartbeat(error_code));
        }

        if generation_id != self.generation_id {
            return (self, response::heartbeat(ErrorCode::IllegalGeneration));
        }

        if let Some(member) = self.members.get_mut(member_id) {
            member.last_contact = Some(now);
        }

        (self, response::heartbeat(ErrorCode::None))
    }

    fn leave(
        mut self,
        now: SystemTime,
        group_id: &str,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> (Self::LeaveState, Body) {
        debug!(?group_id, member_id, ?members);

        let (members, any_left) = self.remove_leaving_members(member_id, members);

        let body = LeaveGroupResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(ErrorCode::None.into())
            .members(Some(members))
            .into();

        if any_left {
            (self.rebalance_after_removal(now), body)
        } else {
            (self.into(), body)
        }
    }

    #[instrument(skip(self, now, detail), fields(generation_id = detail.generation_id_or_member_epoch, member_id = detail.member_id))]
    fn check_offset_commit(
        mut self,
        now: SystemTime,
        detail: &OffsetCommit<'_>,
    ) -> (Self::OffsetCommitState, Option<ErrorCode>) {
        let error_code = self.offset_commit_fence(now, detail, false);
        debug!(offset_commit_outcome = ?error_code);
        (self, error_code)
    }

    fn expire_member(
        self,
        now: SystemTime,
        member_id: &str,
        passed: &PassedDeadlines,
    ) -> (Self::ExpireState, ExpireOutcome) {
        self.expire_members(now, [member_id], passed)
    }
}

#[cfg(test)]
mod tests;
