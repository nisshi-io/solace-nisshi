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

//! A member of a classic consumer group that behaves as the group membership of Kafka 3.9.1's
//! consumer: Kafka's [`AbstractCoordinator`] and [`ConsumerCoordinator`], without offsets.
//!
//! [`ClassicGroupMember`] does no I/O and reads no clock. A driver sends each request that
//! [`ClassicGroupMember::next_request`] returns, reports each outcome to
//! [`ClassicGroupMember::on_response`], and passes the time into each call. The application
//! calls [`ClassicGroupMember::poll`] as Kafka's application calls `poll`, and reads each
//! [`MemberEvent`] in order, as Kafka calls its rebalance listener. It calls
//! [`ClassicGroupMember::revocation_complete`] when it has handled the partitions that an event
//! gave up, as Kafka's listener returns.
//!
//! [`AbstractCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
//! [`ConsumerCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt, mem,
    time::{Duration, Instant},
};

use bytes::Bytes;
use tracing::{debug, info, warn};

use crate::{
    ApiName as _, Body, CoordinatorType, Error, ErrorCode, FindCoordinatorRequest,
    FindCoordinatorResponse, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest,
    JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, MetadataRequest, MetadataResponse,
    NULL_TOPIC_ID, SyncGroupRequest, SyncGroupResponse,
    consumer::{
        Assignor, CONSUMER, ConsumerAssignor as _, ConsumerProtocolSubscription, MemberAssignment,
        MemberMetadata, RebalanceProtocol, TopicPartition,
    },
    join_group_request::JoinGroupRequestProtocol,
    join_group_response::JoinGroupResponseMember,
    leave_group_request::MemberIdentity,
    metadata_request::MetadataRequestTopic,
    metadata_response::MetadataResponseTopic,
    sync_group_request::SyncGroupRequestAssignment,
};

pub(crate) mod config;
mod error;
mod event;
mod generation;
mod heartbeat;
mod partition;

pub use crate::consumer::request::{
    Coordinator, Destination, OutboundRequest, RequestFailure, RequestId,
};
pub use config::MemberConfig;
pub use error::MemberError;
pub use event::MemberEvent;
pub use generation::Generation;
pub use partition::Partition;

use crate::consumer::request::RequestIds;

use crate::consumer::backoff::ExponentialBackoff;
use heartbeat::Heartbeat;

/// The time that Kafka adds to the rebalance timeout for the timeout of a JoinGroup request,
/// because the coordinator holds a JoinGroup request for up to the rebalance timeout.
///
/// This is Kafka's [`JOIN_GROUP_TIMEOUT_LAPSE`].
///
/// [`JOIN_GROUP_TIMEOUT_LAPSE`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L120
const JOIN_GROUP_TIMEOUT_LAPSE: Duration = Duration::from_secs(5);

/// The longest reason, in characters, that a member sends in a JoinGroup or LeaveGroup request.
///
/// This is Kafka's [`maybeTruncateReason`], which counts UTF-16 units instead of characters.
///
/// [`maybeTruncateReason`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/JoinGroupRequest.java#L79-L85
const MAXIMUM_REASON_LENGTH: usize = 255;

/// The simple name of the Java exception that Kafka raises for an error that it does not
/// expect.
const UNEXPECTED_EXCEPTION: &str = "KafkaException";

/// The number of failed lookups of the coordinator after which the member logs each failure at
/// info level.
const DISCOVERY_ATTEMPTS_BEFORE_INFO: u32 = 3;

/// Where a member is in its group, as Kafka's [`MemberState`].
///
/// [`MemberState`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L122-L131
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum MemberState {
    /// The member is not in the group.
    Unjoined,
    /// The member sent a JoinGroup request, and waits for its response.
    PreparingRebalance,
    /// The member joined a generation, and waits for its assignment.
    CompletingRebalance,
    /// The member's SyncGroup request succeeded. The member applies the assignment next, and
    /// may refuse it, for example when it does not match the subscription; a
    /// [`MemberEvent::PartitionsAssigned`] tells when it applied one.
    Stable,
}

/// The partitions of each topic in the metadata that a member last saw, by topic.
type MetadataSnapshot = BTreeMap<String, BTreeSet<i32>>;

/// A member of a classic consumer group, with Kafka 3.9.1's rules for joining, heartbeats,
/// rebalances and leaving.
///
/// The member covers the group membership of Kafka's classic consumer. It does not commit
/// offsets, and so it revokes partitions without Kafka's commit before a rebalance.
#[derive(Debug)]
pub struct ClassicGroupMember {
    config: MemberConfig,
    session_timeout_ms: i32,
    rebalance_timeout_ms: i32,
    protocol: RebalanceProtocol,
    subscription: BTreeSet<String>,
    /// The subscription of the last JoinGroup request, which Kafka compares with the
    /// subscription to rejoin after a change.
    joined_subscription: Option<BTreeSet<String>>,
    /// The topics of every member, which a leader watches for metadata changes.
    group_subscription: BTreeSet<String>,
    state: MemberState,
    generation: Generation,
    rejoin_needed: bool,
    rejoin_reason: String,
    needs_join_prepare: bool,
    join: JoinProgress,
    join_not_before: Option<Instant>,
    is_leader: bool,
    assignment: BTreeSet<Partition>,
    /// The last assignment of each assignor that the group chose, which only that assignor
    /// sends back in its user data, as Kafka calls `onAssignment` only on the chosen assignor.
    last_assignment: BTreeMap<Assignor, LastAssignment>,
    metadata_snapshot: MetadataSnapshot,
    /// The id of the Metadata request whose response last set each topic of
    /// `metadata_snapshot`.
    metadata_set_by: BTreeMap<String, RequestId>,
    /// The metadata of the last assignment that this member computed as leader.
    assignment_snapshot: Option<MetadataSnapshot>,
    metadata_not_before: Option<Instant>,
    coordinator: Option<Coordinator>,
    /// Set while the consumer that drives the member waits for the coordinator to fetch or
    /// commit offsets, which also needs the coordinator without a subscription.
    coordinator_needed: bool,
    discovery_attempts: u32,
    discovery_not_before: Option<Instant>,
    retry_backoff: ExponentialBackoff,
    heartbeat: Heartbeat,
    in_flight: BTreeMap<RequestId, InFlight>,
    request_ids: RequestIds,
    pending_leave: Option<(Coordinator, LeaveGroupRequest)>,
    events: VecDeque<MemberEvent>,
    /// Set by a fatal error, and cleared by the next poll: Kafka throws a fatal error out of
    /// `poll`, and continues only when the application polls again.
    awaiting_poll: bool,
    /// The revocation or loss of partitions that the application has not acknowledged yet.
    pending_revocation: Option<PendingRevocation>,
    /// The partitions of each revocation and loss that the application has not acknowledged.
    unacknowledged: BTreeSet<Partition>,
    /// The error of the last heartbeat that failed, until a heartbeat succeeds.
    last_heartbeat_error: Option<String>,
    closed: bool,
}

/// Events that gave up partitions, which the application has not acknowledged with
/// [`ClassicGroupMember::revocation_complete`], and the step that waits for it.
///
/// Kafka runs its rebalance listener inside `poll`, to its end, before it sends the next
/// JoinGroup request, and before the LeaveGroup request of `close`. Its [`joinPrepareTimer`]
/// bounds only the offset commit before a join, and its [close] timeout only the commit and
/// LeaveGroup requests, not the listener.
///
/// The member waits for the application at most until `deadline`, and then goes on without it
/// and raises [`MemberEvent::RevocationTimedOut`]. It cannot tell a slow application from one
/// that never acknowledges, and the coordinator removes a member that does not join within the
/// rebalance timeout in any case. Another member may then own the partitions while the
/// application still handles them.
///
/// [`joinPrepareTimer`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L713-L763
/// [close]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L976-L989
#[derive(Clone, Copy, Debug)]
struct PendingRevocation {
    deadline: Instant,
    then: AfterRevocation,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AfterRevocation {
    Join,
    Close,
    Unsubscribe,
    /// An unsubscribe that waits for its revocation, after which the member also closes: the
    /// unsubscribe's LeaveGroup request goes out whatever `leave_group_on_close` says, as
    /// Kafka's `unsubscribe` leaves before its `close` begins.
    UnsubscribeThenClose,
}

/// The last assignment that a member received, which an assignor sends back in its user data.
#[derive(Clone, Debug)]
struct LastAssignment {
    partitions: Vec<TopicPartition>,
    generation_id: i32,
}

/// The step of a join that a member takes next: Kafka's `joinFuture`, with the steps that Kafka
/// chains onto it.
#[derive(Clone, Debug, Default)]
enum JoinProgress {
    #[default]
    Idle,
    AwaitingJoin,
    MetadataNeeded(LeaderElection),
    AwaitingMetadata(LeaderElection),
    SyncNeeded(SyncGroupRequest),
    AwaitingSync,
    /// The member has its assignment, and failed to apply it. Kafka keeps the assignment, and
    /// applies it again on the next poll.
    Completed(Bytes),
}

/// What a leader needs from its JoinGroup response to compute the assignment.
#[derive(Clone, Debug)]
struct LeaderElection {
    assignor: Assignor,
    members: Vec<JoinGroupResponseMember>,
    skip_assignment: bool,
}

/// A request that waits for its outcome.
#[derive(Clone, Debug)]
struct InFlight {
    purpose: Purpose,
    /// When the request times out, from [`OutboundRequest::expires_at`].
    expires_at: Instant,
}

/// What a request is for, with the generation that a coordinator request carried, which the
/// member compares with its generation when the response arrives.
#[derive(Clone, Debug)]
enum Purpose {
    FindCoordinator,
    JoinGroup {
        sent_generation: Generation,
    },
    SyncGroup {
        sent_generation: Generation,
    },
    Heartbeat {
        sent_generation: Generation,
    },
    /// The Metadata request of the leader of `generation_id`, whose response serves only that
    /// generation's assignment.
    Metadata {
        generation_id: i32,
    },
    LeaveGroup {
        member_id: String,
    },
}

impl Purpose {
    fn goes_to_coordinator(&self) -> bool {
        matches!(
            self,
            Self::JoinGroup { .. }
                | Self::SyncGroup { .. }
                | Self::Heartbeat { .. }
                | Self::LeaveGroup { .. }
        )
    }

    /// Returns the name of the request's API, as Kafka's `ApiKeys` names it in a log.
    fn api(&self) -> &'static str {
        match self {
            Self::FindCoordinator => "FindCoordinator",
            Self::JoinGroup { .. } => "JoinGroup",
            Self::SyncGroup { .. } => "SyncGroup",
            Self::Heartbeat { .. } => "Heartbeat",
            Self::Metadata { .. } => "Metadata",
            Self::LeaveGroup { .. } => "LeaveGroup",
        }
    }

    fn expected_response(&self) -> &'static str {
        match self {
            Self::FindCoordinator => FindCoordinatorResponse::NAME,
            Self::JoinGroup { .. } => JoinGroupResponse::NAME,
            Self::SyncGroup { .. } => SyncGroupResponse::NAME,
            Self::Heartbeat { .. } => HeartbeatResponse::NAME,
            Self::Metadata { .. } => MetadataResponse::NAME,
            Self::LeaveGroup { .. } => LeaveGroupResponse::NAME,
        }
    }
}

/// Why a join failed, and when the member tries again.
///
/// `exception` is the simple name of the Java exception that Kafka's join fails with, because
/// the reason of the next JoinGroup request names it.
#[derive(Clone, Debug)]
struct JoinFailure {
    exception: &'static str,
    retry: JoinRetry,
}

#[derive(Clone, Debug)]
enum JoinRetry {
    Immediately,
    AfterBackoff,
    Never(Error),
}

impl JoinFailure {
    fn of(error: ErrorCode, retry: JoinRetry) -> Self {
        Self {
            exception: exception_name(error),
            retry,
        }
    }

    fn fatal(api: &'static str, error: ErrorCode) -> Self {
        Self::of(
            error,
            JoinRetry::Never(MemberError::Response { api, error }.into()),
        )
    }

    /// Returns the failure of an error that Kafka's handler does not expect, which it raises
    /// as a `KafkaException`.
    fn unexpected(api: &'static str, error: ErrorCode) -> Self {
        Self {
            exception: UNEXPECTED_EXCEPTION,
            retry: JoinRetry::Never(MemberError::Response { api, error }.into()),
        }
    }
}

impl ClassicGroupMember {
    /// Returns a member with `config`, which has not subscribed to a topic.
    ///
    /// Returns [`Error::Member`] for a configuration that Kafka's consumer refuses.
    pub fn new(config: MemberConfig) -> Result<Self, Error> {
        let config::Validated {
            protocol,
            session_timeout_ms,
            rebalance_timeout_ms,
        } = config.validate()?;

        let retry_backoff = ExponentialBackoff::new(config.retry_backoff, config.retry_backoff_max);
        let heartbeat = Heartbeat::new(
            config.heartbeat_interval,
            config.session_timeout,
            config.max_poll_interval,
            retry_backoff.clone(),
        );

        Ok(Self {
            config,
            session_timeout_ms,
            rebalance_timeout_ms,
            protocol,
            subscription: BTreeSet::new(),
            joined_subscription: None,
            group_subscription: BTreeSet::new(),
            state: MemberState::Unjoined,
            generation: Generation::NONE,
            rejoin_needed: true,
            rejoin_reason: String::new(),
            needs_join_prepare: true,
            join: JoinProgress::Idle,
            join_not_before: None,
            is_leader: false,
            assignment: BTreeSet::new(),
            last_assignment: BTreeMap::new(),
            metadata_snapshot: MetadataSnapshot::new(),
            metadata_set_by: BTreeMap::new(),
            assignment_snapshot: None,
            metadata_not_before: None,
            coordinator: None,
            coordinator_needed: false,
            discovery_attempts: 0,
            discovery_not_before: None,
            retry_backoff,
            heartbeat,
            in_flight: BTreeMap::new(),
            request_ids: RequestIds::default(),
            pending_leave: None,
            events: VecDeque::new(),
            awaiting_poll: false,
            pending_revocation: None,
            unacknowledged: BTreeSet::new(),
            last_heartbeat_error: None,
            closed: false,
        })
    }

    /// Subscribes to `topics`, in place of the previous subscription. An empty subscription
    /// unsubscribes, as Kafka's [`subscribe`] does.
    ///
    /// The member rejoins with the new subscription at its next step. Returns
    /// [`MemberError::BlankTopic`], and keeps the subscription, when a topic is empty or only
    /// whitespace, as Kafka refuses it.
    ///
    /// A member that has closed, or that closes once the application completes the revocation
    /// of its close, returns [`MemberError::Closed`] and changes nothing, also for an empty
    /// subscription, as Kafka refuses every call after `close`.
    ///
    /// Kafka's `unsubscribe` returns only after its rebalance listener, so the next `subscribe`
    /// comes after the member left. A member whose unsubscribe still waits for
    /// [`ClassicGroupMember::revocation_complete`] returns [`MemberError::Leaving`], and changes
    /// nothing: the caller, which owns the subscription, subscribes again once the member has
    /// left.
    ///
    /// [`subscribe`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L454-L467
    pub fn subscribe(
        &mut self,
        topics: impl IntoIterator<Item = String>,
        now: Instant,
    ) -> Result<(), Error> {
        // Kafka refuses every call after `close`, before it reads the topics, so a closed
        // member neither unsubscribes nor leaves through an empty list.
        if self.is_closing() {
            return Err(MemberError::Closed.into());
        }

        let topics = topics.into_iter().collect::<BTreeSet<_>>();
        if topics.iter().any(|topic| topic.trim().is_empty()) {
            return Err(MemberError::BlankTopic.into());
        }

        if topics.is_empty() {
            self.unsubscribe(now);
            return Ok(());
        }

        if self.is_leaving() {
            return Err(MemberError::Leaving.into());
        }

        self.subscription = topics;
        Ok(())
    }

    /// Gives up the assignment and leaves the group, as Kafka's [`unsubscribe`] does.
    ///
    /// When the member gives up partitions, it waits for
    /// [`ClassicGroupMember::revocation_complete`] before it leaves, as
    /// [`ClassicGroupMember::close`] does, and keeps its subscription until then. A member that
    /// already leaves, or that has closed or closes, changes nothing.
    ///
    /// [`unsubscribe`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L543-L556
    pub fn unsubscribe(&mut self, now: Instant) {
        // A closed member, or one that closes once its revocation ends, changes nothing.
        if self.is_leaving() || self.is_closing() {
            return;
        }

        self.abandon_join();

        // A revocation that a rejoin started is still the application's to finish, so the
        // member waits for it too before it leaves.
        if self.prepare_leave() || self.pending_revocation.is_some() {
            self.leave_after_revocation(AfterRevocation::Unsubscribe, now);
        } else {
            self.finish_unsubscribe();
        }
    }

    /// Records that the application polled at `now`, which restarts the poll timer.
    ///
    /// The member joins, and stays in, the group only while the application polls within the
    /// maximum poll interval. It also continues after a [`MemberEvent::Fatal`] only once the
    /// application polls again.
    pub fn poll(&mut self, now: Instant) {
        self.heartbeat.poll(now);
        self.awaiting_poll = false;
    }

    /// Asks the member to rejoin the group, with `reason` as the reason that it sends.
    ///
    /// This is Kafka's [`enforceRebalance`].
    ///
    /// [`enforceRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1078-L1088
    pub fn enforce_rebalance(&mut self, reason: Option<String>) {
        self.request_rejoin(
            reason
                .filter(|reason| !reason.is_empty())
                .unwrap_or_else(|| "rebalance enforced by user".into()),
        );
    }

    /// Closes the member: it gives up its assignment, and leaves the group unless it is a static
    /// member, as Kafka's [`close`] does.
    ///
    /// When the member gives up partitions, it waits for
    /// [`ClassicGroupMember::revocation_complete`] before it leaves, for at most the close
    /// timeout: the shorter of `close_timeout` and `request_timeout`. It keeps heartbeating
    /// while it waits. After it leaves, [`ClassicGroupMember::next_request`] returns only the
    /// LeaveGroup request.
    ///
    /// The member also waits for a revocation that a rejoin started, and ignores the responses
    /// of the rejoin. With `leave_group_on_close` off, as for Kafka's
    /// `internal.leave.group.on.close=false`, the member neither gives up its assignment nor
    /// leaves, and closes at once; an unsubscribe that still waits for its revocation leaves
    /// first, and the member closes after it.
    ///
    /// [`close`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1123-L1145
    pub fn close(&mut self, now: Instant) {
        if self.closed {
            return;
        }

        self.abandon_join();

        if !self.config.leave_group_on_close {
            match self.pending_revocation.as_mut() {
                // A close, also a second one, keeps an unsubscribe that waits for its
                // revocation, so that the member still leaves once the application calls
                // `revocation_complete`.
                Some(pending)
                    if matches!(
                        pending.then,
                        AfterRevocation::Unsubscribe | AfterRevocation::UnsubscribeThenClose
                    ) =>
                {
                    pending.then = AfterRevocation::UnsubscribeThenClose;
                }
                _ => {
                    self.pending_revocation = None;
                    self.unacknowledged.clear();
                    self.finish_close();
                }
            }
            return;
        }

        if self.prepare_leave() || self.pending_revocation.is_some() {
            self.leave_after_revocation(AfterRevocation::Close, now);
        } else {
            self.finish_close();
        }
    }

    /// Records that the application handled each [`MemberEvent::PartitionsRevoked`] and
    /// [`MemberEvent::PartitionsLost`] so far, as Kafka's rebalance listener returns.
    ///
    /// The member sends its next JoinGroup request, or the LeaveGroup request of
    /// [`ClassicGroupMember::close`] or [`ClassicGroupMember::unsubscribe`], only after this
    /// call or after the wait times out.
    pub fn revocation_complete(&mut self) {
        self.unacknowledged.clear();
        match self.pending_revocation.take().map(|pending| pending.then) {
            Some(AfterRevocation::Close) => self.finish_close(),
            Some(AfterRevocation::Unsubscribe) => self.finish_unsubscribe(),
            Some(AfterRevocation::UnsubscribeThenClose) => {
                self.finish_unsubscribe();
                self.finish_close();
            }
            Some(AfterRevocation::Join) | None => {}
        }
    }

    /// Updates the metadata that the member compares with the metadata of its last assignment,
    /// from the response to the Metadata request `id`.
    ///
    /// A leader notices a change of a topic's partitions only through this method, so the
    /// driver passes the response to each Metadata request that it sends itself, and asks for
    /// at least [`ClassicGroupMember::metadata_topics`]. It takes the id of such a request from
    /// [`ClassicGroupMember::new_request_id`]. The member reads the responses to its own
    /// requests through [`ClassicGroupMember::on_response`]. A leader rejoins when the
    /// partitions of a topic change, as Kafka's [leader] does.
    ///
    /// A topic that `metadata` does not name keeps its partitions, and a topic with an error has
    /// none. A topic that the response to a later request has set keeps that response's
    /// partitions. Kafka sends one Metadata request at a time ([`hasFetchInProgress`]), so its
    /// responses never arrive out of order, while the driver's and the member's requests can.
    ///
    /// [leader]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L873-L896
    /// [`hasFetchInProgress`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L1127-L1134
    pub fn update_metadata(&mut self, id: RequestId, metadata: &MetadataResponse) {
        log_unknown_error_codes(
            &self.config.group_id,
            "Metadata",
            metadata
                .topics
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|topic| topic.error_code),
        );
        let topics = self.metadata_topics();
        self.metadata_snapshot
            .retain(|topic, _| topics.contains(topic));
        self.metadata_set_by
            .retain(|topic, _| topics.contains(topic));

        for topic in metadata.topics.as_deref().unwrap_or_default() {
            let Some(name) = topic.name.as_ref().filter(|name| topics.contains(*name)) else {
                continue;
            };

            if self
                .metadata_set_by
                .get(name)
                .is_some_and(|set_by| *set_by > id)
            {
                continue;
            }
            _ = self.metadata_set_by.insert(name.clone(), id);
            set_partitions(&mut self.metadata_snapshot, name, topic);
        }
    }

    /// Returns a new id from the sequence of the member's own requests, for a Metadata request
    /// that the driver sends itself, so that [`ClassicGroupMember::update_metadata`] can order
    /// the responses to the driver's requests and the member's.
    pub fn new_request_id(&mut self) -> RequestId {
        self.request_ids.allocate()
    }

    /// Returns the topics whose metadata the member needs: its own, and, for a leader, those of
    /// every member.
    pub fn metadata_topics(&self) -> BTreeSet<String> {
        self.subscription
            .union(&self.group_subscription)
            .cloned()
            .collect()
    }

    /// Returns the next request to send at `now`, or `None` when the member has nothing to send
    /// before [`ClassicGroupMember::next_deadline`] or the next response.
    ///
    /// The driver calls this until it returns `None`, after every other call. A request that
    /// has no outcome after its timeout fails as [`RequestFailure::TimedOut`].
    pub fn next_request(&mut self, now: Instant) -> Option<OutboundRequest> {
        if self
            .pending_revocation
            .is_some_and(|pending| now >= pending.deadline)
        {
            let partitions = mem::take(&mut self.unacknowledged);
            warn!(
                group_id = self.config.group_id,
                ?partitions,
                "the application did not complete the revocation in time, so the member goes on"
            );
            // The member reports the timeout even for an empty eager revocation, because the
            // application was asked to acknowledge that event too.
            self.events
                .push_back(MemberEvent::RevocationTimedOut(partitions));
            self.revocation_complete();
        }

        if let Some(leave) = self.send_pending_leave(now) {
            return Some(leave);
        }

        if self.closed {
            // A closed member waits only for its LeaveGroup request, which still times out.
            self.expire_requests(now);
            return None;
        }

        self.expire_requests(now);
        self.clear_elapsed_backoffs(now);

        if self.subscription.is_empty() {
            return self.discovery_step(now);
        }

        let request = self
            .heartbeat_step(now)
            .or_else(|| self.send_pending_leave(now))
            .or_else(|| self.discovery_step(now));

        if self.is_leaving() {
            return request;
        }

        request
            .or_else(|| self.continue_join(now))
            .or_else(|| self.join_step(now))
    }

    /// Reports the outcome of the request `id`. The member ignores an outcome for a request that
    /// it does not wait for, such as one that timed out.
    pub fn on_response(
        &mut self,
        id: RequestId,
        response: Result<Body, RequestFailure>,
        now: Instant,
    ) {
        let Some(in_flight) = self.in_flight.remove(&id) else {
            debug!(%id, "ignoring the outcome of a request that the member does not wait for");
            return;
        };

        // A closed member reads only the outcome of its LeaveGroup request, which it logs.
        if self.closed && !matches!(in_flight.purpose, Purpose::LeaveGroup { .. }) {
            return;
        }

        match (in_flight.purpose, response) {
            (Purpose::FindCoordinator, Ok(Body::FindCoordinatorResponse(response))) => {
                self.on_find_coordinator(&response, now)
            }
            (Purpose::JoinGroup { sent_generation }, Ok(Body::JoinGroupResponse(response))) => {
                if let Err(failure) = self.on_join_group(&sent_generation, response, now) {
                    self.fail_join(failure, now);
                }
            }
            (Purpose::SyncGroup { sent_generation }, Ok(Body::SyncGroupResponse(response))) => {
                self.on_sync_group(&sent_generation, response, now)
            }
            (Purpose::Heartbeat { sent_generation }, Ok(Body::HeartbeatResponse(response))) => {
                self.on_heartbeat(&sent_generation, &response, now)
            }
            (Purpose::Metadata { generation_id }, Ok(Body::MetadataResponse(response))) => {
                self.on_metadata(id, generation_id, &response, now)
            }
            (Purpose::LeaveGroup { member_id }, Ok(Body::LeaveGroupResponse(response))) => {
                on_leave_group(&self.config.group_id, &member_id, &response)
            }
            (purpose, Ok(_)) if self.closed => debug!(
                group_id = self.config.group_id,
                api = purpose.api(),
                "ignoring a response of another API after the member closed"
            ),
            (purpose, Ok(body)) => {
                self.fatal(
                    MemberError::UnexpectedResponse {
                        expected: purpose.expected_response(),
                        received: body.api_name(),
                    }
                    .into(),
                );
                self.on_failure(purpose, RequestFailure::Disconnected, now);
            }
            (purpose, Err(failure)) => self.on_failure(purpose, failure, now),
        }
    }

    /// Returns the earliest time at which [`ClassicGroupMember::next_request`] may return a
    /// request without a new response, or `None` when only a response or a call from the
    /// application can change that.
    pub fn next_deadline(&self) -> Option<Instant> {
        if self.closed {
            return self
                .in_flight
                .values()
                .map(|in_flight| in_flight.expires_at)
                .min();
        }

        let heartbeat = (matches!(
            self.state,
            MemberState::CompletingRebalance | MemberState::Stable
        ) && self.coordinator.is_some())
        .then(|| self.heartbeat.next_expiry())
        .flatten();

        self.in_flight
            .values()
            .map(|in_flight| in_flight.expires_at)
            .chain(heartbeat)
            .chain(self.discovery_not_before)
            .chain(self.join_not_before)
            .chain(self.metadata_not_before)
            .chain(self.pending_revocation.map(|pending| pending.deadline))
            .min()
    }

    /// Returns the next event, in the order in which the member raised them. The application
    /// reads every event after each call.
    pub fn next_event(&mut self) -> Option<MemberEvent> {
        self.events.pop_front()
    }

    pub fn state(&self) -> MemberState {
        self.state
    }

    /// Returns the generation that the member is in, also during a rebalance.
    pub fn generation(&self) -> &Generation {
        &self.generation
    }

    /// Returns the generation that the member is in once its SyncGroup request succeeded, as
    /// Kafka's [`generationIfStable`] does. The assignment that the member applied comes with
    /// [`MemberEvent::PartitionsAssigned`].
    ///
    /// [`generationIfStable`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1041-L1045
    pub fn generation_if_stable(&self) -> Option<&Generation> {
        (self.state == MemberState::Stable).then_some(&self.generation)
    }

    /// Returns the last assignment that the member applied, without the partitions that it has
    /// given up since.
    ///
    /// After the member is fenced, or leaves because the application did not poll in time, it
    /// is no longer in its generation, but keeps these partitions until its next join gives
    /// them up with [`MemberEvent::PartitionsLost`], as Kafka's `assignment()` does. Another
    /// member may own them already, so the application stops processing them when it learns
    /// of either: from a [`MemberEvent::Fatal`] or from `generation_if_stable` returning `None`.
    pub fn assignment(&self) -> &BTreeSet<Partition> {
        &self.assignment
    }

    pub fn subscription(&self) -> &BTreeSet<String> {
        &self.subscription
    }

    pub fn rebalance_protocol(&self) -> RebalanceProtocol {
        self.protocol
    }

    /// Returns the coordinator of the group, while the member knows it.
    pub fn coordinator(&self) -> Option<&Coordinator> {
        self.coordinator.as_ref()
    }
}

impl ClassicGroupMember {
    /// Returns whether the member has closed, and has handed its LeaveGroup request, if any, to
    /// the driver.
    pub(crate) fn is_closed(&self) -> bool {
        self.closed && self.pending_leave.is_none()
    }

    /// Sets whether the consumer driving the member waits for the coordinator. While it does,
    /// the member looks up the coordinator also without a subscription, as Kafka's
    /// `ensureCoordinatorReady` does for an offset request under manual assignment.
    pub(crate) fn set_coordinator_needed(&mut self, needed: bool) {
        self.coordinator_needed = needed;
    }

    /// Applies `error` from a response of `api`, an offset request that the consumer sent to
    /// the coordinator, to the membership, as Kafka's [`OffsetCommitResponseHandler`] and
    /// [`OffsetFetchResponseHandler`] do.
    ///
    /// The consumer calls this only when Kafka changes the membership for the error: for
    /// `UNKNOWN_MEMBER_ID` and `ILLEGAL_GENERATION`, only when the generation of the request is
    /// still the member's or the member is not rejoining.
    ///
    /// [`OffsetCommitResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1335-L1413
    /// [`OffsetFetchResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1449-L1527
    pub(crate) fn on_coordinator_error(&mut self, api: &str, error: ErrorCode, now: Instant) {
        match error {
            ErrorCode::CoordinatorNotAvailable
            | ErrorCode::NotCoordinator
            | ErrorCode::RequestTimedOut => {
                self.mark_coordinator_unknown(&format!("error response {}", error_name(error)), now)
            }

            ErrorCode::RebalanceInProgress => {
                self.request_rejoin("offset commit failed since group is already rebalancing")
            }

            ErrorCode::UnknownMemberId | ErrorCode::IllegalGeneration => {
                self.reset_state_on_response_error(api, error, error == ErrorCode::UnknownMemberId)
            }

            _ => {}
        }
    }

    /// Forgets the coordinator after a request that the consumer sent to it ended without a
    /// response, as Kafka does after a [disconnection].
    ///
    /// [disconnection]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1296-L1303
    pub(crate) fn coordinator_disconnected(&mut self, cause: &str, now: Instant) {
        self.mark_coordinator_unknown(cause, now);
    }
}

impl ClassicGroupMember {
    fn send(
        &mut self,
        destination: Destination,
        body: Body,
        timeout: Duration,
        purpose: Purpose,
        now: Instant,
    ) -> OutboundRequest {
        // The driver times the request out when the member does, never sooner.
        let request = OutboundRequest::new(self.new_request_id(), destination, body, timeout);
        _ = self.in_flight.insert(
            request.id,
            InFlight {
                purpose,
                expires_at: request.expires_at(now),
            },
        );
        request
    }

    fn send_pending_leave(&mut self, now: Instant) -> Option<OutboundRequest> {
        let (coordinator, request) = self.pending_leave.take()?;
        let member_id = request.member_id.clone().unwrap_or_default();
        Some(self.send(
            Destination::Coordinator(coordinator),
            request.into(),
            self.config.request_timeout,
            Purpose::LeaveGroup { member_id },
            now,
        ))
    }

    /// Fails each request that has had no outcome by the time it expires
    /// ([`OutboundRequest::expires_at`]), as Kafka's client does when it closes the
    /// connection of a request that timed out.
    fn expire_requests(&mut self, now: Instant) {
        let expired = self
            .in_flight
            .iter()
            .filter(|(_, in_flight)| now >= in_flight.expires_at)
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();

        for id in expired {
            if let Some(in_flight) = self.in_flight.remove(&id) {
                self.on_failure(in_flight.purpose, RequestFailure::TimedOut, now);
            }
        }
    }

    /// Clears each backoff that has elapsed, so that `next_deadline` does not return a time
    /// that has passed.
    fn clear_elapsed_backoffs(&mut self, now: Instant) {
        for not_before in [
            &mut self.discovery_not_before,
            &mut self.join_not_before,
            &mut self.metadata_not_before,
        ] {
            if not_before.is_some_and(|not_before| now >= not_before) {
                *not_before = None;
            }
        }
    }

    /// Returns whether the member works on its membership, as Kafka's consumer does inside
    /// `poll`.
    fn application_is_polling(&self, now: Instant) -> bool {
        !self.awaiting_poll && self.heartbeat.polled_recently(now)
    }

    /// Takes one step of Kafka's heartbeat thread: the [loop] that sends heartbeats, ends the
    /// session, and leaves the group when the application stops polling.
    ///
    /// [loop]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1480-L1561
    fn heartbeat_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        if !matches!(
            self.state,
            MemberState::CompletingRebalance | MemberState::Stable
        ) {
            return None;
        }

        let coordinator = self.coordinator.clone()?;

        if self.heartbeat.session_expired(now) {
            let cause = format!(
                "session timed out without receiving a heartbeat response, after the heartbeat \
                 error {}",
                self.last_heartbeat_error.as_deref().unwrap_or("none")
            );
            self.mark_coordinator_unknown(&cause, now);
            return None;
        }

        if self.heartbeat.poll_expired(now) {
            warn!(
                group_id = self.config.group_id,
                "the application did not poll within the maximum poll interval"
            );
            self.maybe_leave_group("consumer poll timeout has expired.");
            return None;
        }

        if !self.heartbeat.is_due(now) {
            return None;
        }

        self.heartbeat.sent(now);

        let request = HeartbeatRequest::default()
            .group_id(self.config.group_id.clone())
            .generation_id(self.generation.generation_id)
            .member_id(self.generation.member_id.clone())
            .group_instance_id(self.config.group_instance_id.clone());

        Some(self.send(
            Destination::Coordinator(coordinator),
            request.into(),
            self.config.request_timeout,
            Purpose::Heartbeat {
                sent_generation: self.generation.clone(),
            },
            now,
        ))
    }

    /// Sends a FindCoordinator request when the member needs a coordinator and has none, and
    /// has no lookup in flight.
    ///
    /// The heartbeat thread and the polling application both look up the coordinator in Kafka,
    /// with backoffs of their own. This member has one lookup, with the exponential backoff
    /// of Kafka's [`ensureCoordinatorReady`].
    ///
    /// [`ensureCoordinatorReady`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L278-L321
    fn discovery_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        let wanted = self.coordinator_needed
            || (!self.subscription.is_empty()
                && (self.application_is_polling(now)
                    || matches!(
                        self.state,
                        MemberState::CompletingRebalance | MemberState::Stable
                    )));

        let in_flight = self
            .in_flight
            .values()
            .any(|in_flight| matches!(in_flight.purpose, Purpose::FindCoordinator));

        if !wanted || self.coordinator.is_some() || in_flight || self.discovery_not_before.is_some()
        {
            return None;
        }

        let request = FindCoordinatorRequest::default()
            .key(Some(self.config.group_id.clone()))
            .key_type(Some(CoordinatorType::Group.into()))
            .coordinator_keys(Some(vec![self.config.group_id.clone()]));

        Some(self.send(
            Destination::AnyBroker,
            request.into(),
            self.config.request_timeout,
            Purpose::FindCoordinator,
            now,
        ))
    }

    fn on_find_coordinator(&mut self, response: &FindCoordinatorResponse, now: Instant) {
        let coordinators = response.coordinators.clone().unwrap_or_else(|| {
            vec![
                crate::find_coordinator_response::Coordinator::default()
                    .error_code(response.error_code.unwrap_or_default())
                    .node_id(response.node_id.unwrap_or_default())
                    .host(response.host.clone().unwrap_or_default())
                    .port(response.port.unwrap_or_default()),
            ]
        });

        let [found] = coordinators.as_slice() else {
            self.fail_coordinator_lookup(MemberError::CoordinatorCount(coordinators.len()), now);
            return;
        };

        log_unknown_error_codes(&self.config.group_id, "FindCoordinator", [found.error_code]);
        match error_code(found.error_code) {
            ErrorCode::None => {
                let coordinator = Coordinator {
                    node_id: found.node_id,
                    host: found.host.clone(),
                    port: found.port,
                };
                info!(
                    group_id = self.config.group_id,
                    ?coordinator,
                    "discovered the coordinator"
                );
                self.coordinator = Some(coordinator);
                self.discovery_attempts = 0;
                self.heartbeat.reset_session(now);
            }

            error if is_retriable(error) => self.back_off_discovery(&error, now),

            error => self.fail_coordinator_lookup(
                MemberError::Response {
                    api: "FindCoordinator",
                    error,
                },
                now,
            ),
        }
    }

    /// Reports that the coordinator lookup failed with `error`, which is not retriable: raises
    /// [`MemberEvent::CoordinatorLookupFailed`], then [`MemberEvent::Fatal`] as
    /// [`ClassicGroupMember::fatal`] allows, and backs off from the next lookup. Kafka throws
    /// the error to each call that waits for the lookup ([`ensureCoordinatorReady`]).
    ///
    /// The queue holds at most one [`MemberEvent::CoordinatorLookupFailed`]: a driver that has
    /// not read the previous one learns only of the latest failure, so that lookups that fail
    /// without a read add no events.
    ///
    /// [`ensureCoordinatorReady`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L289-L317
    fn fail_coordinator_lookup(&mut self, error: MemberError, now: Instant) {
        self.back_off_discovery(&error, now);
        let error = Error::from(error);

        if let Some(MemberEvent::CoordinatorLookupFailed(unread)) = self
            .events
            .iter_mut()
            .find(|event| matches!(event, MemberEvent::CoordinatorLookupFailed(_)))
        {
            *unread = error.clone();
        } else {
            self.events
                .push_back(MemberEvent::CoordinatorLookupFailed(error.clone()));
        }

        self.fatal(error);
    }

    /// Delays the next lookup of the coordinator after it failed with `error`.
    fn back_off_discovery(&mut self, error: &dyn fmt::Display, now: Instant) {
        let delay = self.retry_backoff.delay(self.discovery_attempts);
        self.discovery_not_before = Some(later(now, delay));
        self.discovery_attempts = self.discovery_attempts.saturating_add(1);

        // A lookup fails now and then while a coordinator moves, so the member raises the log
        // level only once the lookups fail repeatedly.
        if self.discovery_attempts >= DISCOVERY_ATTEMPTS_BEFORE_INFO {
            info!(
                group_id = self.config.group_id,
                %error,
                attempts = self.discovery_attempts,
                ?delay,
                "coordinator discovery failed"
            );
        } else {
            debug!(
                group_id = self.config.group_id,
                %error,
                attempts = self.discovery_attempts,
                ?delay,
                "coordinator discovery failed"
            );
        }
    }

    /// Takes one step of Kafka's join loop, [`joinGroupIfNeeded`], as the polling application
    /// does in Kafka.
    ///
    /// [`joinGroupIfNeeded`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L457-L554
    fn join_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        if !self.application_is_polling(now) || !self.rejoin_needed_or_pending() {
            return None;
        }

        let coordinator = self.coordinator.clone()?;

        if self.needs_join_prepare {
            self.needs_join_prepare = false;
            if self.prepare_join() {
                self.await_revocation(now);
            }
        }

        match mem::take(&mut self.join) {
            JoinProgress::Idle
                if self.join_not_before.is_none() && self.pending_revocation.is_none() =>
            {
                self.send_join_group(coordinator, now)
            }

            JoinProgress::Completed(assignment) => {
                self.complete_join(assignment, now);
                self.join_step(now)
            }

            progress => {
                self.join = progress;
                None
            }
        }
    }

    /// Returns whether the member needs to join, or is joining, as Kafka's
    /// [`rejoinNeededOrPending`] does.
    ///
    /// [`rejoinNeededOrPending`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L873-L896
    fn rejoin_needed_or_pending(&mut self) -> bool {
        if self.subscription.is_empty() {
            return false;
        }

        if self
            .assignment_snapshot
            .as_ref()
            .is_some_and(|snapshot| *snapshot != self.metadata_snapshot)
        {
            self.request_rejoin_if_necessary("cached metadata has changed");
            return true;
        }

        if self
            .joined_subscription
            .as_ref()
            .is_some_and(|joined| *joined != self.subscription)
        {
            self.request_rejoin_if_necessary("subscription has changed");
            return true;
        }

        self.rejoin_needed || !matches!(self.join, JoinProgress::Idle)
    }

    /// Gives up partitions before the member joins, as Kafka's [`onJoinPrepare`] does without
    /// its offset commit.
    ///
    /// Returns whether the member raised an event that gave up partitions.
    ///
    /// [`onJoinPrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L765-L823
    fn prepare_join(&mut self) -> bool {
        let mut gave_up = false;

        if self.generation.partitions_are_lost() {
            if !self.assignment.is_empty() {
                let lost = mem::take(&mut self.assignment);
                self.push_lost(lost);
                gave_up = true;
            }
        } else {
            match self.protocol {
                RebalanceProtocol::Eager => {
                    let revoked = mem::take(&mut self.assignment);
                    self.push_revoked(revoked);
                    gave_up = true;
                }

                RebalanceProtocol::Cooperative => {
                    let (revoked, kept) = mem::take(&mut self.assignment)
                        .into_iter()
                        .partition::<BTreeSet<_>, _>(|partition| {
                            !self.subscription.contains(&partition.topic)
                        });
                    self.assignment = kept;

                    if !revoked.is_empty() {
                        self.push_revoked(revoked);
                        gave_up = true;
                    }
                }
            }
        }

        self.is_leader = false;
        self.group_subscription.clear();
        gave_up
    }

    /// Waits for the application to complete the revocation before the next JoinGroup
    /// request, for at most the rebalance timeout, as [`PendingRevocation`] describes.
    fn await_revocation(&mut self, now: Instant) {
        if self.pending_revocation.is_none() {
            self.pending_revocation = Some(PendingRevocation {
                deadline: later(now, self.config.max_poll_interval),
                then: AfterRevocation::Join,
            });
        }
    }

    /// Returns whether `close` has been called: the member has closed, or closes once the
    /// application completes the revocation of its close.
    fn is_closing(&self) -> bool {
        self.closed
            || self.pending_revocation.is_some_and(|pending| {
                matches!(
                    pending.then,
                    AfterRevocation::Close | AfterRevocation::UnsubscribeThenClose
                )
            })
    }

    /// Returns whether the member waits for the application to complete a revocation before it
    /// leaves, after [`ClassicGroupMember::close`] or [`ClassicGroupMember::unsubscribe`].
    /// Until then, [`ClassicGroupMember::subscribe`] returns [`MemberError::Leaving`].
    pub fn is_leaving(&self) -> bool {
        self.pending_revocation
            .is_some_and(|pending| pending.then != AfterRevocation::Join)
    }

    /// Returns when the member stops waiting for the revocation and leaves, while
    /// [`ClassicGroupMember::is_leaving`] holds.
    pub fn leave_deadline(&self) -> Option<Instant> {
        self.pending_revocation
            .filter(|pending| pending.then != AfterRevocation::Join)
            .map(|pending| pending.deadline)
    }

    /// Returns how long the member waits for the revocation before it leaves: Kafka's close
    /// timeout, the shorter of the consumer's close timeout and the request timeout.
    fn close_timeout(&self) -> Duration {
        self.config.close_timeout.min(self.config.request_timeout)
    }

    /// Waits for the application to complete each revocation so far, then does `then`: for at
    /// most the close timeout, or less when a rejoin's wait ends sooner.
    fn leave_after_revocation(&mut self, then: AfterRevocation, now: Instant) {
        let deadline = later(now, self.close_timeout());
        self.pending_revocation = Some(PendingRevocation {
            deadline: self
                .pending_revocation
                .map_or(deadline, |pending| pending.deadline.min(deadline)),
            then,
        });
    }

    /// Stops the join in progress when the member starts to leave, so that it does not give the
    /// member partitions that it has given up. A JoinGroup or SyncGroup request in flight stays,
    /// so that the member sends no other until its response: the response then fails the join,
    /// as one does after the generation was reset. The member keeps its generation for its
    /// heartbeats and its LeaveGroup request.
    fn abandon_join(&mut self) {
        self.cancel_join_steps();
        if matches!(self.join, JoinProgress::Completed(_)) {
            self.join = JoinProgress::Idle;
        }
    }

    /// Ends the steps of a join that wait for no response of the coordinator: a leader's
    /// metadata and its SyncGroup request, and a follower's SyncGroup request.
    fn cancel_join_steps(&mut self) {
        if matches!(
            self.join,
            JoinProgress::MetadataNeeded(_)
                | JoinProgress::AwaitingMetadata(_)
                | JoinProgress::SyncNeeded(_)
        ) {
            self.join = JoinProgress::Idle;
            self.metadata_not_before = None;
        }
    }

    fn finish_unsubscribe(&mut self) {
        self.maybe_leave_group("the consumer unsubscribed from all topics");
        self.subscription.clear();
        self.group_subscription.clear();
    }

    fn finish_close(&mut self) {
        if self.config.leave_group_on_close {
            self.maybe_leave_group("the consumer is being closed");
        }
        self.closed = true;
        // A closed member reads only the outcome of its LeaveGroup request.
        self.in_flight
            .retain(|_, in_flight| matches!(in_flight.purpose, Purpose::LeaveGroup { .. }));
    }

    fn push_revoked(&mut self, revoked: BTreeSet<Partition>) {
        info!(
            group_id = self.config.group_id,
            generation = ?self.generation,
            ?revoked,
            "revoking partitions"
        );
        self.unacknowledged.extend(revoked.iter().cloned());
        self.events
            .push_back(MemberEvent::PartitionsRevoked(revoked));
    }

    fn push_lost(&mut self, lost: BTreeSet<Partition>) {
        info!(
            group_id = self.config.group_id,
            generation = ?self.generation,
            ?lost,
            "the member lost its partitions, because it is no longer in the generation"
        );
        self.unacknowledged.extend(lost.iter().cloned());
        self.events.push_back(MemberEvent::PartitionsLost(lost));
    }

    fn send_join_group(
        &mut self,
        coordinator: Coordinator,
        now: Instant,
    ) -> Option<OutboundRequest> {
        let protocols = match self.join_protocols() {
            Ok(protocols) => protocols,
            Err(error) => {
                self.fatal(error);
                return None;
            }
        };

        self.state = MemberState::PreparingRebalance;
        self.joined_subscription = Some(self.subscription.clone());
        self.join = JoinProgress::AwaitingJoin;

        info!(
            group_id = self.config.group_id,
            reason = self.rejoin_reason,
            "joining the group"
        );

        let request = JoinGroupRequest::default()
            .group_id(self.config.group_id.clone())
            .session_timeout_ms(self.session_timeout_ms)
            .rebalance_timeout_ms(Some(self.rebalance_timeout_ms))
            .member_id(self.generation.member_id.clone())
            .group_instance_id(self.config.group_instance_id.clone())
            .protocol_type(CONSUMER.into())
            .protocols(Some(protocols))
            .reason(Some(truncate_reason(&self.rejoin_reason)));

        let timeout = self.config.request_timeout.max(
            self.config
                .max_poll_interval
                .saturating_add(JOIN_GROUP_TIMEOUT_LAPSE),
        );

        Some(self.send(
            Destination::Coordinator(coordinator),
            request.into(),
            timeout,
            Purpose::JoinGroup {
                sent_generation: self.generation.clone(),
            },
            now,
        ))
    }

    /// Returns a JoinGroup protocol for each assignor, in the order of the configuration, with
    /// the member's subscription as Kafka's [`metadata`] builds it.
    ///
    /// [`metadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L259-L279
    fn join_protocols(&self) -> Result<Vec<JoinGroupRequestProtocol>, Error> {
        let owned = Partition::group(&self.assignment);

        self.config
            .assignors
            .iter()
            .map(|assignor| {
                let last_assignment = self.last_assignment.get(assignor);
                let user_data = assignor.subscription_user_data(
                    last_assignment.map(|last| last.partitions.as_slice()),
                    last_assignment
                        .map_or(Generation::NONE.generation_id, |last| last.generation_id),
                )?;

                Bytes::try_from(
                    &MemberMetadata::default()
                        .version(ConsumerProtocolSubscription::V3)
                        .subscription(
                            ConsumerProtocolSubscription::default()
                                .topics(self.subscription.iter().cloned())
                                .user_data(user_data)
                                .owned_partitions(owned.iter().cloned())
                                .generation_id(Some(self.generation.generation_id)),
                        ),
                )
                .map(|metadata| {
                    JoinGroupRequestProtocol::default()
                        .name(assignor.as_ref().into())
                        .metadata(metadata)
                })
            })
            .collect()
    }

    /// Handles a JoinGroup response as Kafka's [`JoinGroupResponseHandler`] does.
    ///
    /// [`JoinGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L638-L744
    fn on_join_group(
        &mut self,
        sent_generation: &Generation,
        response: JoinGroupResponse,
        now: Instant,
    ) -> Result<(), JoinFailure> {
        log_unknown_error_codes(&self.config.group_id, "JoinGroup", [response.error_code]);
        match error_code(response.error_code) {
            ErrorCode::None => {
                if protocol_type_is_inconsistent(response.protocol_type.as_deref()) {
                    return Err(JoinFailure::fatal(
                        "JoinGroup",
                        ErrorCode::InconsistentGroupProtocol,
                    ));
                }

                // A member that leaves takes no new generation, as one that left already.
                if self.state != MemberState::PreparingRebalance || self.is_leaving() {
                    return Err(JoinFailure {
                        exception: "UnjoinedGroupException",
                        retry: JoinRetry::AfterBackoff,
                    });
                }

                self.state = MemberState::CompletingRebalance;
                self.heartbeat.reset_timeouts(now);
                self.generation = Generation {
                    generation_id: response.generation_id,
                    member_id: response.member_id.clone(),
                    protocol_name: response.protocol_name.clone(),
                };

                info!(
                    group_id = self.config.group_id,
                    generation = ?self.generation,
                    "joined the group"
                );

                if response.leader == response.member_id {
                    self.elect_leader(response)
                } else {
                    self.join = JoinProgress::SyncNeeded(self.sync_group_request(Vec::new()));
                    Ok(())
                }
            }

            error @ ErrorCode::CoordinatorLoadInProgress => {
                Err(JoinFailure::of(error, JoinRetry::AfterBackoff))
            }

            error @ ErrorCode::UnknownMemberId => {
                if self.generation == *sent_generation {
                    self.reset_state_on_response_error("JOIN_GROUP", error, true);
                }
                Err(JoinFailure::of(error, JoinRetry::Immediately))
            }

            error @ (ErrorCode::CoordinatorNotAvailable | ErrorCode::NotCoordinator) => {
                self.mark_coordinator_unknown(
                    &format!("error response {}", error_name(error)),
                    now,
                );
                Err(JoinFailure::of(error, JoinRetry::AfterBackoff))
            }

            error @ ErrorCode::MemberIdRequired => {
                self.generation = Generation {
                    generation_id: Generation::NONE.generation_id,
                    member_id: response.member_id.clone(),
                    protocol_name: None,
                };
                self.request_rejoin(format!(
                    "need to re-join with the given member-id: {}",
                    response.member_id
                ));
                Err(JoinFailure::of(error, JoinRetry::Immediately))
            }

            error @ ErrorCode::RebalanceInProgress => {
                Err(JoinFailure::of(error, JoinRetry::Immediately))
            }

            error @ (ErrorCode::FencedInstanceId
            | ErrorCode::InconsistentGroupProtocol
            | ErrorCode::InvalidSessionTimeout
            | ErrorCode::InvalidGroupId
            | ErrorCode::GroupAuthorizationFailed
            | ErrorCode::GroupMaxSizeReached
            | ErrorCode::UnsupportedVersion) => Err(JoinFailure::fatal("JoinGroup", error)),

            error => Err(JoinFailure::unexpected("JoinGroup", error)),
        }
    }

    /// Starts the leader's assignment, as Kafka's [`onLeaderElected`] does before it assigns.
    ///
    /// [`onLeaderElected`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L611-L640
    fn elect_leader(&mut self, response: JoinGroupResponse) -> Result<(), JoinFailure> {
        let assignor = self
            .configured_assignor(response.protocol_name.as_deref())
            .map_err(|error| JoinFailure {
                exception: "IllegalStateException",
                retry: JoinRetry::Never(error),
            })?;

        let members = response.members.unwrap_or_default();

        let mut topics = BTreeSet::new();
        for member in &members {
            let metadata =
                MemberMetadata::try_from(member.metadata.clone()).map_err(|error| JoinFailure {
                    exception: "SchemaException",
                    retry: JoinRetry::Never(error),
                })?;
            topics.extend(metadata.subscription.topics);
        }

        self.group_subscription = topics;
        self.is_leader = true;
        self.join = JoinProgress::MetadataNeeded(LeaderElection {
            assignor,
            members,
            skip_assignment: response.skip_assignment.unwrap_or_default(),
        });
        Ok(())
    }

    fn configured_assignor(&self, protocol_name: Option<&str>) -> Result<Assignor, Error> {
        self.config
            .assignors
            .iter()
            .find(|assignor| Some(assignor.as_ref()) == protocol_name)
            .copied()
            .ok_or_else(|| MemberError::UnknownProtocol(protocol_name.map(Into::into)).into())
    }

    fn sync_group_request(&self, assignments: Vec<SyncGroupRequestAssignment>) -> SyncGroupRequest {
        SyncGroupRequest::default()
            .group_id(self.config.group_id.clone())
            .generation_id(self.generation.generation_id)
            .member_id(self.generation.member_id.clone())
            .group_instance_id(self.config.group_instance_id.clone())
            .protocol_type(Some(CONSUMER.into()))
            .protocol_name(self.generation.protocol_name.clone())
            .assignments(Some(assignments))
    }

    /// Sends the Metadata or SyncGroup request that a JoinGroup response leads to, without
    /// waiting for the application to poll, as Kafka's response handler does.
    fn continue_join(&mut self, now: Instant) -> Option<OutboundRequest> {
        match mem::take(&mut self.join) {
            JoinProgress::MetadataNeeded(election) if self.metadata_not_before.is_none() => {
                let request = MetadataRequest::default()
                    .topics(Some(
                        self.metadata_topics()
                            .into_iter()
                            .map(|topic| {
                                MetadataRequestTopic::default()
                                    .topic_id(Some(NULL_TOPIC_ID))
                                    .name(Some(topic))
                            })
                            .collect(),
                    ))
                    .allow_auto_topic_creation(Some(self.config.allow_auto_create_topics))
                    .include_cluster_authorized_operations(Some(false))
                    .include_topic_authorized_operations(Some(false));

                self.join = JoinProgress::AwaitingMetadata(election);

                // The election waits only for its own Metadata request. The response to an
                // earlier one, of an election that the member left, would otherwise complete
                // this election with older metadata.
                self.in_flight
                    .retain(|_, in_flight| !matches!(in_flight.purpose, Purpose::Metadata { .. }));

                Some(self.send(
                    Destination::AnyBroker,
                    request.into(),
                    self.config.request_timeout,
                    Purpose::Metadata {
                        generation_id: self.generation.generation_id,
                    },
                    now,
                ))
            }

            JoinProgress::SyncNeeded(request) => {
                let Some(coordinator) = self.coordinator.clone() else {
                    self.fail_join(
                        JoinFailure::of(
                            ErrorCode::CoordinatorNotAvailable,
                            JoinRetry::AfterBackoff,
                        ),
                        now,
                    );
                    return None;
                };

                self.join = JoinProgress::AwaitingSync;

                let sent_generation = Generation {
                    generation_id: request.generation_id,
                    member_id: request.member_id.clone(),
                    protocol_name: request.protocol_name.clone(),
                };

                Some(self.send(
                    Destination::Coordinator(coordinator),
                    request.into(),
                    self.config.request_timeout,
                    Purpose::SyncGroup { sent_generation },
                    now,
                ))
            }

            progress => {
                self.join = progress;
                None
            }
        }
    }

    /// Computes the leader's assignment from `metadata`, as Kafka's [`onLeaderElected`] does
    /// once it has fresh metadata.
    ///
    /// A topic of the group that the leader may not read, or that is not valid, fails the join
    /// with Kafka's `TopicAuthorizationException` or `InvalidTopicException`, instead of an
    /// assignment without the topic: Kafka's leader refreshes its metadata before it assigns
    /// ([`updateGroupSubscription`]), and the refresh throws the [first of the two] that the
    /// metadata holds.
    ///
    /// [`onLeaderElected`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L635-L673
    /// [`updateGroupSubscription`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L550-L561
    /// [first of the two]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/Metadata.java#L642-L649
    fn on_metadata(
        &mut self,
        id: RequestId,
        generation_id: i32,
        metadata: &MetadataResponse,
        now: Instant,
    ) {
        self.update_metadata(id, metadata);

        // A response to the request of an election that the member left, and whose generation
        // it joined again, serves no assignment: the new election waits for its own request.
        if generation_id != self.generation.generation_id {
            return;
        }

        let JoinProgress::AwaitingMetadata(election) = mem::take(&mut self.join) else {
            return;
        };

        let wanted = self.metadata_topics();
        let mut unauthorized = BTreeSet::new();
        let mut invalid = BTreeSet::new();
        for topic in metadata.topics.as_deref().unwrap_or_default() {
            let Some(name) = topic.name.as_ref().filter(|name| wanted.contains(*name)) else {
                continue;
            };
            match error_code(topic.error_code) {
                ErrorCode::TopicAuthorizationFailed => _ = unauthorized.insert(name.clone()),
                ErrorCode::InvalidTopicException => _ = invalid.insert(name.clone()),
                _ => {}
            }
        }

        let failure = if !unauthorized.is_empty() {
            Some(JoinFailure {
                exception: "TopicAuthorizationException",
                retry: JoinRetry::Never(MemberError::TopicAuthorization(unauthorized).into()),
            })
        } else if !invalid.is_empty() {
            Some(JoinFailure {
                exception: "InvalidTopicException",
                retry: JoinRetry::Never(MemberError::InvalidTopics(invalid).into()),
            })
        } else {
            None
        };
        if let Some(failure) = failure {
            self.fail_join(failure, now);
            return;
        }

        let assignments = if election.skip_assignment {
            info!(
                group_id = self.config.group_id,
                "skipped the assignment as a returning static leader"
            );
            Vec::new()
        } else {
            match election.assignor.assign(&election.members, metadata) {
                Ok(assignments) => assignments,
                Err(error) => {
                    self.fail_join(
                        JoinFailure {
                            exception: "KafkaException",
                            retry: JoinRetry::Never(error),
                        },
                        now,
                    );
                    return;
                }
            }
        };

        // The leader compares its metadata with the metadata that the assignment used, which is
        // older than the member's for each topic that a later Metadata response has set. It
        // then rejoins, as Kafka's leader does when its metadata changes after it assigns.
        let mut assigned_from = self.metadata_snapshot.clone();
        for topic in metadata.topics.as_deref().unwrap_or_default() {
            if let Some(name) = topic.name.as_ref().filter(|name| wanted.contains(*name)) {
                set_partitions(&mut assigned_from, name, topic);
            }
        }
        self.assignment_snapshot = Some(assigned_from);
        self.join = JoinProgress::SyncNeeded(self.sync_group_request(assignments));
    }

    /// Handles a SyncGroup response as Kafka's [`SyncGroupResponseHandler`] does.
    ///
    /// [`SyncGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L818-L896
    fn on_sync_group(
        &mut self,
        sent_generation: &Generation,
        response: SyncGroupResponse,
        now: Instant,
    ) {
        log_unknown_error_codes(&self.config.group_id, "SyncGroup", [response.error_code]);
        let failure = match error_code(response.error_code) {
            ErrorCode::None => {
                if protocol_type_is_inconsistent(response.protocol_type.as_deref()) {
                    JoinFailure::fatal("SyncGroup", ErrorCode::InconsistentGroupProtocol)
                } else if self.state != MemberState::CompletingRebalance || self.is_leaving() {
                    // Kafka also checks for a reset generation here. Each reset of the
                    // generation also resets the state, so this check covers it. A member that
                    // leaves takes no assignment, as one that left already.
                    if self.is_leaving() {
                        info!(
                            group_id = self.config.group_id,
                            "the member started to leave before the SyncGroup response"
                        );
                    } else {
                        info!(
                            group_id = self.config.group_id,
                            "the generation was reset before the SyncGroup response"
                        );
                    }
                    JoinFailure::of(ErrorCode::IllegalGeneration, JoinRetry::Immediately)
                } else if response
                    .protocol_name
                    .as_ref()
                    .is_some_and(|name| Some(name) != self.generation.protocol_name.as_ref())
                {
                    JoinFailure::fatal("SyncGroup", ErrorCode::InconsistentGroupProtocol)
                } else {
                    self.state = MemberState::Stable;
                    self.rejoin_reason.clear();
                    self.rejoin_needed = false;
                    self.complete_join(response.assignment, now);
                    return;
                }
            }

            error @ ErrorCode::RebalanceInProgress => {
                JoinFailure::of(error, JoinRetry::Immediately)
            }

            error @ (ErrorCode::UnknownMemberId | ErrorCode::IllegalGeneration) => {
                if self.generation == *sent_generation {
                    self.reset_state_on_response_error(
                        "SYNC_GROUP",
                        error,
                        error == ErrorCode::UnknownMemberId,
                    );
                }
                JoinFailure::of(error, JoinRetry::Immediately)
            }

            error @ (ErrorCode::CoordinatorNotAvailable | ErrorCode::NotCoordinator) => {
                self.mark_coordinator_unknown(
                    &format!("error response {}", error_name(error)),
                    now,
                );
                JoinFailure::of(error, JoinRetry::AfterBackoff)
            }

            error @ (ErrorCode::GroupAuthorizationFailed | ErrorCode::FencedInstanceId) => {
                JoinFailure::fatal("SyncGroup", error)
            }

            error => JoinFailure::unexpected("SyncGroup", error),
        };

        self.fail_join(failure, now);
    }

    /// Applies the assignment of the generation, as Kafka's join loop and [`onJoinComplete`] do.
    ///
    /// [`onJoinComplete`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L335-L434
    fn complete_join(&mut self, assignment: Bytes, now: Instant) {
        // Kafka also checks for a reset generation here. Each reset of the generation also
        // resets the state, so this check covers it.
        if self.state != MemberState::Stable {
            self.join = JoinProgress::Idle;
            self.reset_state_and_rejoin(
                format!(
                    "rebalance failed since the generation/state was modified by heartbeat thread \
                     to {:?}/{:?} before the rebalance callback triggered",
                    self.generation, self.state
                ),
                true,
            );
            return;
        }

        match self.apply_assignment(&assignment, now) {
            Ok(()) => {
                self.join = JoinProgress::Idle;
                self.needs_join_prepare = true;
            }

            Err(error) => {
                self.join = JoinProgress::Completed(assignment);
                self.fatal(error);
            }
        }
    }

    fn apply_assignment(&mut self, encoded: &Bytes, now: Instant) -> Result<(), Error> {
        if !self.is_leader {
            self.assignment_snapshot = None;
        }

        let assignor = self.configured_assignor(self.generation.protocol_name.as_deref())?;

        if encoded.len() < 2 {
            return Err(MemberError::AssignmentTooShort(encoded.len()).into());
        }

        let decoded = MemberAssignment::try_from(encoded.clone())?;

        // The topics are checked before the partitions are expanded, each with its own copy of
        // the topic, so that an assignment that the member refuses costs no more than its
        // encoding.
        if decoded
            .assignment
            .assigned_partitions
            .iter()
            .any(|topic| !topic.partitions.is_empty() && !self.subscription.contains(&topic.topic))
        {
            self.request_rejoin("received assignment does not match the current subscription");
            return Ok(());
        }

        let assigned = Partition::ungroup(&decoded.assignment.assigned_partitions);

        let added = assigned
            .difference(&self.assignment)
            .cloned()
            .collect::<BTreeSet<_>>();

        if self.protocol == RebalanceProtocol::Cooperative {
            let revoked = self
                .assignment
                .difference(&assigned)
                .cloned()
                .collect::<BTreeSet<_>>();

            if !revoked.is_empty() {
                self.push_revoked(revoked);
                self.await_revocation(now);
                self.request_rejoin("need to revoke partitions and re-join");
            }
        }

        _ = self.last_assignment.insert(
            assignor,
            LastAssignment {
                partitions: decoded.assignment.assigned_partitions,
                generation_id: self.generation.generation_id,
            },
        );

        info!(
            group_id = self.config.group_id,
            generation = ?self.generation,
            ?assigned,
            "received the assignment"
        );

        self.assignment = assigned.clone();
        self.events.push_back(MemberEvent::PartitionsAssigned {
            added,
            assignment: assigned,
        });

        Ok(())
    }

    /// Ends the join after `failure`, as Kafka's join loop does.
    fn fail_join(&mut self, failure: JoinFailure, now: Instant) {
        debug!(group_id = self.config.group_id, ?failure, "the join failed");

        self.join = JoinProgress::Idle;

        // Kafka's JoinGroup handler sets the reason for MemberIdRequiredException itself, and
        // the join loop keeps it.
        if failure.exception != exception_name(ErrorCode::MemberIdRequired) {
            self.request_rejoin(format!("rebalance failed due to {}", failure.exception));
        }

        match failure.retry {
            JoinRetry::Immediately => {}
            JoinRetry::AfterBackoff => {
                debug!(
                    group_id = self.config.group_id,
                    delay = ?self.config.retry_backoff,
                    "the member rejoins after the backoff"
                );
                self.join_not_before = Some(later(now, self.config.retry_backoff));
            }
            JoinRetry::Never(error) => self.fatal(error),
        }
    }

    /// Handles a Heartbeat response as Kafka's [`HeartbeatResponseHandler`] and the heartbeat
    /// thread's listener do.
    ///
    /// [`HeartbeatResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1238-L1283
    fn on_heartbeat(
        &mut self,
        sent_generation: &Generation,
        response: &HeartbeatResponse,
        now: Instant,
    ) {
        log_unknown_error_codes(&self.config.group_id, "Heartbeat", [response.error_code]);
        match error_code(response.error_code) {
            ErrorCode::None => self.heartbeat_received(now),

            error @ (ErrorCode::CoordinatorNotAvailable | ErrorCode::NotCoordinator) => {
                self.mark_coordinator_unknown(
                    &format!("error response {}", error_name(error)),
                    now,
                );
                self.heartbeat_failed(&error_name(error), now);
            }

            ErrorCode::RebalanceInProgress => {
                if self.state == MemberState::Stable {
                    self.request_rejoin("group is already rebalancing");
                }
                self.heartbeat_received(now);
            }

            error @ (ErrorCode::IllegalGeneration
            | ErrorCode::UnknownMemberId
            | ErrorCode::FencedInstanceId) => {
                if self.generation != *sent_generation {
                    debug!(
                        ?error,
                        "ignoring a heartbeat error of an earlier generation"
                    );
                    self.heartbeat_received(now);
                    return;
                }

                self.reset_state_on_response_error(
                    "HEARTBEAT",
                    error,
                    error != ErrorCode::IllegalGeneration,
                );

                if error == ErrorCode::FencedInstanceId {
                    self.last_heartbeat_error = Some(error_name(error));
                    self.fatal(
                        MemberError::Response {
                            api: "Heartbeat",
                            error,
                        }
                        .into(),
                    );
                } else {
                    self.heartbeat_failed(&error_name(error), now);
                }
            }

            error => self.heartbeat_failed(&error_name(error), now),
        }
    }

    fn heartbeat_received(&mut self, now: Instant) {
        self.last_heartbeat_error = None;
        self.heartbeat.received(now);
    }

    fn heartbeat_failed(&mut self, error: &str, now: Instant) {
        debug!(
            group_id = self.config.group_id,
            error, "the heartbeat failed"
        );
        self.last_heartbeat_error = Some(error.into());
        self.heartbeat.failed(now);
    }

    /// Handles a request that ended without a response.
    ///
    /// Kafka's client fails each request to the coordinator after a [disconnection], and the
    /// member then looks up the coordinator again.
    ///
    /// [disconnection]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1296-L1303
    fn on_failure(&mut self, purpose: Purpose, failure: RequestFailure, now: Instant) {
        let cause = format!(
            "the {} request {}",
            purpose.api(),
            match failure {
                RequestFailure::Disconnected => "disconnected",
                RequestFailure::TimedOut => "timed out",
            }
        );
        debug!(group_id = self.config.group_id, cause, "the request failed");

        if purpose.goes_to_coordinator() {
            self.mark_coordinator_unknown(&cause, now);
        }

        match purpose {
            Purpose::FindCoordinator => self.back_off_discovery(&cause, now),

            Purpose::JoinGroup { .. } | Purpose::SyncGroup { .. } => self.fail_join(
                JoinFailure {
                    exception: "DisconnectException",
                    retry: JoinRetry::AfterBackoff,
                },
                now,
            ),

            Purpose::Heartbeat { .. } => self.heartbeat_failed(&cause, now),

            Purpose::Metadata { generation_id } => {
                if generation_id == self.generation.generation_id
                    && let JoinProgress::AwaitingMetadata(election) = mem::take(&mut self.join)
                {
                    self.join = JoinProgress::MetadataNeeded(election);
                    self.metadata_not_before = Some(later(now, self.config.retry_backoff));
                }
            }

            Purpose::LeaveGroup { member_id } => info!(
                group_id = self.config.group_id,
                member_id,
                cause,
                "the LeaveGroup request failed; the coordinator removes the member after its \
                 session timeout"
            ),
        }
    }

    /// Forgets the coordinator, and fails each request to it as disconnected, as Kafka's
    /// [`markCoordinatorUnknown`] does. The member keeps its generation and its assignment.
    ///
    /// [`markCoordinatorUnknown`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L998-L1023
    fn mark_coordinator_unknown(&mut self, cause: &str, now: Instant) {
        let Some(coordinator) = self.coordinator.take() else {
            return;
        };

        info!(
            group_id = self.config.group_id,
            ?coordinator,
            cause,
            "the coordinator is unavailable"
        );

        let disconnected = self
            .in_flight
            .iter()
            .filter(|(_, in_flight)| in_flight.purpose.goes_to_coordinator())
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();

        for id in disconnected {
            if let Some(in_flight) = self.in_flight.remove(&id) {
                self.on_failure(in_flight.purpose, RequestFailure::Disconnected, now);
            }
        }
    }

    /// Gives up the assignment before the member leaves, as Kafka's [`onLeavePrepare`] does.
    ///
    /// Returns whether the member raised an event that gave up partitions.
    ///
    /// [`onLeavePrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L841-L868
    fn prepare_leave(&mut self) -> bool {
        if self.subscription.is_empty() || self.assignment.is_empty() {
            return false;
        }

        let dropped = mem::take(&mut self.assignment);

        if self.generation.partitions_are_lost()
            || matches!(
                self.state,
                MemberState::PreparingRebalance | MemberState::CompletingRebalance
            )
        {
            self.push_lost(dropped);
        } else {
            self.push_revoked(dropped);
        }
        true
    }

    /// Leaves the group, as Kafka's [`maybeLeaveGroup`] does: only a dynamic member that is in
    /// the group sends a LeaveGroup request, and every member resets its generation.
    ///
    /// [`maybeLeaveGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1164-L1188
    fn maybe_leave_group(&mut self, reason: &str) {
        if let Some(coordinator) = self.coordinator.clone()
            && self.config.group_instance_id.is_none()
            && self.state != MemberState::Unjoined
            && !self.generation.member_id.is_empty()
        {
            info!(
                group_id = self.config.group_id,
                member_id = self.generation.member_id,
                reason,
                "leaving the group"
            );

            let request = LeaveGroupRequest::default()
                .group_id(self.config.group_id.clone())
                .member_id(Some(self.generation.member_id.clone()))
                .members(Some(vec![
                    MemberIdentity::default()
                        .member_id(self.generation.member_id.clone())
                        .reason(Some(truncate_reason(reason))),
                ]));

            self.pending_leave = Some((coordinator, request));
        }

        self.reset_state_and_rejoin("consumer pro-actively leaving the group".into(), true);
    }

    /// Resets the state and the generation after a response with `error`, as Kafka's
    /// [`resetStateOnResponseError`] does.
    ///
    /// [`resetStateOnResponseError`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1074-L1077
    fn reset_state_on_response_error(
        &mut self,
        api: &str,
        error: ErrorCode,
        reset_member_id: bool,
    ) {
        self.reset_state_and_rejoin(
            format!("encountered {} from {api} response", error_name(error)),
            reset_member_id,
        );
    }

    /// Leaves the generation and rejoins, as Kafka's [`resetStateAndRejoin`] does.
    ///
    /// [`resetStateAndRejoin`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1055-L1072
    fn reset_state_and_rejoin(&mut self, reason: String, reset_member_id: bool) {
        info!(
            group_id = self.config.group_id,
            reason, reset_member_id, "resetting the generation"
        );

        // A leader's metadata and SyncGroup steps belong to the generation that it leaves, so
        // they end here, and the member rejoins instead of sending a SyncGroup request without
        // a generation.
        self.cancel_join_steps();

        self.state = MemberState::Unjoined;
        self.generation = if reset_member_id {
            Generation::NONE
        } else {
            Generation {
                member_id: mem::take(&mut self.generation.member_id),
                ..Generation::NONE
            }
        };
        self.request_rejoin(reason);
        self.needs_join_prepare = true;
    }

    fn request_rejoin(&mut self, reason: impl Into<String>) {
        self.rejoin_reason = reason.into();
        self.rejoin_needed = true;
    }

    /// Requests a rejoin, unless the member needs one already: the first reason stays.
    fn request_rejoin_if_necessary(&mut self, reason: &str) {
        if !self.rejoin_needed {
            self.request_rejoin(reason);
        }
    }

    /// Raises `error` to the application, once until it polls again, as Kafka throws one
    /// error out of each `poll`. The member logs and drops each later error until then, so that
    /// a member that retries without polls raises at most one [`MemberEvent::Fatal`].
    fn fatal(&mut self, error: Error) {
        if self.awaiting_poll {
            warn!(group_id = self.config.group_id, %error, "fatal error, raised already");
            return;
        }

        warn!(group_id = self.config.group_id, %error, "fatal error");
        self.events.push_back(MemberEvent::Fatal(error));
        self.awaiting_poll = true;
    }
}

/// Logs the outcome of the LeaveGroup request of `member_id`, a failure at error level, as
/// Kafka's [`LeaveGroupResponseHandler`] does. A member leaves on a best effort, and resets its
/// generation before the response, so the response changes nothing. After a coordinator error,
/// the coordinator keeps the member until its session times out; after `UNKNOWN_MEMBER_ID` or
/// `FENCED_INSTANCE_ID`, it no longer had the member.
///
/// [`LeaveGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1207-L1214
fn on_leave_group(group_id: &str, member_id: &str, response: &LeaveGroupResponse) {
    log_unknown_error_codes(
        group_id,
        "LeaveGroup",
        std::iter::once(response.error_code).chain(
            response
                .members
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|member| member.error_code),
        ),
    );
    let error = error_code(response.error_code);
    let member_error = response
        .members
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|member| error_code(member.error_code))
        .find(|error| *error != ErrorCode::None);

    if error == ErrorCode::None && member_error.is_none() {
        info!(group_id, member_id, "left the group");
    } else {
        tracing::error!(
            group_id,
            member_id,
            error = error_name(error),
            member_error = member_error.map(error_name),
            "the coordinator refused the LeaveGroup request"
        );
    }
}

/// Sets the partitions of `name` in `snapshot` from `topic` of a Metadata response: none, for a
/// topic with an error.
fn set_partitions(snapshot: &mut MetadataSnapshot, name: &str, topic: &MetadataResponseTopic) {
    if error_code(topic.error_code) == ErrorCode::None {
        _ = snapshot.insert(
            name.to_owned(),
            topic
                .partitions
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|partition| partition.partition_index)
                .collect(),
        );
    } else {
        _ = snapshot.remove(name);
    }
}

/// Returns the time `by` after `now`.
///
/// `MemberConfig` limits each duration to `i32::MAX` milliseconds, about 25 days, so the sum
/// overflows only for an `Instant` that the platform cannot reach. The fallback to `now` keeps
/// the member from panicking in that case.
fn later(now: Instant, by: Duration) -> Instant {
    now.checked_add(by).unwrap_or(now)
}

/// Returns the error of `code`, and [`ErrorCode::UnknownServerError`] for a code that Kafka
/// does not define, as Kafka's [`Errors.forCode`] does.
///
/// Kafka also logs each code that it does not know. The member logs it with
/// [`log_unknown_error_codes`], once for each response, because a response may hold the same
/// code for many topics.
///
/// [`Errors.forCode`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/protocol/Errors.java#L498-L506
fn error_code(code: i16) -> ErrorCode {
    ErrorCode::try_from(code).unwrap_or(ErrorCode::UnknownServerError)
}

/// Logs each of `codes` that Kafka does not define, once, for a response of `api`.
fn log_unknown_error_codes(group_id: &str, api: &str, codes: impl IntoIterator<Item = i16>) {
    let unknown = codes
        .into_iter()
        .filter(|code| ErrorCode::try_from(*code).is_err())
        .collect::<BTreeSet<_>>();
    if !unknown.is_empty() {
        warn!(
            group_id,
            api,
            ?unknown,
            "the response carries error codes that Kafka does not define, which the member reads \
             as UNKNOWN_SERVER_ERROR"
        );
    }
}

/// Returns whether Kafka's exception for `error` is a `RetriableException`, for each error that
/// a FindCoordinator response may carry.
fn is_retriable(error: ErrorCode) -> bool {
    matches!(
        error,
        ErrorCode::CoordinatorLoadInProgress
            | ErrorCode::CoordinatorNotAvailable
            | ErrorCode::NotCoordinator
            | ErrorCode::RequestTimedOut
            | ErrorCode::NetworkException
    )
}

/// Returns the simple name of the Java exception that Kafka raises for `error` in a join.
fn exception_name(error: ErrorCode) -> &'static str {
    match error {
        ErrorCode::CoordinatorLoadInProgress => "CoordinatorLoadInProgressException",
        ErrorCode::CoordinatorNotAvailable => "CoordinatorNotAvailableException",
        ErrorCode::FencedInstanceId => "FencedInstanceIdException",
        ErrorCode::GroupAuthorizationFailed => "GroupAuthorizationException",
        ErrorCode::GroupMaxSizeReached => "GroupMaxSizeReachedException",
        ErrorCode::IllegalGeneration => "IllegalGenerationException",
        ErrorCode::InconsistentGroupProtocol => "InconsistentGroupProtocolException",
        ErrorCode::InvalidGroupId => "InvalidGroupIdException",
        ErrorCode::InvalidSessionTimeout => "InvalidSessionTimeoutException",
        ErrorCode::MemberIdRequired => "MemberIdRequiredException",
        ErrorCode::NotCoordinator => "NotCoordinatorException",
        ErrorCode::RebalanceInProgress => "RebalanceInProgressException",
        ErrorCode::UnknownMemberId => "UnknownMemberIdException",
        ErrorCode::UnsupportedVersion => "UnsupportedVersionException",
        _ => UNEXPECTED_EXCEPTION,
    }
}

/// Returns the name of `error` in Kafka's `Errors` enum, such as `UNKNOWN_MEMBER_ID`.
fn error_name(error: ErrorCode) -> String {
    let mut name = String::new();
    for (index, character) in format!("{error:?}").char_indices() {
        if index > 0 && character.is_ascii_uppercase() {
            name.push('_');
        }
        name.push(character.to_ascii_uppercase());
    }
    name
}

/// Returns whether a response names a protocol type other than `consumer`. A response without
/// one is consistent, as in Kafka's [`isProtocolTypeInconsistent`].
///
/// [`isProtocolTypeInconsistent`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1108-L1110
fn protocol_type_is_inconsistent(protocol_type: Option<&str>) -> bool {
    protocol_type.is_some_and(|protocol_type| protocol_type != CONSUMER)
}

fn truncate_reason(reason: &str) -> String {
    reason.chars().take(MAXIMUM_REASON_LENGTH).collect()
}

#[cfg(test)]
mod tests;
