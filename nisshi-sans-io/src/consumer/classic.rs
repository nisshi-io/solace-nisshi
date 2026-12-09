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

//! A consumer that behaves as Kafka 3.9.1's classic `KafkaConsumer`: it keeps a position in
//! each partition, fetches records, resets positions by `auto.offset.reset`, and takes part in
//! a classic consumer group through a [`ClassicGroupMember`].
//!
//! [`ClassicConsumer`] does no I/O and reads no clock, as the member does. A driver sends each
//! request that [`ClassicConsumer::next_request`] returns, reports each outcome to
//! [`ClassicConsumer::on_response`], and passes the time into each call. A driver that holds a
//! request before it sends it drops each request that [`ClassicConsumer::next_abandoned`]
//! returns after a call, so that the broker does not receive a commit that the application has
//! seen fail. The application calls [`ClassicConsumer::poll`] for records, and reads each
//! [`ConsumerEvent`] in order.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

use tracing::{debug, info, warn};

use crate::{
    ApiName as _, Body, Error, ErrorCode, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, NULL_TOPIC_ID, OffsetCommitResponse,
    OffsetFetchRequest, OffsetFetchResponse,
    consumer::{
        backoff::ExponentialBackoff,
        member::{
            ClassicGroupMember, Generation, MemberError, MemberEvent, MemberState, Partition,
        },
        request::{
            Coordinator, Destination, OutboundRequest, RequestFailure, RequestId, RequestIds,
        },
    },
    fetch_request::{FetchPartition, FetchTopic},
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    metadata_request::MetadataRequestTopic,
    offset_fetch_request::{
        OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
    },
};

mod commit;
mod completed_fetch;
mod config;
mod error;
mod event;
mod fetch_buffer;
mod metadata;
mod record;
mod subscription;

pub use commit::{CommitHandle, CommittedHandle, OffsetAndMetadata};
pub use config::{ConsumerConfig, OffsetResetStrategy};
pub use error::ConsumerError;
pub use event::ConsumerEvent;
pub use record::ConsumerRecord;

use commit::{CommitKind, PendingCommit, PendingLookup};
use completed_fetch::CompletedFetch;
use fetch_buffer::FetchBuffer;
use metadata::{Leader, MetadataCache};
use subscription::{FetchPosition, FetchState, SubscriptionType, Subscriptions};

/// The replica id of a consumer in a Fetch or ListOffsets request, Kafka's
/// `CONSUMER_REPLICA_ID`.
const CONSUMER_REPLICA_ID: i32 = -1;

/// The fetch session id and epoch of a fetch without a session: Kafka's `FINAL_EPOCH`, which a
/// broker serves without creating a session.
const SESSIONLESS_ID: i32 = 0;
const SESSIONLESS_EPOCH: i32 = -1;

/// A classic consumer: Kafka's `ClassicKafkaConsumer`, with the fetching of its `Fetcher` and
/// `OffsetFetcher`, and the offsets of its `ConsumerCoordinator`.
#[derive(Debug)]
pub struct ClassicConsumer {
    config: ConsumerConfig,
    /// The membership of the consumer's group, or `None` for a consumer without a group.
    member: Option<ClassicGroupMember>,
    subscriptions: Subscriptions,
    metadata: MetadataCache,
    buffer: FetchBuffer,
    in_flight: BTreeMap<RequestId, InFlight>,
    /// The requests that the consumer stopped waiting for before their outcome came, such as a
    /// commit that expired, each with the time at which the request itself expires.
    /// [`ClassicConsumer::next_abandoned`] returns them, so that a driver does not send one that
    /// it still holds. The consumer forgets each one after the request expires, because a driver
    /// then drops the request anyway.
    abandoned: VecDeque<(RequestId, Instant)>,
    /// The request ids of a consumer without a group. A consumer in a group takes its ids from
    /// the member, so that the ids of both never collide.
    request_ids: RequestIds,
    /// The topics of each Metadata request of the member in flight, and when the request times
    /// out. The consumer reads the response to such a request into its metadata, for those
    /// topics.
    member_metadata: BTreeMap<RequestId, (BTreeSet<String>, Instant)>,
    /// The brokers that the consumer does not send to until their backoff ends, after a request
    /// to them failed, as Kafka's client does not reconnect to a broker before its reconnect
    /// backoff ends.
    node_backoffs: BTreeMap<i32, NodeBackoff>,
    reconnect_backoff: ExponentialBackoff,
    metadata_update_needed: bool,
    /// The time of the last Metadata response or failure. Kafka refreshes its metadata at most
    /// once in each `retry.backoff.ms` after it.
    metadata_attempted_at: Option<Instant>,
    metadata_refreshed_at: Option<Instant>,
    /// The partitions whose end offset the application asked for through
    /// [`ClassicConsumer::current_lag`], which the consumer has not looked up yet.
    end_offsets_wanted: BTreeSet<Partition>,
    offset_fetch_attempts: u32,
    offset_fetch_not_before: Option<Instant>,
    retry_backoff: ExponentialBackoff,
    /// The partitions that the consumer gives up, until the application acknowledges it.
    revoking: BTreeSet<Partition>,
    /// The topics that the last Metadata response for them refused as invalid. The consumer
    /// does not refresh its metadata for them before `metadata.max.age.ms`.
    invalid_topics: BTreeSet<String>,
    /// When the application closed the consumer. Its commits and its membership stop waiting
    /// one close timeout later.
    closed_at: Option<Instant>,
    /// The timeout that the application gave the close, before the request timeout caps it.
    close_timeout: Duration,
    events: VecDeque<ConsumerEvent>,
    /// The fatal error of the member, which `poll` raises.
    member_error: Option<Error>,
    /// The error of a failed lookup of committed offsets, which `poll` raises. The consumer
    /// looks up no committed offset for its positions until then.
    positions_error: Option<Error>,
    /// The error of a failed ListOffsets request of a reset, which `poll` raises.
    reset_error: Option<Error>,
    /// The error of a Metadata response or of a driver, which `poll` raises.
    other_error: Option<Error>,
    /// The commits that have not ended, in the order of the calls, which is the order of their
    /// requests.
    commits: VecDeque<PendingCommit>,
    /// The lookups of committed offsets for the application that have not ended.
    lookups: VecDeque<PendingLookup>,
    next_handle: u64,
    /// When `poll` sends the next auto-commit.
    auto_commit_at: Option<Instant>,
    /// Set once an asynchronous commit failed with `FENCED_INSTANCE_ID`. Kafka then fails every
    /// later poll and commit.
    fenced: bool,
    /// Set while the consumer leaves its group. Kafka revokes the partitions of a consumer that
    /// leaves without an auto-commit.
    leaving: bool,
    closed: bool,
}

/// The backoff of a broker after failed requests: the consumer sends it nothing before
/// `until`. The consumer keeps the count of failures until a request to the broker succeeds,
/// or a Metadata response no longer names it, so that the backoff grows, as Kafka's
/// [`ClusterConnectionStates`] keeps it across reconnects.
///
/// [`ClusterConnectionStates`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/ClusterConnectionStates.java#L358-L368
#[derive(Clone, Copy, Debug)]
struct NodeBackoff {
    failures: u32,
    /// The end of the backoff, or `None` once it has passed.
    until: Option<Instant>,
}

/// A request of the consumer that waits for its outcome.
#[derive(Clone, Debug)]
struct InFlight {
    purpose: Purpose,
    /// When the request times out, from [`OutboundRequest::expires_at`].
    expires_at: Instant,
}

#[derive(Clone, Debug)]
enum Purpose {
    /// A Metadata request for these topics.
    Metadata(BTreeSet<String>),
    /// A fetch from the broker `node_id`, with the offset of each partition in the request,
    /// and the id of each topic.
    Fetch {
        node_id: i32,
        partitions: BTreeMap<Partition, i64>,
        topic_ids: BTreeMap<[u8; 16], String>,
    },
    /// A ListOffsets request of a reset to the broker `node_id`, with the strategy of each
    /// partition.
    ResetOffsets {
        node_id: i32,
        partitions: BTreeMap<Partition, OffsetResetStrategy>,
    },
    /// A ListOffsets request of the end offsets for the lag, to the broker `node_id`.
    EndOffsets {
        node_id: i32,
        partitions: BTreeSet<Partition>,
    },
    /// An OffsetFetch request for the positions of these partitions, sent to `coordinator` in
    /// the generation `generation_id`.
    CommittedPositions {
        coordinator: Coordinator,
        partitions: BTreeSet<Partition>,
        generation_id: i32,
    },
    /// The OffsetCommit request of the commit `handle`, sent to `coordinator` in `generation`.
    Commit {
        handle: CommitHandle,
        coordinator: Coordinator,
        generation: Generation,
    },
    /// The OffsetFetch request of the lookup `handle`, sent to `coordinator`.
    Lookup {
        handle: CommittedHandle,
        coordinator: Coordinator,
    },
}

impl Purpose {
    fn expected_response(&self) -> &'static str {
        match self {
            Self::Metadata(_) => MetadataResponse::NAME,
            Self::Fetch { .. } => FetchResponse::NAME,
            Self::ResetOffsets { .. } | Self::EndOffsets { .. } => ListOffsetsResponse::NAME,
            Self::CommittedPositions { .. } | Self::Lookup { .. } => OffsetFetchResponse::NAME,
            Self::Commit { .. } => OffsetCommitResponse::NAME,
        }
    }

    fn coordinator(&self) -> Option<&Coordinator> {
        match self {
            Self::CommittedPositions { coordinator, .. }
            | Self::Commit { coordinator, .. }
            | Self::Lookup { coordinator, .. } => Some(coordinator),
            _ => None,
        }
    }

    /// Returns the broker of a request to a partition leader.
    fn node_id(&self) -> Option<i32> {
        match self {
            Self::Fetch { node_id, .. }
            | Self::ResetOffsets { node_id, .. }
            | Self::EndOffsets { node_id, .. } => Some(*node_id),
            _ => None,
        }
    }
}

/// Why a commit failed: with an error that Kafka retries, or with one that it raises.
enum CommitFailure {
    Retriable(ErrorCode),
    Fatal(ConsumerError),
}

/// The committed offset of one partition in an OffsetFetch response, borrowed from it.
struct FetchedOffset<'a> {
    topic: &'a str,
    index: i32,
    error: i16,
    offset: i64,
    leader_epoch: Option<i32>,
    metadata: Option<&'a str>,
}

/// What an OffsetFetch response says about the committed offsets that the consumer asked for.
enum OffsetFetchOutcome {
    /// The committed offset of each partition that has one, by partition. A partition without
    /// one maps to `None`.
    Committed(BTreeMap<Partition, Option<OffsetAndMetadata>>),
    /// The consumer asks again after a backoff, after this error.
    Retry(ErrorCode),
    Failed(Error),
}

impl ClassicConsumer {
    /// Returns a consumer with `config`, which has not subscribed to a topic or been assigned a
    /// partition.
    ///
    /// Returns [`Error::Consumer`] or [`Error::Member`] for a configuration that Kafka's
    /// consumer refuses.
    pub fn new(config: ConsumerConfig) -> Result<Self, Error> {
        config.validate()?;

        let member = config
            .group_id()
            .is_some()
            .then(|| ClassicGroupMember::new(config.member.clone()))
            .transpose()?;

        Ok(Self {
            reconnect_backoff: ExponentialBackoff::new(
                config.reconnect_backoff,
                config.reconnect_backoff_max,
            ),
            subscriptions: Subscriptions::new(config.auto_offset_reset),
            retry_backoff: ExponentialBackoff::new(
                config.member.retry_backoff,
                config.member.retry_backoff_max,
            ),
            config,
            member,
            metadata: MetadataCache::default(),
            buffer: FetchBuffer::default(),
            in_flight: BTreeMap::new(),
            abandoned: VecDeque::new(),
            request_ids: RequestIds::default(),
            member_metadata: BTreeMap::new(),
            node_backoffs: BTreeMap::new(),

            metadata_update_needed: false,
            metadata_attempted_at: None,
            metadata_refreshed_at: None,
            end_offsets_wanted: BTreeSet::new(),
            offset_fetch_attempts: 0,
            offset_fetch_not_before: None,
            revoking: BTreeSet::new(),
            invalid_topics: BTreeSet::new(),
            closed_at: None,
            close_timeout: Duration::ZERO,
            events: VecDeque::new(),
            member_error: None,
            positions_error: None,
            reset_error: None,
            other_error: None,
            commits: VecDeque::new(),
            lookups: VecDeque::new(),
            next_handle: 0,
            auto_commit_at: None,
            fenced: false,
            leaving: false,
            closed: false,
        })
    }

    /// Subscribes to `topics`, in place of the previous subscription, as Kafka's [`subscribe`]
    /// does. An empty list unsubscribes.
    ///
    /// The group assigns the partitions of the topics in a rebalance, which the consumer starts
    /// at its next step. The consumer drops the records that it holds of every other topic.
    ///
    /// [`subscribe`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L454-L488
    pub fn subscribe(
        &mut self,
        topics: impl IntoIterator<Item = String>,
        now: Instant,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        let topics = topics.into_iter().collect::<BTreeSet<_>>();

        if self.member.is_none() {
            return Err(ConsumerError::NoGroupId.into());
        }

        if topics.iter().any(|topic| topic.trim().is_empty()) {
            return Err(ConsumerError::BlankTopic.into());
        }

        if topics.is_empty() {
            self.unsubscribe(now)?;
            return Ok(());
        }

        // The member refuses a subscription while it waits to leave, so the consumer refuses it
        // before it changes its own subscription, which stays the member's.
        if self.member_is_leaving() {
            return Err(MemberError::Leaving.into());
        }

        if !self.subscriptions.subscribe(topics.clone()) {
            return Err(ConsumerError::SubscriptionsMutuallyExclusive.into());
        }

        self.buffer
            .retain(|partition| topics.contains(&partition.topic));

        if let Some(member) = self.member.as_mut() {
            member.subscribe(topics, now)?;
        }
        self.drain_member_events(now);
        Ok(())
    }

    /// Assigns `partitions` by hand, as Kafka's [`assign`] does. An empty set unsubscribes.
    ///
    /// The consumer keeps the position of each partition that stays, and drops the records that
    /// it holds of every other partition.
    ///
    /// [`assign`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L559-L586
    pub fn assign(
        &mut self,
        partitions: impl IntoIterator<Item = Partition>,
        now: Instant,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        let partitions = partitions.into_iter().collect::<BTreeSet<_>>();

        if partitions
            .iter()
            .any(|partition| partition.topic.trim().is_empty())
        {
            return Err(ConsumerError::BlankTopic.into());
        }

        if partitions.is_empty() {
            self.unsubscribe(now)?;
            return Ok(());
        }

        if self.subscriptions.is_auto_assigned() {
            return Err(ConsumerError::SubscriptionsMutuallyExclusive.into());
        }

        // The member stays in the group until the application acknowledges the revocation of
        // its unsubscribe, so the consumer refuses a manual assignment until then, as it
        // refuses a subscription, and as Kafka's blocking `unsubscribe` orders the two calls.
        if self.member_is_leaving() {
            return Err(MemberError::Leaving.into());
        }

        self.buffer
            .retain(|partition| partitions.contains(partition));
        self.maybe_auto_commit(now);
        _ = self.subscriptions.assign_from_user(&partitions);
        Ok(())
    }

    /// Gives up the subscription or the assignment, and leaves the group, as Kafka's
    /// [`unsubscribe`] does. The consumer does not commit offsets first.
    ///
    /// [`unsubscribe`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L543-L556
    pub fn unsubscribe(&mut self, now: Instant) -> Result<(), Error> {
        self.ensure_open()?;
        self.buffer.clear();
        self.end_offsets_wanted.clear();

        self.leaving = true;
        if let Some(member) = self.member.as_mut() {
            member.unsubscribe(now);
        }
        self.drain_member_events(now);
        self.leaving = false;

        // An auto-commit that holds back a revocation ends when the member stops waiting for
        // the revocation, instead of at its own later deadline, so that the application hears
        // of the revocation before the member leaves without it. The consumer expires commits
        // before the member steps, so the commit fails first at that time.
        if let Some(leave_deadline) = self
            .member
            .as_ref()
            .and_then(|member| member.leave_deadline())
        {
            for commit in &mut self.commits {
                if matches!(commit.kind, CommitKind::Revocation(_)) && commit.outcome.is_none() {
                    commit.deadline = commit.deadline.min(leave_deadline);
                }
            }
        }

        if self.revoking.is_empty() {
            self.subscriptions.unsubscribe();
        } else {
            self.subscriptions.drop_subscription();
        }
        Ok(())
    }

    /// Returns up to `max.poll.records` records that the consumer has fetched, and moves the
    /// position of each partition past the records that it returns, as Kafka's [`poll`] does.
    ///
    /// The call also records that the application polled, which keeps the consumer in its
    /// group. It returns an error that the consumer met since the last call instead of records,
    /// and an error that it meets after it collected a record on the next call, as Kafka does.
    /// It never waits: the driver calls it again after it has sent the requests of
    /// [`ClassicConsumer::next_request`] and passed on their responses.
    ///
    /// [`poll`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L602-L649
    pub fn poll(&mut self, now: Instant) -> Result<Vec<ConsumerRecord>, Error> {
        self.ensure_open()?;

        if *self.subscriptions.subscription_type() == SubscriptionType::None {
            return Err(ConsumerError::NotSubscribed.into());
        }

        if let Some(member) = self.member.as_mut() {
            member.poll(now);
        }
        self.drain_member_events(now);

        if self.fenced {
            return Err(ConsumerError::FencedInstanceId.into());
        }

        if let Some(error) = self.member_error.take() {
            return Err(error);
        }

        self.maybe_auto_commit(now);

        if let Some(error) = self.take_deferred_error() {
            return Err(error);
        }

        // An assignment that waits behind the commit of a revocation has not reached the
        // application, so it returns no records until it has, as Kafka calls
        // `onPartitionsAssigned` before it returns a record of the assignment.
        if self.assignment_held() {
            return Ok(Vec::new());
        }

        let collected = self
            .buffer
            .collect(&mut self.subscriptions, self.config.max_poll_records);

        if collected.metadata_update_needed {
            self.metadata_update_needed = true;
        }

        match collected.error {
            Some(error) => Err(error.into()),
            None => Ok(collected.records),
        }
    }

    /// Returns the position of `partition`: the offset of the next record that the consumer
    /// returns, or `None` while the consumer looks it up, as Kafka's [`position`] waits.
    ///
    /// Returns an error for a partition that the consumer does not own, and the error of a
    /// failed lookup of a position, which `poll` raises otherwise.
    ///
    /// [`position`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L836-L857
    pub fn position(&mut self, partition: &Partition) -> Result<Option<i64>, Error> {
        self.ensure_open_or_revoking()?;
        let state = self.assigned_state(partition)?;

        if state.fetch_state == FetchState::Fetching {
            return Ok(state.position.map(|position| position.offset));
        }

        match self.take_positions_error() {
            Some(error) => Err(error),
            None => Ok(None),
        }
    }

    /// Moves the position of `partition` to `offset`, as Kafka's [`seek`] does. The consumer
    /// drops each fetched record before the move as it reaches it.
    ///
    /// [`seek`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L758-L773
    pub fn seek(&mut self, partition: &Partition, offset: i64) -> Result<(), Error> {
        self.ensure_open_or_revoking()?;

        if offset < 0 {
            return Err(ConsumerError::NegativeOffset(offset).into());
        }

        _ = self.assigned_state(partition)?;
        info!(%partition, offset, "seeking");
        self.subscriptions.seek(
            partition,
            FetchPosition {
                offset,
                offset_epoch: None,
            },
        );
        Ok(())
    }

    /// Moves the position of each of `partitions`, or of every assigned partition for none, to
    /// the first offset of the partition, as Kafka's [`seekToBeginning`] does. The consumer
    /// looks up that offset at its next step.
    ///
    /// [`seekToBeginning`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L803-L815
    pub fn seek_to_beginning(
        &mut self,
        partitions: impl IntoIterator<Item = Partition>,
    ) -> Result<(), Error> {
        self.seek_to_end_of(partitions, OffsetResetStrategy::Earliest)
    }

    /// Moves the position of each of `partitions`, or of every assigned partition for none, to
    /// the offset after the last record of the partition, as Kafka's [`seekToEnd`] does.
    ///
    /// [`seekToEnd`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L817-L828
    pub fn seek_to_end(
        &mut self,
        partitions: impl IntoIterator<Item = Partition>,
    ) -> Result<(), Error> {
        self.seek_to_end_of(partitions, OffsetResetStrategy::Latest)
    }

    /// Stops fetching from `partitions`, as Kafka's [`pause`] does. The consumer keeps the
    /// records that it has fetched of them, and returns them after it resumes.
    ///
    /// Returns an error, and pauses nothing, when the consumer does not own a partition.
    ///
    /// [`pause`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L951-L961
    pub fn pause(&mut self, partitions: impl IntoIterator<Item = Partition>) -> Result<(), Error> {
        self.set_paused(partitions, true)
    }

    /// Fetches from `partitions` again, as Kafka's [`resume`] does.
    ///
    /// [`resume`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L964-L974
    pub fn resume(&mut self, partitions: impl IntoIterator<Item = Partition>) -> Result<(), Error> {
        self.set_paused(partitions, false)
    }

    pub fn paused(&self) -> BTreeSet<Partition> {
        self.subscriptions
            .states()
            .filter(|(_, state)| state.paused)
            .map(|(partition, _)| partition.clone())
            .collect()
    }

    /// Returns the partitions that the consumer owns. These include each partition that it gives
    /// up, until the application acknowledges the revocation or the member stops waiting for
    /// it, as [`ConsumerEvent`] describes.
    pub fn assignment(&self) -> BTreeSet<Partition> {
        self.subscriptions.partitions().cloned().collect()
    }

    /// Returns the topics of the subscription, and none under a manual assignment.
    pub fn subscription(&self) -> BTreeSet<String> {
        match self.subscriptions.subscription_type() {
            SubscriptionType::Topics(topics) => topics.clone(),
            SubscriptionType::None | SubscriptionType::UserAssigned => BTreeSet::new(),
        }
    }

    /// Returns the lag of `partition`: the records between its position and its end, as
    /// Kafka's [`currentLag`] does.
    ///
    /// Returns `None` when the consumer does not know the position or the end. The consumer
    /// then looks up the end once, at its next step, and a later call returns the lag.
    ///
    /// [`currentLag`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1039-L1064
    pub fn current_lag(&mut self, partition: &Partition) -> Result<Option<i64>, Error> {
        self.ensure_open()?;
        _ = self.assigned_state(partition)?;

        let lag = self
            .subscriptions
            .lag(partition, self.config.isolation_level);

        if lag.is_none()
            && let Some(state) = self.subscriptions.state_mut(partition)
            && !state.end_offset_requested
        {
            state.end_offset_requested = true;
            _ = self.end_offsets_wanted.insert(partition.clone());
        }

        Ok(lag)
    }

    /// Commits `offsets`, or the position of each partition that has one for `None`, and
    /// retries a retriable error for at most `timeout`, or `default.api.timeout.ms` for
    /// `None`, as Kafka's [`commitSync`] does.
    ///
    /// [`ConsumerEvent::CommitCompleted`] reports the outcome, after the outcome of each earlier
    /// commit. An empty commit completes once every earlier commit has, without a request.
    /// Returns an error at once for a consumer without a group, after an asynchronous
    /// commit failed with `FENCED_INSTANCE_ID`, and for a timeout whose end the consumer cannot
    /// compute ([`ConsumerError::TimeoutTooLong`]).
    ///
    /// [`commitSync`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1101-L1137
    pub fn commit_sync(
        &mut self,
        offsets: Option<BTreeMap<Partition, OffsetAndMetadata>>,
        timeout: Option<Duration>,
        now: Instant,
    ) -> Result<CommitHandle, Error> {
        self.ensure_can_commit()?;
        let deadline = deadline(now, timeout.unwrap_or(self.config.default_api_timeout))?;
        let offsets = offsets.unwrap_or_else(|| self.all_consumed_offsets());
        Ok(self.queue_commit(CommitKind::Sync, offsets, deadline))
    }

    /// Commits `offsets`, or the position of each partition that has one for `None`, without
    /// retries, as Kafka's [`commitAsync`] does.
    ///
    /// [`ConsumerEvent::CommitCompleted`] reports the outcome, in the order of the calls. A
    /// commit that waits for the coordinator longer than the request timeout fails as
    /// retriable.
    ///
    /// [`commitAsync`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1007-L1056
    pub fn commit_async(
        &mut self,
        offsets: Option<BTreeMap<Partition, OffsetAndMetadata>>,
        now: Instant,
    ) -> Result<CommitHandle, Error> {
        self.ensure_can_commit()?;
        let offsets = offsets.unwrap_or_else(|| self.all_consumed_offsets());
        let deadline = later(now, self.config.member.request_timeout);
        Ok(self.queue_commit(CommitKind::Async, offsets, deadline))
    }

    /// Looks up the committed offsets of `partitions`, assigned or not, and retries a retriable
    /// error for at most `timeout`, or `default.api.timeout.ms` for `None`, as Kafka's
    /// [`committed`] does. Returns [`ConsumerError::TimeoutTooLong`] for a timeout whose end
    /// the consumer cannot compute.
    ///
    /// [`ConsumerEvent::Committed`] reports the outcome. The lookup changes no position.
    ///
    /// [`committed`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L877-L896
    pub fn committed(
        &mut self,
        partitions: impl IntoIterator<Item = Partition>,
        timeout: Option<Duration>,
        now: Instant,
    ) -> Result<CommittedHandle, Error> {
        self.ensure_open()?;
        if self.member.is_none() {
            return Err(ConsumerError::NoGroupId.into());
        }

        let deadline = deadline(now, timeout.unwrap_or(self.config.default_api_timeout))?;
        let handle = CommittedHandle(self.allocate_handle());
        self.lookups.push_back(PendingLookup {
            handle,
            partitions: partitions.into_iter().collect(),
            deadline,
            attempts: 0,
            not_before: None,
            in_flight: None,
            last_error: None,
        });
        Ok(handle)
    }

    /// Asks the group to rebalance, with `reason` as the reason that the consumer sends, as
    /// Kafka's [`enforceRebalance`] does.
    ///
    /// [`enforceRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1078-L1088
    pub fn enforce_rebalance(&mut self, reason: Option<String>) -> Result<(), Error> {
        self.ensure_open()?;
        let member = self.member.as_mut().ok_or(ConsumerError::NoGroupId)?;
        member.enforce_rebalance(reason);
        Ok(())
    }

    /// Records that the application has handled each [`ConsumerEvent::PartitionsRevoked`] and
    /// [`ConsumerEvent::PartitionsLost`] so far, as Kafka's rebalance listener returns.
    ///
    /// The consumer then forgets the positions of those partitions, and the group continues
    /// its rebalance.
    pub fn revocation_complete(&mut self, now: Instant) {
        self.revoking.clear();

        let owned = self
            .member
            .as_ref()
            .map(|member| member.assignment().clone())
            .unwrap_or_default();

        match self.subscriptions.subscription_type() {
            SubscriptionType::Topics(_) => self.subscriptions.assign(&owned),
            SubscriptionType::None => self.subscriptions.unsubscribe(),
            SubscriptionType::UserAssigned => {}
        }

        let subscriptions = &self.subscriptions;
        self.buffer
            .retain(|partition| subscriptions.is_assigned(partition));

        if let Some(member) = self.member.as_mut() {
            member.revocation_complete();
        }
        self.drain_member_events(now);
    }

    /// Closes the consumer: it commits what the application consumed when auto-commit is on,
    /// gives up its partitions, and leaves its group, as Kafka's [`close`] does.
    ///
    /// The close timeout, the shorter of the member's close timeout and the request timeout,
    /// bounds the whole close from this call, as Kafka's close timer does: the commit, the
    /// commits that the application sent before, and the member's wait for the revocation. A
    /// commit that has not ended by then fails as timed out, and a failed commit does not stop
    /// the close. Each lookup of committed offsets that has not ended fails with
    /// [`ConsumerError::Closed`].
    ///
    /// After the call, [`ClassicConsumer::next_request`] returns only the requests of the
    /// commits and of leaving the group, and every other call fails, except a commit before
    /// the application completes the revocation of the close, as Kafka's listener commits in
    /// `close`. Once
    /// [`ClassicConsumer::is_closed`] holds, the application reads the events left, the
    /// outcomes of its commits and lookups, until [`ClassicConsumer::next_event`] returns
    /// `None`.
    ///
    /// [`close`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1128-L1171
    pub fn close(&mut self, now: Instant) {
        self.close_within(self.config.member.close_timeout, now);
    }

    /// Closes the consumer as [`ClassicConsumer::close`] does, with `timeout` in place of the
    /// member's close timeout for the commits of the close, as Kafka's [`close`] takes the
    /// timeout of the application. The member's wait for the revocation keeps its own close
    /// timeout.
    ///
    /// A second call ends the close at its own deadline when that comes first, and otherwise
    /// changes nothing, so an application that retries a cancelled close with a shorter
    /// timeout still hears of the revocation before that timeout passes.
    ///
    /// [`close`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1101-L1110
    pub fn close_within(&mut self, timeout: Duration, now: Instant) {
        if self.closed {
            let first = (self.close_timeout, self.closed_at);
            let first_deadline = self.close_deadline();
            self.close_timeout = timeout;
            self.closed_at = Some(now);
            if self.close_deadline() >= first_deadline {
                (self.close_timeout, self.closed_at) = first;
            }
            return;
        }

        self.closed = true;
        self.close_timeout = timeout;
        self.closed_at = Some(now);
        self.buffer.clear();
        self.end_offsets_wanted.clear();

        let lookups = self
            .lookups
            .iter()
            .map(|lookup| lookup.handle)
            .collect::<Vec<_>>();
        for handle in lookups {
            self.finish_lookup(handle, Err(ConsumerError::Closed.into()));
        }

        let offsets = self.all_consumed_offsets();
        if self.config.enable_auto_commit && self.member.is_some() && !offsets.is_empty() {
            let deadline = later(now, self.close_timeout());
            _ = self.queue_commit(CommitKind::Close, offsets, deadline);
        } else {
            self.close_member(now);
        }
    }

    /// Returns the next request to send at `now`, or `None` when the consumer has nothing to
    /// send before [`ClassicConsumer::next_deadline`] or the next response.
    ///
    /// The driver calls this until it returns `None`, after every other call. A request that
    /// has no outcome after its timeout fails as [`RequestFailure::TimedOut`].
    pub fn next_request(&mut self, now: Instant) -> Option<OutboundRequest> {
        self.expire(now);

        let coordinator_needed = self.coordinator_needed();
        if let Some(member) = self.member.as_mut() {
            member.set_coordinator_needed(coordinator_needed);
            let request = member.next_request(now);
            self.drain_member_events(now);
            if let Some(request) = request {
                if let Body::MetadataRequest(metadata) = &request.body {
                    let topics = metadata
                        .topics
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|topic| topic.name.clone())
                        .collect();
                    _ = self
                        .member_metadata
                        .insert(request.id, (topics, request.expires_at(now)));
                }
                return Some(request);
            }
        }

        if self.closed {
            return self.commit_step(now);
        }

        self.reset_without_committed_offsets();

        self.metadata_step(now)
            .or_else(|| self.commit_step(now))
            .or_else(|| self.lookup_step(now))
            .or_else(|| self.committed_positions_step(now))
            .or_else(|| self.reset_step(now))
            .or_else(|| self.end_offsets_step(now))
            .or_else(|| self.fetch_step(now))
    }

    /// Fails each request, commit and lookup whose time has run out at `now`, and each request
    /// to a coordinator that the member no longer knows.
    ///
    /// [`ClassicConsumer::next_request`] does this first. An application that stops waiting at
    /// a deadline calls it too, so that it reads the events of that deadline, such as the
    /// revocation of a close whose last commit expired, without waiting for the driver.
    pub fn expire(&mut self, now: Instant) {
        self.abandoned.retain(|(_, expires_at)| now < *expires_at);
        self.expire_requests(now);
        self.fail_requests_to_a_lost_coordinator(now);
        self.clear_elapsed_backoffs(now);
        self.expire_commits(now);
        self.expire_lookups(now);
    }

    /// Returns the next request that the consumer stopped waiting for before its outcome came,
    /// such as an OffsetCommit request whose commit expired, or a request to a coordinator that
    /// the member no longer knows. A driver that has not sent the request yet drops it, so that
    /// the broker never receives a commit that the application has seen fail.
    ///
    /// The consumer reports only its own requests, not those of its member. It forgets a
    /// request once the request has expired, because a driver drops an expired request anyway.
    pub fn next_abandoned(&mut self) -> Option<RequestId> {
        self.abandoned.pop_front().map(|(id, _)| id)
    }

    /// Reports the outcome of the request `id`. The consumer ignores an outcome for a request
    /// that it does not wait for, such as one that timed out.
    pub fn on_response(
        &mut self,
        id: RequestId,
        response: Result<Body, RequestFailure>,
        now: Instant,
    ) {
        let Some(in_flight) = self.in_flight.remove(&id) else {
            if let Some((requested, _)) = self.member_metadata.remove(&id)
                && let Ok(Body::MetadataResponse(metadata)) = &response
            {
                self.update_metadata(id, metadata, &requested, now);
            }

            if let Some(member) = self.member.as_mut() {
                member.on_response(id, response, now);
            }
            self.drain_member_events(now);
            return;
        };

        if response.is_ok()
            && let Some(node_id) = in_flight.purpose.node_id()
        {
            _ = self.node_backoffs.remove(&node_id);
        }

        match (in_flight.purpose, response) {
            (Purpose::Metadata(requested), Ok(Body::MetadataResponse(response))) => {
                self.update_metadata(id, &response, &requested, now)
            }

            (
                Purpose::Fetch {
                    node_id,
                    partitions,
                    topic_ids,
                },
                Ok(Body::FetchResponse(response)),
            ) => self.on_fetch(node_id, response, &partitions, &topic_ids, now),

            (Purpose::ResetOffsets { partitions, .. }, Ok(Body::ListOffsetsResponse(response))) => {
                self.on_reset_offsets(&response, &partitions, now)
            }

            (Purpose::EndOffsets { partitions, .. }, Ok(Body::ListOffsetsResponse(response))) => {
                self.on_end_offsets(&response, &partitions)
            }

            (
                Purpose::CommittedPositions {
                    partitions,
                    generation_id,
                    ..
                },
                Ok(Body::OffsetFetchResponse(response)),
            ) => self.on_committed_positions(&response, &partitions, generation_id, now),

            (
                Purpose::Commit {
                    handle, generation, ..
                },
                Ok(Body::OffsetCommitResponse(response)),
            ) => self.on_offset_commit(handle, &response, &generation, now),

            (Purpose::Lookup { handle, .. }, Ok(Body::OffsetFetchResponse(response))) => {
                self.on_lookup(handle, &response, now)
            }

            (purpose, Ok(body)) => {
                let error = ConsumerError::UnexpectedResponse {
                    expected: purpose.expected_response(),
                    received: body.api_name(),
                };
                warn!(%error, "the driver passed the response of another API");
                self.raise_other_error(error);
                self.on_failure(purpose, RequestFailure::Disconnected, now);
            }

            (purpose, Err(failure)) => self.on_failure(purpose, failure, now),
        }
    }

    /// Returns the earliest time at which [`ClassicConsumer::next_request`] may return a
    /// request without a new response, or `None` when only a response or a call from the
    /// application can change that.
    pub fn next_deadline(&self) -> Option<Instant> {
        let member = self
            .member
            .as_ref()
            .and_then(ClassicGroupMember::next_deadline);

        if self.closed {
            let close_deadline = self
                .close_deadline()
                .filter(|_| self.commits.iter().any(|commit| commit.outcome.is_none()));

            return self
                .in_flight
                .values()
                .map(|in_flight| in_flight.expires_at)
                .chain(member)
                .chain(self.commit_deadlines())
                .chain(close_deadline)
                .min();
        }

        let resets = self
            .subscriptions
            .states()
            .filter(|(_, state)| state.fetch_state == FetchState::AwaitReset)
            .filter_map(|(_, state)| state.next_retry);

        let metadata_in_flight = self
            .in_flight
            .values()
            .any(|in_flight| matches!(in_flight.purpose, Purpose::Metadata(_)));

        // The consumer sends no Metadata request while one is in flight, or without a topic to
        // ask for, so neither case has a deadline.
        let metadata_refresh = if metadata_in_flight || self.wanted_topics().is_empty() {
            None
        } else if self.metadata_update_needed {
            self.metadata_allowed_at()
        } else {
            // The consumer refreshes expired metadata only once the backoff after its last
            // attempt allows it, as Kafka's `Metadata.timeToNextUpdate` waits for the later.
            self.metadata_refreshed_at
                .and_then(|refreshed| refreshed.checked_add(self.config.metadata_max_age))
                .map(|expiry| {
                    self.metadata_allowed_at()
                        .map_or(expiry, |allowed| expiry.max(allowed))
                })
        };

        self.in_flight
            .values()
            .map(|in_flight| in_flight.expires_at)
            .chain(member)
            .chain(self.commit_deadlines())
            .chain(metadata_refresh)
            .chain(self.offset_fetch_not_before)
            .chain(resets)
            .chain(
                self.node_backoffs
                    .values()
                    .filter_map(|backoff| backoff.until),
            )
            .chain(self.member_metadata.values().map(|(_, deadline)| *deadline))
            .min()
    }

    /// Returns the next event, in the order in which the consumer raised them. The
    /// application reads every event after each call.
    pub fn next_event(&mut self) -> Option<ConsumerEvent> {
        self.events.pop_front()
    }

    /// Returns when [`ClassicConsumer::poll`] sends the next auto-commit, as Kafka's `poll`
    /// wakes for it. A driver that waits in `poll` for records calls `poll` again by then.
    ///
    /// Returns `None` while a group member has no coordinator or is not stable, when `poll`
    /// can't send the commit: the commit waits for the member, whose change wakes the driver,
    /// so a time that has passed would only make the driver poll without end.
    pub fn next_auto_commit(&self) -> Option<Instant> {
        if !self.config.enable_auto_commit {
            return None;
        }

        let waits_for_the_group = self.group_managed()
            && self.member.as_ref().is_some_and(|member| {
                member.coordinator().is_none() || member.generation_if_stable().is_none()
            });
        if waits_for_the_group {
            return None;
        }

        self.auto_commit_at
    }

    /// Returns whether the consumer gives up partitions that the application has not completed
    /// the revocation of, from the start of a rebalance, also while an auto-commit holds back
    /// the revocation event, until [`ClassicConsumer::revocation_complete`].
    pub fn is_revoking(&self) -> bool {
        !self.revoking.is_empty()
    }

    /// Returns whether the consumer has closed: its last commit has ended, and the driver has
    /// the LeaveGroup request of its member, if any.
    pub fn is_closed(&self) -> bool {
        self.closed
            && self.commits.is_empty()
            && self
                .member
                .as_ref()
                .is_none_or(ClassicGroupMember::is_closed)
    }

    /// Returns the membership of the consumer's group, or `None` for a consumer without a
    /// group.
    pub fn member(&self) -> Option<&ClassicGroupMember> {
        self.member.as_ref()
    }
}

impl ClassicConsumer {
    /// Returns `Ok` while the consumer is open, and also after `close` until the application
    /// completes the revocation of the close. Kafka's close calls the rebalance listener
    /// before it marks the consumer closed, so a listener can commit, seek, or read the
    /// positions of the partitions that the close gives up.
    fn ensure_open_or_revoking(&self) -> Result<(), Error> {
        if self.closed && !self.revoking.is_empty() {
            Ok(())
        } else {
            self.ensure_open()
        }
    }

    fn ensure_can_commit(&self) -> Result<(), Error> {
        self.ensure_open_or_revoking()?;

        if self.member.is_none() {
            Err(ConsumerError::NoGroupId.into())
        } else if self.fenced {
            Err(ConsumerError::FencedInstanceId.into())
        } else {
            Ok(())
        }
    }

    fn allocate_handle(&mut self) -> u64 {
        let handle = self.next_handle;
        self.next_handle = self.next_handle.wrapping_add(1);
        handle
    }

    /// Returns the position of each partition that has one, as the offset to commit: Kafka's
    /// `allConsumed`.
    fn all_consumed_offsets(&self) -> BTreeMap<Partition, OffsetAndMetadata> {
        self.subscriptions
            .all_consumed()
            .into_iter()
            .map(|(partition, position)| {
                (
                    partition,
                    OffsetAndMetadata {
                        offset: position.offset,
                        leader_epoch: position.offset_epoch,
                        metadata: String::new(),
                    },
                )
            })
            .collect()
    }

    fn queue_commit(
        &mut self,
        kind: CommitKind,
        offsets: BTreeMap<Partition, OffsetAndMetadata>,
        deadline: Instant,
    ) -> CommitHandle {
        let handle = CommitHandle(self.allocate_handle());
        let generation = self.commit_generation();
        self.commits.push_back(PendingCommit {
            handle,
            offsets,
            kind,
            generation,
            deadline,
            attempts: 0,
            not_before: None,
            in_flight: None,
            last_error: None,
            outcome: None,
        });
        handle
    }

    /// Returns the times at which the commits and the lookups can change without a response:
    /// their deadlines, and the ends of their backoffs. A commit that has ended and waits for
    /// an earlier one has none, and a commit without retries has a deadline only while it waits
    /// to be sent. The consumer clears each backoff once it has ended.
    fn commit_deadlines(&self) -> impl Iterator<Item = Instant> + '_ {
        self.commits
            .iter()
            .filter(|commit| commit.outcome.is_none())
            .flat_map(|commit| {
                let deadline = (commit.kind.retries() || commit.in_flight.is_none())
                    .then_some(commit.deadline);
                [deadline, commit.not_before]
            })
            .chain(
                self.lookups
                    .iter()
                    .flat_map(|lookup| [Some(lookup.deadline), lookup.not_before]),
            )
            .flatten()
    }

    /// Commits what the application consumed once `auto.commit.interval.ms` has passed since
    /// the last auto-commit, as Kafka's [`maybeAutoCommitOffsetsAsync`] does.
    ///
    /// [`maybeAutoCommitOffsetsAsync`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1157-L1165
    fn maybe_auto_commit(&mut self, now: Instant) {
        if !self.config.enable_auto_commit {
            return;
        }

        let Some(member) = self.member.as_ref() else {
            return;
        };

        let interval = self.config.auto_commit_interval;
        if now
            < *self
                .auto_commit_at
                .get_or_insert_with(|| later(now, interval))
        {
            return;
        }

        // Kafka's `poll` reaches the auto-commit of a group member only once the member has
        // its coordinator and its assignment.
        if self.group_managed()
            && (member.coordinator().is_none() || member.generation_if_stable().is_none())
        {
            return;
        }

        self.auto_commit_at = Some(later(now, interval));

        let offsets = self.all_consumed_offsets();
        if !offsets.is_empty() {
            debug!(offsets = ?offsets_only(&offsets), "sending an auto-commit");
            let deadline = later(now, self.config.member.request_timeout);
            _ = self.queue_commit(CommitKind::Auto, offsets, deadline);
        }
    }

    /// Returns the close timeout: the shorter of the member's close timeout and the request
    /// timeout, as Kafka's `close` computes it.
    fn close_timeout(&self) -> Duration {
        self.close_timeout.min(self.config.member.request_timeout)
    }

    /// Returns when a closing consumer stops waiting for its commits and its membership.
    fn close_deadline(&self) -> Option<Instant> {
        self.closed_at
            .map(|closed_at| later(closed_at, self.close_timeout()))
    }

    fn close_member(&mut self, now: Instant) {
        self.leaving = true;
        if let Some(member) = self.member.as_mut() {
            // The member waits for the revocation for the close timeout from the time that it
            // closes, so the consumer passes the time of its own close, which the commits
            // before it have used up part of.
            member.close(self.closed_at.unwrap_or(now));
        }
        self.drain_member_events(now);
        self.leaving = false;
    }

    /// Forgets `coordinator` after a request to it failed, when the member still knows it.
    fn coordinator_disconnected(&mut self, coordinator: &Coordinator, cause: &str, now: Instant) {
        if let Some(member) = self.member.as_mut()
            && member.coordinator() == Some(coordinator)
        {
            member.coordinator_disconnected(cause, now);
        }
    }

    /// Fails each commit after its deadline: a commit that retries fails as timed out, and one
    /// that waits for the coordinator fails as retriable. After the close deadline, every
    /// commit that has not ended fails as timed out.
    fn expire_commits(&mut self, now: Instant) {
        let closing = self
            .close_deadline()
            .is_some_and(|deadline| now >= deadline);

        let expired = self
            .commits
            .iter()
            .filter(|commit| commit.outcome.is_none())
            .filter(|commit| {
                closing
                    || (now >= commit.deadline
                        && (commit.kind.retries() || commit.in_flight.is_none()))
            })
            .map(|commit| {
                (
                    commit.handle,
                    closing || commit.kind.retries(),
                    commit.last_error,
                )
            })
            .collect::<Vec<_>>();

        for (handle, retries, last_error) in expired {
            let error = if retries {
                ConsumerError::TimedOut {
                    operation: "commit",
                    last_error,
                }
            } else {
                ConsumerError::RetriableCommitFailed(Some(ErrorCode::CoordinatorNotAvailable))
            };
            self.finish_commit(handle, Err(error.into()), now);
        }
    }

    /// Sends the OffsetCommit request of the first commit that is ready, in the order of the
    /// calls, as Kafka's [`sendOffsetCommitRequest`] does.
    ///
    /// A commit waits while an earlier commit that retries has not ended, also while its
    /// request is in flight, so that a retry never overwrites the offsets of a later commit.
    /// Kafka's `commitSync` blocks until its retries end, so no later commit starts before
    /// then. Commits without retries may follow each other in flight, as Kafka's
    /// `commitAsync` does.
    ///
    /// [`sendOffsetCommitRequest`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1231-L1303
    fn commit_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        loop {
            let earlier_ended = |index: usize| {
                self.commits
                    .iter()
                    .take(index)
                    .all(|commit| commit.outcome.is_some())
            };
            let no_earlier_retries = |index: usize| {
                self.commits
                    .iter()
                    .take(index)
                    .all(|commit| commit.outcome.is_some() || !commit.kind.retries())
            };

            let commit = self
                .commits
                .iter()
                .enumerate()
                .find(|(index, commit)| {
                    commit.outcome.is_none()
                        && commit.in_flight.is_none()
                        && commit.not_before.is_none_or(|not_before| now >= not_before)
                        && no_earlier_retries(*index)
                        && (!commit.offsets.is_empty() || earlier_ended(*index))
                })
                .map(|(_, commit)| commit)?;
            let handle = commit.handle;

            // An empty commit has nothing to send, and completes after the commits before it.
            if commit.offsets.is_empty() {
                self.finish_commit(handle, Ok(()), now);
                continue;
            }

            if let Some(offset) = commit.offsets.values().find(|offset| offset.offset < 0) {
                let error = ConsumerError::NegativeOffset(offset.offset);
                self.finish_commit(handle, Err(error.into()), now);
                continue;
            }

            let generation = match self.generation_of(commit) {
                Ok(generation) => generation,
                Err(error) => {
                    self.finish_commit(handle, Err(error.into()), now);
                    continue;
                }
            };

            let coordinator = self.member.as_ref()?.coordinator()?.clone();

            let group_instance_id = self
                .group_managed()
                .then(|| self.config.member.group_instance_id.clone())
                .flatten();

            let request = commit::offset_commit_request(
                &self.config.member.group_id,
                &generation,
                group_instance_id,
                &commit.offsets,
            );

            let outbound = self.send(
                Destination::Coordinator(coordinator.clone()),
                request.into(),
                Purpose::Commit {
                    handle,
                    coordinator,
                    generation,
                },
                now,
            );

            if let Some(commit) = self.commit_mut(handle) {
                commit.in_flight = Some(outbound.id);
            }
            return Some(outbound);
        }
    }

    /// Returns the generation that `commit` sends: the generation of the call that asked for
    /// it. A commit whose generation ended while it waited fails with `CommitFailed` instead,
    /// so that it does not overwrite a commit of the next owner of a partition. Kafka's commit
    /// cannot wait across a rebalance, because it blocks the `poll` that rebalances.
    fn generation_of(&self, commit: &PendingCommit) -> Result<Generation, ConsumerError> {
        let called = commit.generation.clone()?;
        match self.commit_generation()? {
            current if current == called => Ok(called),
            _ => Err(ConsumerError::CommitFailed),
        }
    }

    fn commit_mut(&mut self, handle: CommitHandle) -> Option<&mut PendingCommit> {
        self.commits
            .iter_mut()
            .find(|commit| commit.handle == handle)
    }

    /// Returns the generation that a commit sends: the stable generation of a group member, or
    /// no generation under a manual assignment.
    ///
    /// Kafka fails a commit at once while a member is not stable: with
    /// `RebalanceInProgressException` during a rebalance, and `CommitFailedException`
    /// otherwise.
    fn commit_generation(&self) -> Result<Generation, ConsumerError> {
        if !self.group_managed() {
            return Ok(Generation::NONE);
        }

        let member = self.member.as_ref().ok_or(ConsumerError::NoGroupId)?;
        match member.generation_if_stable() {
            Some(generation) => Ok(generation.clone()),
            None if matches!(
                member.state(),
                MemberState::PreparingRebalance | MemberState::CompletingRebalance
            ) =>
            {
                Err(ConsumerError::RebalanceInProgress)
            }
            None => Err(ConsumerError::CommitFailed),
        }
    }

    fn on_offset_commit(
        &mut self,
        handle: CommitHandle,
        response: &OffsetCommitResponse,
        sent_generation: &Generation,
        now: Instant,
    ) {
        let offsets = self
            .commit_mut(handle)
            .map(|commit| commit.offsets.clone())
            .unwrap_or_default();

        match self.offset_commit_outcome(response, &offsets, sent_generation, now) {
            Ok(()) => self.finish_commit(handle, Ok(()), now),
            Err(CommitFailure::Retriable(error)) => self.retry_commit(handle, Some(error), now),
            Err(CommitFailure::Fatal(error)) => self.finish_commit(handle, Err(error.into()), now),
        }
    }

    /// Reads an OffsetCommit response as Kafka's [`OffsetCommitResponseHandler`] does, and
    /// applies its errors to the membership.
    ///
    /// [`OffsetCommitResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1305-L1425
    fn offset_commit_outcome(
        &mut self,
        response: &OffsetCommitResponse,
        offsets: &BTreeMap<Partition, OffsetAndMetadata>,
        sent_generation: &Generation,
        now: Instant,
    ) -> Result<(), CommitFailure> {
        let mut unauthorized = BTreeSet::new();

        for topic in response.topics.as_deref().unwrap_or_default() {
            for partition in topic.partitions.as_deref().unwrap_or_default() {
                let error = error_code(partition.error_code);
                if error != ErrorCode::None {
                    let partition = Partition::new(topic.name.clone(), partition.partition_index);
                    warn!(
                        %partition,
                        offset = offsets.get(&partition).map(|offset| offset.offset),
                        retriable = is_retriable(error),
                        ?error,
                        "the offset commit failed for a partition"
                    );
                }

                match error {
                    ErrorCode::None => {}

                    ErrorCode::TopicAuthorizationFailed => {
                        _ = unauthorized.insert(topic.name.clone())
                    }

                    error @ (ErrorCode::GroupAuthorizationFailed
                    | ErrorCode::OffsetMetadataTooLarge
                    | ErrorCode::InvalidCommitOffsetSize) => {
                        return Err(CommitFailure::Fatal(ConsumerError::Response {
                            api: "OffsetCommit",
                            error,
                        }));
                    }

                    error @ (ErrorCode::CoordinatorLoadInProgress
                    | ErrorCode::UnknownTopicOrPartition) => {
                        return Err(CommitFailure::Retriable(error));
                    }

                    error @ (ErrorCode::CoordinatorNotAvailable
                    | ErrorCode::NotCoordinator
                    | ErrorCode::RequestTimedOut) => {
                        self.on_offset_commit_error(error, now);
                        return Err(CommitFailure::Retriable(error));
                    }

                    ErrorCode::FencedInstanceId => {
                        return Err(CommitFailure::Fatal(
                            if self.generation_unchanged(sent_generation) {
                                ConsumerError::FencedInstanceId
                            } else if self.member_is_preparing_rebalance() {
                                ConsumerError::RebalanceInProgress
                            } else {
                                ConsumerError::CommitFailed
                            },
                        ));
                    }

                    error @ ErrorCode::RebalanceInProgress => {
                        self.on_offset_commit_error(error, now);
                        return Err(CommitFailure::Fatal(ConsumerError::RebalanceInProgress));
                    }

                    error @ (ErrorCode::UnknownMemberId | ErrorCode::IllegalGeneration) => {
                        // Kafka keeps the state of a member that left the generation of the
                        // commit and rejoins, and resets the state otherwise.
                        if !self.generation_unchanged(sent_generation)
                            && self.member_is_preparing_rebalance()
                        {
                            return Err(CommitFailure::Fatal(ConsumerError::RebalanceInProgress));
                        }
                        self.on_offset_commit_error(error, now);
                        return Err(CommitFailure::Fatal(ConsumerError::CommitFailed));
                    }

                    error => {
                        return Err(CommitFailure::Fatal(ConsumerError::Response {
                            api: "OffsetCommit",
                            error,
                        }));
                    }
                }
            }
        }

        if unauthorized.is_empty() {
            Ok(())
        } else {
            Err(CommitFailure::Fatal(ConsumerError::TopicAuthorization(
                unauthorized,
            )))
        }
    }

    /// Applies `error` of an OffsetCommit response to the membership.
    fn on_offset_commit_error(&mut self, error: ErrorCode, now: Instant) {
        if let Some(member) = self.member.as_mut() {
            member.on_coordinator_error("OFFSET_COMMIT", error, now);
        }
        self.drain_member_events(now);
    }

    fn generation_unchanged(&self, sent_generation: &Generation) -> bool {
        self.member
            .as_ref()
            .is_none_or(|member| member.generation() == sent_generation)
    }

    fn member_is_preparing_rebalance(&self) -> bool {
        self.member
            .as_ref()
            .is_some_and(|member| member.state() == MemberState::PreparingRebalance)
    }

    /// Retries the commit `handle` after a retriable `error`, or after a failed request for
    /// `None`, when the commit retries and its deadline has not passed. It fails otherwise.
    fn retry_commit(&mut self, handle: CommitHandle, error: Option<ErrorCode>, now: Instant) {
        let delay = self.retry_backoff.clone();
        let Some(commit) = self.commit_mut(handle) else {
            return;
        };

        commit.in_flight = None;
        commit.last_error = error;

        if !commit.kind.retries() {
            let error = ConsumerError::RetriableCommitFailed(error);
            self.finish_commit(handle, Err(error.into()), now);
        } else if now < commit.deadline {
            debug!(%handle, ?error, "the commit retries after a backoff");
            commit.not_before = Some(later(now, delay.delay(commit.attempts)));
            commit.attempts = commit.attempts.saturating_add(1);
        } else {
            let error = ConsumerError::TimedOut {
                operation: "commit",
                last_error: error,
            };
            self.finish_commit(handle, Err(error.into()), now);
        }
    }

    /// Ends the commit `handle` with `result`.
    ///
    /// The consumer reports the outcome, and does what the caller of the commit asked for,
    /// once every earlier commit has ended, so that the outcomes come in the order of the
    /// calls, as Kafka runs its commit callbacks.
    fn finish_commit(&mut self, handle: CommitHandle, result: Result<(), Error>, now: Instant) {
        let Some(commit) = self
            .commits
            .iter_mut()
            .find(|commit| commit.handle == handle && commit.outcome.is_none())
        else {
            return;
        };

        if let Some(id) = commit.in_flight.take()
            && let Some(in_flight) = self.in_flight.remove(&id)
        {
            self.abandoned.push_back((id, in_flight.expires_at));
        }

        if let Err(error) = &result {
            warn!(
                %handle,
                kind = commit.kind.name(),
                %error,
                partitions = commit.offsets.len(),
                offsets = ?offsets_only(&commit.offsets),
                "the commit failed"
            );
        }

        let remembers_fencing = commit.kind.remembers_fencing();
        let is_auto = matches!(commit.kind, CommitKind::Auto);
        let retriable = matches!(
            result,
            Err(Error::Consumer(ConsumerError::RetriableCommitFailed(_)))
        );

        if remembers_fencing
            && matches!(
                result,
                Err(Error::Consumer(ConsumerError::FencedInstanceId))
            )
        {
            self.fenced = true;
        }

        // Kafka retries a retriable auto-commit after the backoff instead of the interval.
        if is_auto && retriable {
            self.auto_commit_at = Some(later(now, self.config.member.retry_backoff));
        }

        commit.outcome = Some(result);
        self.report_ended_commits(now);
    }

    /// Reports each ended commit at the front of the queue, in the order of the calls.
    fn report_ended_commits(&mut self, now: Instant) {
        while let Some(commit) = self.commits.pop_front_if(|commit| commit.outcome.is_some()) {
            let result = commit.outcome.unwrap_or(Ok(()));

            match commit.kind {
                CommitKind::Sync | CommitKind::Async => {
                    self.events.push_back(ConsumerEvent::CommitCompleted {
                        handle: commit.handle,
                        offsets: commit.offsets,
                        result,
                    });
                }

                CommitKind::Auto => {}

                CommitKind::Revocation(events) => self.events.extend(events),

                CommitKind::Close => self.close_member(now),
            }
        }
    }

    /// Fails each lookup of committed offsets after its deadline.
    fn expire_lookups(&mut self, now: Instant) {
        let expired = self
            .lookups
            .iter()
            .filter(|lookup| now >= lookup.deadline)
            .map(|lookup| (lookup.handle, lookup.last_error))
            .collect::<Vec<_>>();

        for (handle, last_error) in expired {
            let error = ConsumerError::TimedOut {
                operation: "committed",
                last_error,
            };
            self.finish_lookup(handle, Err(error.into()));
        }
    }

    /// Sends the OffsetFetch request of the first lookup that is ready.
    fn lookup_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        loop {
            let lookup = self.lookups.iter().find(|lookup| {
                lookup.in_flight.is_none()
                    && lookup.not_before.is_none_or(|not_before| now >= not_before)
            })?;
            let handle = lookup.handle;

            if lookup.partitions.is_empty() {
                self.finish_lookup(handle, Ok(BTreeMap::new()));
                continue;
            }

            let coordinator = self.member.as_ref()?.coordinator()?.clone();
            let request = offset_fetch_request(&self.config.member.group_id, &lookup.partitions);

            let outbound = self.send(
                Destination::Coordinator(coordinator.clone()),
                request.into(),
                Purpose::Lookup {
                    handle,
                    coordinator,
                },
                now,
            );

            if let Some(lookup) = self.lookup_mut(handle) {
                lookup.in_flight = Some(outbound.id);
            }
            return Some(outbound);
        }
    }

    fn lookup_mut(&mut self, handle: CommittedHandle) -> Option<&mut PendingLookup> {
        self.lookups
            .iter_mut()
            .find(|lookup| lookup.handle == handle)
    }

    fn on_lookup(&mut self, handle: CommittedHandle, response: &OffsetFetchResponse, now: Instant) {
        let Some(partitions) = self
            .lookup_mut(handle)
            .map(|lookup| lookup.partitions.clone())
        else {
            return;
        };

        match self.offset_fetch_outcome(response, &partitions, now) {
            OffsetFetchOutcome::Committed(mut committed) => {
                for partition in partitions {
                    _ = committed.entry(partition).or_default();
                }
                self.finish_lookup(handle, Ok(committed));
            }
            OffsetFetchOutcome::Retry(error) => self.retry_lookup(handle, Some(error), now),
            OffsetFetchOutcome::Failed(error) => self.finish_lookup(handle, Err(error)),
        }
    }

    /// Retries the lookup `handle` after the backoff, after a retriable `error`, or after a
    /// failed request for `None`.
    fn retry_lookup(&mut self, handle: CommittedHandle, error: Option<ErrorCode>, now: Instant) {
        let delay = self.retry_backoff.clone();
        if let Some(lookup) = self.lookup_mut(handle) {
            lookup.in_flight = None;
            lookup.last_error = error;
            lookup.not_before = Some(later(now, delay.delay(lookup.attempts)));
            lookup.attempts = lookup.attempts.saturating_add(1);
        }
    }

    fn finish_lookup(
        &mut self,
        handle: CommittedHandle,
        result: Result<BTreeMap<Partition, Option<OffsetAndMetadata>>, Error>,
    ) {
        let Some(index) = self
            .lookups
            .iter()
            .position(|lookup| lookup.handle == handle)
        else {
            return;
        };

        if let Some(id) = self
            .lookups
            .remove(index)
            .and_then(|lookup| lookup.in_flight)
            && let Some(in_flight) = self.in_flight.remove(&id)
        {
            self.abandoned.push_back((id, in_flight.expires_at));
        }

        self.events
            .push_back(ConsumerEvent::Committed { handle, result });
    }

    fn ensure_open(&self) -> Result<(), Error> {
        if self.closed {
            Err(ConsumerError::Closed.into())
        } else {
            Ok(())
        }
    }

    fn assigned_state(
        &self,
        partition: &Partition,
    ) -> Result<&subscription::PartitionState, Error> {
        self.subscriptions
            .state(partition)
            .ok_or_else(|| ConsumerError::NotAssigned(partition.clone()).into())
    }

    fn seek_to_end_of(
        &mut self,
        partitions: impl IntoIterator<Item = Partition>,
        strategy: OffsetResetStrategy,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        let mut partitions = partitions.into_iter().collect::<BTreeSet<_>>();

        if partitions.is_empty() {
            partitions = self.subscriptions.partitions().cloned().collect();
        }

        for partition in &partitions {
            _ = self.assigned_state(partition)?;
        }

        for partition in &partitions {
            info!(%partition, ?strategy, "seeking to an end");
            self.subscriptions.reset(partition, strategy);
        }
        Ok(())
    }

    fn set_paused(
        &mut self,
        partitions: impl IntoIterator<Item = Partition>,
        paused: bool,
    ) -> Result<(), Error> {
        self.ensure_open()?;
        let partitions = partitions.into_iter().collect::<BTreeSet<_>>();

        for partition in &partitions {
            _ = self.assigned_state(partition)?;
        }

        for partition in &partitions {
            if let Some(state) = self.subscriptions.state_mut(partition) {
                state.paused = paused;
            }
        }
        Ok(())
    }

    fn allocate_request_id(&mut self) -> RequestId {
        match self.member.as_mut() {
            Some(member) => member.new_request_id(),
            None => self.request_ids.allocate(),
        }
    }

    /// Keeps the first error of a Metadata response or of a driver until `poll` raises it, as
    /// the member keeps its first fatal error.
    fn raise_other_error(&mut self, error: ConsumerError) {
        if self.other_error.is_none() {
            self.other_error = Some(error.into());
        }
    }

    /// Clears each backoff that has elapsed, and forgets each Metadata request of the member
    /// after its deadline, so that `next_deadline` does not return a time that has passed.
    fn clear_elapsed_backoffs(&mut self, now: Instant) {
        if self
            .offset_fetch_not_before
            .is_some_and(|not_before| now >= not_before)
        {
            self.offset_fetch_not_before = None;
        }

        for backoff in self.node_backoffs.values_mut() {
            if backoff.until.is_some_and(|until| now >= until) {
                backoff.until = None;
            }
        }

        for not_before in self
            .commits
            .iter_mut()
            .map(|commit| &mut commit.not_before)
            .chain(self.lookups.iter_mut().map(|lookup| &mut lookup.not_before))
        {
            if not_before.is_some_and(|not_before| now >= not_before) {
                *not_before = None;
            }
        }
        self.member_metadata
            .retain(|_, (_, deadline)| now < *deadline);
    }

    /// Returns whether the consumer sends nothing to the broker `node_id` at `now`.
    fn node_is_backing_off(&self, node_id: i32, now: Instant) -> bool {
        self.node_backoffs
            .get(&node_id)
            .and_then(|backoff| backoff.until)
            .is_some_and(|until| now < until)
    }

    /// Delays the next request to the broker `node_id` after a request to it failed, with the
    /// exponential backoff of Kafka's `reconnect.backoff.ms` and `reconnect.backoff.max.ms`.
    fn back_off_node(&mut self, node_id: i32, now: Instant) {
        let failures = self
            .node_backoffs
            .get(&node_id)
            .map_or(0, |backoff| backoff.failures);
        let delay = self.reconnect_backoff.delay(failures);
        _ = self.node_backoffs.insert(
            node_id,
            NodeBackoff {
                failures: failures.saturating_add(1),
                until: Some(later(now, delay)),
            },
        );
    }

    fn send(
        &mut self,
        destination: Destination,
        body: Body,
        purpose: Purpose,
        now: Instant,
    ) -> OutboundRequest {
        // The driver times the request out when the consumer does, never sooner.
        let request = OutboundRequest::new(
            self.allocate_request_id(),
            destination,
            body,
            self.config.member.request_timeout,
        );
        _ = self.in_flight.insert(
            request.id,
            InFlight {
                purpose,
                expires_at: request.expires_at(now),
            },
        );
        request
    }

    /// Passes each event of the member on to the application, and follows the partitions that
    /// the member gives up and receives.
    fn drain_member_events(&mut self, now: Instant) {
        while let Some(event) = self
            .member
            .as_mut()
            .and_then(ClassicGroupMember::next_event)
        {
            match event {
                MemberEvent::PartitionsRevoked(revoked) => {
                    self.start_revocation(&revoked);
                    let event = ConsumerEvent::PartitionsRevoked(revoked);
                    let offsets = self.all_consumed_offsets();

                    // Kafka commits what the application consumed before it revokes partitions
                    // in a rebalance, and calls the rebalance listener after the commit.
                    if self.config.enable_auto_commit && !self.leaving && !offsets.is_empty() {
                        // The member waits for the revocation until the rebalance timeout,
                        // `max.poll.interval.ms`, from the same time. The commit expires at
                        // that time too, and the consumer expires commits before the member
                        // steps, so the application sees the revocation before the member
                        // goes on without it.
                        let deadline = later(now, self.config.member.max_poll_interval);
                        _ = self.queue_commit(
                            CommitKind::Revocation(vec![event]),
                            offsets,
                            deadline,
                        );
                    } else {
                        self.push_event(event);
                    }
                }

                MemberEvent::PartitionsLost(lost) => {
                    self.start_revocation(&lost);
                    self.push_event(ConsumerEvent::PartitionsLost(lost));
                }

                MemberEvent::PartitionsAssigned { added, assignment } => {
                    if self.config.enable_auto_commit {
                        self.auto_commit_at = Some(later(now, self.config.auto_commit_interval));
                    }

                    // The consumer keeps the positions of the partitions still to revoke until
                    // the application acknowledges it, so that it can commit them.
                    let owned = assignment
                        .union(&self.revoking)
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    self.subscriptions.assign(&owned);

                    let subscriptions = &self.subscriptions;
                    self.buffer
                        .retain(|partition| subscriptions.is_assigned(partition));

                    self.push_event(ConsumerEvent::PartitionsAssigned { added, assignment });
                }

                MemberEvent::RevocationTimedOut(partitions) => {
                    self.forget_timed_out_revocation(&partitions)
                }

                MemberEvent::CoordinatorLookupFailed(error) => {
                    self.fail_operations_waiting_for_the_coordinator(&error, now)
                }

                // `poll` raises the member's first fatal error.
                MemberEvent::Fatal(error) => _ = self.member_error.get_or_insert(error),
            }
        }

        self.update_suspension();
    }

    /// Raises `event` after each event that waits for the auto-commit before a revocation, so
    /// that the application sees the events in the order of the member's, as Kafka calls its
    /// rebalance listener: a cooperative rebalance revokes partitions before it assigns
    /// others.
    fn push_event(&mut self, event: ConsumerEvent) {
        match self
            .commits
            .iter_mut()
            .rev()
            .find_map(|commit| match &mut commit.kind {
                // A revocation commit that has ended still holds its events until the consumer
                // reports it, after every earlier commit.
                CommitKind::Revocation(events) => Some(events),
                _ => None,
            }) {
            Some(events) => events.push(event),
            None => self.events.push_back(event),
        }
    }

    /// Suspends the fetching and the records of the group's partitions while the member is no
    /// longer in its generation and still holds them, after it was fenced or did not poll in
    /// time. The member's next join gives them up with [`MemberEvent::PartitionsLost`], and
    /// Kafka's `poll` raises that before it fetches again, but here a poll may come first, and
    /// another member may own the partitions already. A manual assignment is never suspended.
    ///
    /// The consumer derives the suspension from the member after each change of the member,
    /// and before each fetch and poll, so nothing else clears it.
    fn update_suspension(&mut self) {
        let lost = self.group_managed()
            && self.member.as_ref().is_some_and(|member| {
                member.generation().partitions_are_lost() && !member.assignment().is_empty()
            });

        if lost != self.subscriptions.is_suspended() {
            debug!(
                suspended = lost,
                "the member's generation changed the suspension of the group's partitions"
            );
            self.subscriptions.set_suspended(lost);
        }
    }

    /// Returns whether an event that the member raised after a revocation waits for the
    /// revocation's commit.
    ///
    /// The events wait until the consumer reports the revocation commit, which it does in the
    /// order of the commits, so they still wait after that commit has ended while an earlier
    /// commit has not.
    fn assignment_held(&self) -> bool {
        self.commits.iter().any(
            |commit| matches!(&commit.kind, CommitKind::Revocation(events) if events.len() > 1),
        )
    }

    /// Returns whether the member waits for the revocation of an unsubscribe or a close before
    /// it leaves.
    fn member_is_leaving(&self) -> bool {
        self.member
            .as_ref()
            .is_some_and(ClassicGroupMember::is_leaving)
    }

    /// Fails each commit and offset lookup that waits for the coordinator with `error`, from
    /// the member's failed coordinator lookup, as Kafka's `ensureCoordinatorReady` throws it to
    /// each call that waits for that coordinator lookup.
    ///
    /// After a FindCoordinator response with an error, Kafka forgets the coordinator lookup
    /// ([`AbstractCoordinator`]), so a later call starts a new one: a commit or offset lookup
    /// that the application starts afterwards waits for the member's next coordinator lookup.
    /// Kafka keeps the error for the next call only when the request could not be sent for a
    /// reason that is not retriable ([`fatalFindCoordinatorException`]), and a
    /// [`RequestFailure`] is always retriable.
    ///
    /// [`AbstractCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L299-L317
    /// [`fatalFindCoordinatorException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L950-L960
    fn fail_operations_waiting_for_the_coordinator(&mut self, error: &Error, now: Instant) {
        let commits = self
            .commits
            .iter()
            .filter(|commit| commit.outcome.is_none() && commit.in_flight.is_none())
            .map(|commit| commit.handle)
            .collect::<Vec<_>>();
        for handle in commits {
            self.finish_commit(handle, Err(error.clone()), now);
        }

        let lookups = self
            .lookups
            .iter()
            .filter(|lookup| lookup.in_flight.is_none())
            .map(|lookup| lookup.handle)
            .collect::<Vec<_>>();
        for handle in lookups {
            self.finish_lookup(handle, Err(error.clone()));
        }
    }

    /// Forgets the partitions of `timed_out` that the consumer still revokes, after the member
    /// went on without the application's acknowledgement. They are no longer the consumer's,
    /// and may be another member's, so the consumer does not commit their positions over the
    /// new owner's progress, and starts afresh on one that the group assigns again.
    fn forget_timed_out_revocation(&mut self, timed_out: &BTreeSet<Partition>) {
        let forgotten = self
            .revoking
            .intersection(timed_out)
            .cloned()
            .collect::<BTreeSet<_>>();
        if forgotten.is_empty() {
            return;
        }

        info!(
            partitions = ?forgotten,
            "forgetting partitions whose revocation the application did not acknowledge in \
             time, so the consumer will not commit them"
        );
        self.subscriptions.forget(&forgotten);
        self.revoking
            .retain(|partition| !forgotten.contains(partition));
        self.buffer
            .retain(|partition| !forgotten.contains(partition));
    }

    /// Returns whether the group owns the consumer's partitions: under a subscription, and
    /// while the member waits for the revocation of an unsubscribe before it leaves. The
    /// consumer then commits in the member's generation, as Kafka's rebalance listener runs
    /// inside `unsubscribe` before the consumer leaves.
    fn group_managed(&self) -> bool {
        self.subscriptions.is_auto_assigned()
            || (*self.subscriptions.subscription_type() == SubscriptionType::None
                && self.member_is_leaving())
    }

    /// Stops fetching and returning the records of `partitions`, which the consumer gives up,
    /// and keeps their positions until the application acknowledges it.
    fn start_revocation(&mut self, partitions: &BTreeSet<Partition>) {
        for partition in partitions {
            if let Some(state) = self.subscriptions.state_mut(partition) {
                state.pending_revocation = true;
                _ = self.revoking.insert(partition.clone());
            }
        }
    }

    /// Returns the first error that the consumer met since the last poll, in the order of the
    /// steps of Kafka's `poll`.
    fn take_deferred_error(&mut self) -> Option<Error> {
        self.member_error
            .take()
            .or_else(|| self.other_error.take())
            .or_else(|| self.take_positions_error())
    }

    /// Returns the error of a failed lookup of a position, which Kafka's
    /// `updateFetchPositions` throws.
    fn take_positions_error(&mut self) -> Option<Error> {
        if let Some(error) = self.positions_error.take() {
            return Some(error);
        }

        let no_offset = self
            .subscriptions
            .states_mut()
            .filter(|(_, state)| state.no_offset)
            .map(|(partition, state)| {
                state.no_offset = false;
                partition.clone()
            })
            .collect::<BTreeSet<_>>();

        if !no_offset.is_empty() {
            return Some(ConsumerError::NoOffsetForPartition(no_offset).into());
        }

        self.reset_error.take()
    }

    /// Returns whether the consumer waits for the coordinator to look up or commit offsets.
    fn coordinator_needed(&self) -> bool {
        let positions =
            !self.closed && self.positions_error.is_none() && self.subscriptions.has_initializing();
        positions || !self.commits.is_empty() || !self.lookups.is_empty()
    }

    /// Fails each request that has had no outcome by the time it expires
    /// ([`OutboundRequest::expires_at`]).
    fn expire_requests(&mut self, now: Instant) {
        let expired = self
            .in_flight
            .iter()
            .filter(|(_, in_flight)| now >= in_flight.expires_at)
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();

        for id in expired {
            if let Some(in_flight) = self.in_flight.remove(&id) {
                self.abandoned.push_back((id, in_flight.expires_at));
                self.on_failure(in_flight.purpose, RequestFailure::TimedOut, now);
            }
        }
    }

    /// Fails each request to a coordinator that the member no longer knows, as Kafka fails the
    /// requests of a coordinator that it marks unknown.
    fn fail_requests_to_a_lost_coordinator(&mut self, now: Instant) {
        let current = self
            .member
            .as_ref()
            .and_then(ClassicGroupMember::coordinator);

        let lost = self
            .in_flight
            .iter()
            .filter(|(_, in_flight)| {
                in_flight
                    .purpose
                    .coordinator()
                    .is_some_and(|coordinator| Some(coordinator) != current)
            })
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();

        for id in lost {
            if let Some(in_flight) = self.in_flight.remove(&id) {
                self.abandoned.push_back((id, in_flight.expires_at));
                self.on_failure(in_flight.purpose, RequestFailure::Disconnected, now);
            }
        }
    }

    fn on_failure(&mut self, purpose: Purpose, failure: RequestFailure, now: Instant) {
        debug!(?failure, ?purpose, "a request failed");

        match purpose {
            Purpose::Metadata(_) => {
                self.metadata_update_needed = true;
                self.metadata_attempted_at = Some(now);
            }

            Purpose::Fetch {
                node_id,
                partitions,
                ..
            } => {
                info!(
                    node_id,
                    partitions = ?partitions.keys().collect::<Vec<_>>(),
                    ?failure,
                    "error sending fetch request to node"
                );
                self.back_off_node(node_id, now);
                self.metadata_update_needed = true;
            }

            Purpose::EndOffsets { node_id, .. } => {
                self.back_off_node(node_id, now);
                self.metadata_update_needed = true;
            }

            Purpose::ResetOffsets {
                node_id,
                partitions,
            } => {
                self.back_off_node(node_id, now);
                self.back_off_resets(partitions.keys(), now);
            }

            Purpose::Commit {
                handle,
                coordinator,
                ..
            } => {
                self.coordinator_disconnected(&coordinator, "the OffsetCommit request failed", now);
                self.retry_commit(handle, None, now);
            }

            Purpose::Lookup {
                handle,
                coordinator,
            } => {
                self.coordinator_disconnected(&coordinator, "the OffsetFetch request failed", now);
                self.retry_lookup(handle, None, now);
            }

            Purpose::CommittedPositions { coordinator, .. } => {
                self.coordinator_disconnected(&coordinator, "the OffsetFetch request failed", now);
                self.drain_member_events(now);
                self.back_off_committed_positions(now);
            }
        }
    }

    /// Returns the topics whose metadata the consumer needs: those of its subscription, of its
    /// partitions, and those that the member needs.
    fn wanted_topics(&self) -> BTreeSet<String> {
        let mut topics = match self.subscriptions.subscription_type() {
            SubscriptionType::Topics(topics) => topics.clone(),
            SubscriptionType::None | SubscriptionType::UserAssigned => BTreeSet::new(),
        };

        topics.extend(
            self.subscriptions
                .partitions()
                .map(|partition| partition.topic.clone()),
        );

        if let Some(member) = self.member.as_ref() {
            topics.extend(member.metadata_topics());
        }

        topics
    }

    /// Updates the metadata from `response` to the request `id` for `requested`.
    fn update_metadata(
        &mut self,
        id: RequestId,
        response: &MetadataResponse,
        requested: &BTreeSet<String>,
        now: Instant,
    ) {
        let wanted = self.wanted_topics();
        self.metadata.retain(&wanted);
        let update = self.metadata.update(id, response, requested);
        // Only a response that sets every wanted topic restarts the periodic refresh, which
        // also asks again for the topic names that the broker refused as invalid. A response
        // to an earlier request than the one that set a topic sets nothing for it.
        if wanted.is_subset(&update.topics_set) {
            self.metadata_refreshed_at = Some(now);
        }
        self.metadata_attempted_at = Some(now);

        // A broker that the cluster no longer has takes its backoff with it.
        let metadata = &self.metadata;
        self.node_backoffs
            .retain(|node_id, _| metadata.knows_broker(*node_id));

        if let Some(member) = self.member.as_mut() {
            member.update_metadata(id, response);
        }

        if !update.unauthorized.is_empty() {
            self.raise_other_error(ConsumerError::TopicAuthorization(update.unauthorized));
        }

        // A topic name that the broker refuses stays refused, so the consumer raises it as
        // Kafka's `poll` does, and asks for it again only at its next periodic refresh.
        self.invalid_topics
            .retain(|topic| wanted.contains(topic) && !update.topics_set.contains(topic));
        if !update.invalid.is_empty() {
            warn!(topics = ?update.invalid, "the metadata refused invalid topic names");
            self.invalid_topics.extend(update.invalid.iter().cloned());
            self.raise_other_error(ConsumerError::InvalidTopics(update.invalid));
        }

        if self.missing_topics(&wanted) {
            self.metadata_update_needed = true;
        }
    }

    /// Asks for fresh metadata for the leader of `partition`, unless the broker refused its
    /// topic as invalid: the consumer asks for that topic again only at its periodic refresh.
    fn leader_needed(&mut self, partition: &Partition) {
        if !self.invalid_topics.contains(&partition.topic) {
            self.metadata_update_needed = true;
        }
    }

    /// Returns whether the metadata lacks a topic of `wanted` that the broker did not refuse
    /// as invalid.
    fn missing_topics(&self, wanted: &BTreeSet<String>) -> bool {
        wanted.iter().any(|topic| {
            !self.metadata.contains_topic(topic) && !self.invalid_topics.contains(topic)
        })
    }

    /// Returns the earliest time of the next Metadata request: `retry.backoff.ms` after the
    /// last attempt, as Kafka's `Metadata.timeToAllowUpdate` allows.
    fn metadata_allowed_at(&self) -> Option<Instant> {
        self.metadata_attempted_at
            .map(|attempted| later(attempted, self.config.member.retry_backoff))
    }

    /// Sends a Metadata request when the consumer needs metadata that it does not have, or
    /// when its metadata is older than `metadata.max.age.ms`.
    fn metadata_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        if self
            .in_flight
            .values()
            .any(|in_flight| matches!(in_flight.purpose, Purpose::Metadata(_)))
            || self
                .metadata_allowed_at()
                .is_some_and(|allowed| now < allowed)
        {
            return None;
        }

        let wanted = self.wanted_topics();
        if wanted.is_empty() {
            return None;
        }

        let expired = self.metadata_refreshed_at.is_none_or(|refreshed| {
            refreshed
                .checked_add(self.config.metadata_max_age)
                .is_none_or(|expiry| now >= expiry)
        });

        if !self.metadata_update_needed && !expired && !self.missing_topics(&wanted) {
            return None;
        }

        self.metadata_update_needed = false;

        // An update before the periodic refresh leaves out each topic name that the broker
        // refused as invalid, and only the periodic refresh asks for it again.
        let requested = if expired {
            wanted
        } else {
            wanted
                .difference(&self.invalid_topics)
                .cloned()
                .collect::<BTreeSet<_>>()
        };
        if requested.is_empty() {
            return None;
        }

        let request = MetadataRequest::default()
            .topics(Some(
                requested
                    .iter()
                    .cloned()
                    .map(|topic| {
                        MetadataRequestTopic::default()
                            .topic_id(Some(NULL_TOPIC_ID))
                            .name(Some(topic))
                    })
                    .collect(),
            ))
            .allow_auto_topic_creation(Some(self.config.member.allow_auto_create_topics))
            .include_cluster_authorized_operations(Some(false))
            .include_topic_authorized_operations(Some(false));

        Some(self.send(
            Destination::AnyBroker,
            request.into(),
            Purpose::Metadata(requested),
            now,
        ))
    }

    /// Resets each partition that waits for its committed offset when the consumer has no
    /// group, as Kafka's `resetInitializingPositions` does when it has no coordinator.
    fn reset_without_committed_offsets(&mut self) {
        if self.member.is_none() {
            for partition in self.subscriptions.initializing() {
                self.reset_to_default(&partition);
            }
        }
    }

    /// Resets `partition` by `auto.offset.reset`, or marks it for `poll` to raise
    /// [`ConsumerError::NoOffsetForPartition`] when that is `none`.
    fn reset_to_default(&mut self, partition: &Partition) {
        match self.subscriptions.default_reset() {
            Some(strategy) => self.subscriptions.reset(partition, strategy),
            None => {
                if let Some(state) = self.subscriptions.state_mut(partition) {
                    state.no_offset = true;
                }
            }
        }
    }

    /// Looks up the committed offset of each partition that waits for one, as Kafka's
    /// [`initWithCommittedOffsetsIfNeeded`] does.
    ///
    /// [`initWithCommittedOffsetsIfNeeded`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L904-L914
    fn committed_positions_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        if self.positions_error.is_some()
            || self
                .offset_fetch_not_before
                .is_some_and(|not_before| now < not_before)
            || self
                .in_flight
                .values()
                .any(|in_flight| matches!(in_flight.purpose, Purpose::CommittedPositions { .. }))
        {
            return None;
        }

        let partitions = self.subscriptions.initializing();
        if partitions.is_empty() {
            return None;
        }

        let member = self.member.as_ref()?;
        let coordinator = member.coordinator()?.clone();
        let generation_id = member.generation().generation_id;
        let request = offset_fetch_request(&self.config.member.group_id, &partitions);

        Some(self.send(
            Destination::Coordinator(coordinator.clone()),
            request.into(),
            Purpose::CommittedPositions {
                coordinator,
                partitions,
                generation_id,
            },
            now,
        ))
    }

    fn on_committed_positions(
        &mut self,
        response: &OffsetFetchResponse,
        partitions: &BTreeSet<Partition>,
        generation_id: i32,
        now: Instant,
    ) {
        match self.offset_fetch_outcome(response, partitions, now) {
            OffsetFetchOutcome::Committed(committed) => {
                self.offset_fetch_attempts = 0;

                // Kafka reuses a pending lookup only in the generation that sent it, so the
                // consumer looks up the offsets again after a rebalance.
                if self
                    .member
                    .as_ref()
                    .is_some_and(|member| member.generation().generation_id != generation_id)
                {
                    debug!("ignoring committed offsets of an earlier generation");
                    return;
                }

                for partition in partitions {
                    let initializing = self
                        .subscriptions
                        .state(partition)
                        .is_some_and(|state| state.fetch_state == FetchState::Initializing);

                    if !initializing {
                        continue;
                    }

                    match committed.get(partition).cloned().flatten() {
                        Some(committed) => {
                            info!(%partition, offset = committed.offset, "setting the position to the committed offset");
                            self.subscriptions.seek(
                                partition,
                                FetchPosition {
                                    offset: committed.offset,
                                    offset_epoch: committed.leader_epoch,
                                },
                            );
                        }
                        None => self.reset_to_default(partition),
                    }
                }
            }

            OffsetFetchOutcome::Retry(_) => self.back_off_committed_positions(now),

            OffsetFetchOutcome::Failed(error) => {
                warn!(%error, ?partitions, "the lookup of committed offsets failed");
                self.positions_error = Some(error);
            }
        }
    }

    fn back_off_committed_positions(&mut self, now: Instant) {
        let delay = self.retry_backoff.delay(self.offset_fetch_attempts);
        self.offset_fetch_attempts = self.offset_fetch_attempts.saturating_add(1);
        self.offset_fetch_not_before = Some(later(now, delay));
    }

    /// Reads an OffsetFetch response as Kafka's [`OffsetFetchResponseHandler`] does, and applies
    /// its coordinator errors to the membership.
    ///
    /// [`OffsetFetchResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1449-L1527
    fn offset_fetch_outcome(
        &mut self,
        response: &OffsetFetchResponse,
        requested: &BTreeSet<Partition>,
        now: Instant,
    ) -> OffsetFetchOutcome {
        let group_id = self.config.member.group_id.as_str();

        // A response of version 8 or later answers in its results by group, and an earlier one
        // in its top-level fields. When a later response has no result for the consumer's
        // group, also when it has no groups at all, Kafka's lookup fails with a
        // `NullPointerException` on the missing group's error ([`OffsetFetchResponse`],
        // [`ConsumerCoordinator`]), and the consumer fails it with `GroupMissingFromResponse`.
        //
        // [`OffsetFetchResponse`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/OffsetFetchResponse.java#L319-L324
        // [`ConsumerCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1456-L1458
        let group = match response.groups.as_deref() {
            Some(groups) => match groups.iter().find(|group| group.group_id == group_id) {
                Some(group) => Some(group),
                None => {
                    warn!(
                        group_id,
                        "the OffsetFetch response has no result for the group"
                    );
                    return OffsetFetchOutcome::Failed(
                        ConsumerError::GroupMissingFromResponse(group_id.to_owned()).into(),
                    );
                }
            },
            None => None,
        };

        let group_error = error_code(match group {
            Some(group) => group.error_code,
            None => response.error_code.unwrap_or_default(),
        });

        match group_error {
            ErrorCode::None => {}

            error @ (ErrorCode::CoordinatorNotAvailable | ErrorCode::NotCoordinator) => {
                if let Some(member) = self.member.as_mut() {
                    member.on_coordinator_error("OFFSET_FETCH", error, now);
                }
                self.drain_member_events(now);
                return OffsetFetchOutcome::Retry(error);
            }

            error if is_retriable(error) => return OffsetFetchOutcome::Retry(error),

            error => {
                return OffsetFetchOutcome::Failed(
                    ConsumerError::Response {
                        api: "OffsetFetch",
                        error,
                    }
                    .into(),
                );
            }
        }

        // Only the partitions that the request asked for count, so the consumer looks each one
        // up by its borrowed name before it copies anything of it.
        let mut requested_by_topic = BTreeMap::<&str, BTreeSet<i32>>::new();
        for partition in requested {
            _ = requested_by_topic
                .entry(partition.topic.as_str())
                .or_default()
                .insert(partition.index);
        }
        let was_requested = |topic: &str, index: i32| {
            requested_by_topic
                .get(topic)
                .is_some_and(|indexes| indexes.contains(&index))
        };

        let partitions = match group {
            Some(group) => group
                .topics
                .as_deref()
                .unwrap_or_default()
                .iter()
                .flat_map(|topic| {
                    topic
                        .partitions
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .filter(|partition| was_requested(&topic.name, partition.partition_index))
                        .map(|partition| FetchedOffset {
                            topic: &topic.name,
                            index: partition.partition_index,
                            error: partition.error_code,
                            offset: partition.committed_offset,
                            leader_epoch: Some(partition.committed_leader_epoch),
                            metadata: partition.metadata.as_deref(),
                        })
                })
                .collect::<Vec<_>>(),
            None => response
                .topics
                .as_deref()
                .unwrap_or_default()
                .iter()
                .flat_map(|topic| {
                    topic
                        .partitions
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .filter(|partition| was_requested(&topic.name, partition.partition_index))
                        .map(|partition| FetchedOffset {
                            topic: &topic.name,
                            index: partition.partition_index,
                            error: partition.error_code,
                            offset: partition.committed_offset,
                            leader_epoch: partition.committed_leader_epoch,
                            metadata: partition.metadata.as_deref(),
                        })
                })
                .collect::<Vec<_>>(),
        };

        let mut committed = BTreeMap::new();
        let mut unauthorized = BTreeSet::new();
        let mut unstable = BTreeSet::new();

        for fetched in partitions {
            let partition = Partition::new(fetched.topic, fetched.index);

            match error_code(fetched.error) {
                ErrorCode::None => {
                    let offset = (fetched.offset >= 0).then(|| OffsetAndMetadata {
                        offset: fetched.offset,
                        leader_epoch: fetched.leader_epoch.filter(|epoch| *epoch >= 0),
                        metadata: fetched.metadata.unwrap_or_default().to_owned(),
                    });
                    _ = committed.insert(partition, offset);
                }

                ErrorCode::UnknownTopicOrPartition => {
                    return OffsetFetchOutcome::Failed(
                        ConsumerError::UnknownTopicOrPartition(partition).into(),
                    );
                }

                ErrorCode::TopicAuthorizationFailed => _ = unauthorized.insert(partition.topic),

                ErrorCode::UnstableOffsetCommit => _ = unstable.insert(partition),

                error => {
                    return OffsetFetchOutcome::Failed(
                        ConsumerError::PartitionResponse {
                            api: "OffsetFetch",
                            partition,
                            error,
                        }
                        .into(),
                    );
                }
            }
        }

        if !unauthorized.is_empty() {
            OffsetFetchOutcome::Failed(ConsumerError::TopicAuthorization(unauthorized).into())
        } else if !unstable.is_empty() {
            info!(
                partitions = ?unstable,
                "some partitions have unstable offsets, which the consumer looks up again"
            );
            OffsetFetchOutcome::Retry(ErrorCode::UnstableOffsetCommit)
        } else {
            OffsetFetchOutcome::Committed(committed)
        }
    }

    /// Sends a ListOffsets request to the leader of the partitions that wait for a reset, as
    /// Kafka's [`resetPositionsIfNeeded`] does.
    ///
    /// [`resetPositionsIfNeeded`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcher.java#L103-L110
    fn reset_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        let needing = self.subscriptions.needing_reset(now);
        let group = self.first_leader_group(needing.clone().into_iter(), now);

        // A partition whose leader the consumer does not know, or backs off from, waits for
        // fresh metadata or for the end of the backoff, which have deadlines of their own.
        for partition in needing.keys() {
            let leader_is_ready = self
                .metadata
                .leader(partition)
                .is_some_and(|leader| !self.node_is_backing_off(leader.node_id, now));
            if !leader_is_ready && let Some(state) = self.subscriptions.state_mut(partition) {
                state.next_retry = None;
            }
        }

        let (leader, partitions) = group?;

        let request = self.list_offsets_request(
            &leader,
            partitions
                .iter()
                .map(|(partition, strategy)| (partition, strategy.timestamp())),
        );
        let reset = partitions.keys().cloned().collect::<Vec<_>>();
        let request = self.send(
            broker(&leader),
            request.into(),
            Purpose::ResetOffsets {
                node_id: leader.node_id,
                partitions,
            },
            now,
        );

        // Kafka sends one reset of a partition at a time: the next waits for the response, or
        // until the request expires.
        let retry = request.expires_at(now);
        for partition in &reset {
            if let Some(state) = self.subscriptions.state_mut(partition) {
                state.next_retry = Some(retry);
            }
        }

        Some(request)
    }

    fn on_reset_offsets(
        &mut self,
        response: &ListOffsetsResponse,
        requested: &BTreeMap<Partition, OffsetResetStrategy>,
        now: Instant,
    ) {
        let offsets = list_offsets(response)
            .filter(|(partition, ..)| requested.contains_key(partition))
            .collect::<Vec<_>>();

        let unauthorized = offsets
            .iter()
            .filter(|(_, error, _)| *error == ErrorCode::TopicAuthorizationFailed)
            .map(|(partition, ..)| partition.topic.clone())
            .collect::<BTreeSet<_>>();

        // Kafka fails the whole response for an authorization error, and applies none of its
        // offsets.
        if !unauthorized.is_empty() {
            self.reset_error = Some(ConsumerError::TopicAuthorization(unauthorized).into());
            self.back_off_resets(requested.keys(), now);
            return;
        }

        for (partition, error, offset) in offsets {
            match error {
                ErrorCode::None => match offset {
                    Some(offset) if offset != -1 => {
                        self.complete_reset(&partition, requested, offset)
                    }
                    _ => debug!(%partition, "the reset found no offset"),
                },

                ErrorCode::UnsupportedForMessageFormat => {
                    debug!(%partition, "the broker cannot list the offsets of the partition");
                }

                error => {
                    debug!(%partition, ?error, "the reset failed, and the consumer retries it");
                    self.back_off_resets([&partition], now);
                }
            }
        }
    }

    /// Moves `partition` to `offset`, unless the application moved it, or asked for another
    /// reset, since the request, as Kafka's [`maybeSeekUnvalidated`] does.
    ///
    /// [`maybeSeekUnvalidated`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/SubscriptionState.java#L398-L410
    fn complete_reset(
        &mut self,
        partition: &Partition,
        requested: &BTreeMap<Partition, OffsetResetStrategy>,
        offset: i64,
    ) {
        let still_wanted = self.subscriptions.state(partition).is_some_and(|state| {
            state.fetch_state == FetchState::AwaitReset
                && state.reset_strategy.as_ref() == requested.get(partition)
        });

        if still_wanted {
            info!(%partition, offset, "resetting the position");
            self.subscriptions.seek(
                partition,
                FetchPosition {
                    offset,
                    offset_epoch: None,
                },
            );
        } else {
            debug!(%partition, "ignoring a reset that the application has replaced");
        }
    }

    fn back_off_resets<'a>(
        &mut self,
        partitions: impl IntoIterator<Item = &'a Partition>,
        now: Instant,
    ) {
        let retry = later(now, self.config.member.retry_backoff);
        for partition in partitions {
            if let Some(state) = self.subscriptions.state_mut(partition) {
                state.next_retry = Some(retry);
            }
        }
        self.metadata_update_needed = true;
    }

    /// Sends a ListOffsets request for the end offsets that [`ClassicConsumer::current_lag`]
    /// asked for, without retries, as Kafka sends it with a zero timer.
    fn end_offsets_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        let wanted = std::mem::take(&mut self.end_offsets_wanted)
            .into_iter()
            .filter(|partition| self.subscriptions.is_assigned(partition))
            .map(|partition| (partition, ()))
            .collect::<Vec<_>>();

        let group = self.first_leader_group(wanted.iter().cloned(), now);

        // The consumer asks for the end offsets of the other leaders at its next step, and of a
        // partition without a known leader once the metadata that it asked for names one.
        self.end_offsets_wanted
            .extend(
                wanted
                    .into_iter()
                    .map(|(partition, ())| partition)
                    .filter(|partition| {
                        group
                            .as_ref()
                            .is_none_or(|(_, sent)| !sent.contains_key(partition))
                    }),
            );

        let (leader, partitions) = group?;
        let partitions = partitions.into_keys().collect::<BTreeSet<_>>();

        let request = self.list_offsets_request(
            &leader,
            partitions
                .iter()
                .map(|partition| (partition, OffsetResetStrategy::Latest.timestamp())),
        );

        Some(self.send(
            broker(&leader),
            request.into(),
            Purpose::EndOffsets {
                node_id: leader.node_id,
                partitions,
            },
            now,
        ))
    }

    fn on_end_offsets(&mut self, response: &ListOffsetsResponse, requested: &BTreeSet<Partition>) {
        for (partition, error, offset) in list_offsets(response) {
            if let (true, ErrorCode::None, Some(offset)) =
                (requested.contains(&partition), error, offset)
                && offset >= 0
            {
                self.subscriptions.update_end_offset(
                    &partition,
                    offset,
                    self.config.isolation_level,
                );
            }
        }
    }

    /// Groups `partitions` by their leader, and returns the group of the first leader that the
    /// consumer does not back off from at `now`. The consumer asks for fresh metadata when it
    /// does not know the leader of a partition.
    fn first_leader_group<T>(
        &mut self,
        partitions: impl Iterator<Item = (Partition, T)>,
        now: Instant,
    ) -> Option<(Leader, BTreeMap<Partition, T>)> {
        let mut group: Option<(Leader, BTreeMap<Partition, T>)> = None;

        for (partition, value) in partitions {
            let Some(leader) = self.metadata.leader(&partition) else {
                self.leader_needed(&partition);
                continue;
            };

            if self.node_is_backing_off(leader.node_id, now) {
                continue;
            }

            match group.as_mut() {
                None => group = Some((leader, BTreeMap::from([(partition, value)]))),
                Some((first, partitions)) if first.node_id == leader.node_id => {
                    _ = partitions.insert(partition, value);
                }
                Some(_) => {}
            }
        }

        group
    }

    fn list_offsets_request<'a>(
        &self,
        leader: &Leader,
        partitions: impl Iterator<Item = (&'a Partition, i64)>,
    ) -> ListOffsetsRequest {
        let mut topics = BTreeMap::<&str, Vec<ListOffsetsPartition>>::new();
        for (partition, timestamp) in partitions {
            let current_leader_epoch = self
                .metadata
                .leader(partition)
                .filter(|current| current.node_id == leader.node_id)
                .and_then(|current| current.epoch)
                .unwrap_or(-1);

            topics.entry(&partition.topic).or_default().push(
                ListOffsetsPartition::default()
                    .partition_index(partition.index)
                    .current_leader_epoch(Some(current_leader_epoch))
                    .timestamp(timestamp)
                    .max_num_offsets(Some(1)),
            );
        }

        ListOffsetsRequest::default()
            .replica_id(CONSUMER_REPLICA_ID)
            .isolation_level(Some(self.config.isolation_level.into()))
            .topics(Some(
                topics
                    .into_iter()
                    .map(|(topic, partitions)| {
                        ListOffsetsTopic::default()
                            .name(topic.into())
                            .partitions(Some(partitions))
                    })
                    .collect(),
            ))
    }

    /// Sends a Fetch request to the leader of the first partitions that the consumer can fetch,
    /// as Kafka's [`prepareFetchRequests`] does, with at most one fetch in flight to each
    /// broker.
    ///
    /// The consumer fetches without a fetch session, and asks for every partition in each
    /// request.
    ///
    /// [`prepareFetchRequests`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L407-L461
    fn fetch_step(&mut self, now: Instant) -> Option<OutboundRequest> {
        let busy = self
            .in_flight
            .values()
            .filter_map(|in_flight| match &in_flight.purpose {
                Purpose::Fetch { node_id, .. } => Some(*node_id),
                _ => None,
            })
            .collect::<BTreeSet<_>>();

        let candidates = self
            .subscriptions
            .partitions()
            .filter(|partition| {
                self.subscriptions.is_fetchable(partition) && !self.buffer.has_data_for(partition)
            })
            .filter_map(|partition| {
                self.subscriptions
                    .position(partition)
                    .map(|position| (partition.clone(), position.offset))
            })
            .collect::<Vec<_>>();

        let mut leader_of_request: Option<Leader> = None;
        let mut partitions = Vec::new();

        for (partition, offset) in candidates {
            let Some(leader) = self.metadata.leader(&partition) else {
                self.leader_needed(&partition);
                continue;
            };

            if busy.contains(&leader.node_id) || self.node_is_backing_off(leader.node_id, now) {
                continue;
            }

            match leader_of_request.as_ref() {
                None => leader_of_request = Some(leader.clone()),
                Some(first) if first.node_id != leader.node_id => continue,
                Some(_) => {}
            }

            partitions.push((partition, offset, leader.epoch));
        }

        let leader = leader_of_request?;

        let mut topics = Vec::<FetchTopic>::new();
        let mut topic_indexes = BTreeMap::<&str, usize>::new();
        let mut topic_ids = BTreeMap::new();
        let mut has_topic_without_id = false;

        for (partition, offset, epoch) in &partitions {
            let fetch_partition = FetchPartition::default()
                .partition(partition.index)
                .current_leader_epoch(Some(epoch.unwrap_or(-1)))
                .fetch_offset(*offset)
                .last_fetched_epoch(Some(-1))
                .log_start_offset(Some(-1))
                .partition_max_bytes(self.config.max_partition_fetch_bytes);

            match topic_indexes
                .get(partition.topic.as_str())
                .and_then(|index| topics.get_mut(*index))
            {
                Some(topic) => topic
                    .partitions
                    .get_or_insert_with(Vec::new)
                    .push(fetch_partition),
                None => {
                    let topic_id = self.metadata.topic_id(&partition.topic);
                    has_topic_without_id |= topic_id == NULL_TOPIC_ID;
                    _ = topic_ids.insert(topic_id, partition.topic.clone());
                    _ = topic_indexes.insert(partition.topic.as_str(), topics.len());
                    topics.push(
                        FetchTopic::default()
                            .topic(Some(partition.topic.clone()))
                            .topic_id(Some(topic_id))
                            .partitions(Some(vec![fetch_partition])),
                    );
                }
            }
        }

        // Kafka writes the tagged `ReplicaState` of version 15 and later only when it differs
        // from its default, and a consumer's replica id and epoch are the defaults, so the
        // request leaves the field out.
        let request = FetchRequest::default()
            .replica_id(Some(CONSUMER_REPLICA_ID))
            .max_wait_ms(duration_millis(self.config.fetch_max_wait))
            .min_bytes(self.config.fetch_min_bytes)
            .max_bytes(Some(self.config.fetch_max_bytes))
            .isolation_level(Some(self.config.isolation_level.into()))
            .session_id(Some(SESSIONLESS_ID))
            .session_epoch(Some(SESSIONLESS_EPOCH))
            .topics(Some(topics))
            .forgotten_topics_data(Some(Vec::new()))
            .rack_id(Some(self.config.client_rack.clone()));

        debug!(node_id = leader.node_id, ?partitions, "fetching");

        let mut outbound = self.send(
            broker(&leader),
            request.into(),
            Purpose::Fetch {
                node_id: leader.node_id,
                partitions: partitions
                    .into_iter()
                    .map(|(partition, offset, _)| (partition, offset))
                    .collect(),
                topic_ids,
            },
            now,
        );

        // Kafka names topics by id from version 13 of Fetch, so it sends a request that names a
        // topic without an id at version 12 at most.
        if has_topic_without_id {
            outbound.max_version = Some(12);
        }

        Some(outbound)
    }

    /// Buffers the data of each partition that the request asked for, as Kafka's
    /// [`handleFetchSuccess`] does. The consumer reads the data, and its errors, when the
    /// application polls.
    ///
    /// [`handleFetchSuccess`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L147-L241
    fn on_fetch(
        &mut self,
        node_id: i32,
        response: FetchResponse,
        requested: &BTreeMap<Partition, i64>,
        topic_ids: &BTreeMap<[u8; 16], String>,
        now: Instant,
    ) {
        let error = error_code(response.error_code.unwrap_or_default());
        if error != ErrorCode::None {
            // A fetch without a session meets a session error only from a broker that
            // misbehaves, and Kafka drops the response of every session error.
            warn!(
                node_id,
                ?error,
                "dropping a fetch response with a top-level error"
            );
            if error == ErrorCode::FetchSessionTopicIdError {
                self.metadata_update_needed = true;
            }
            return;
        }

        // A broker that throttles the consumer answers without partitions, which Kafka's
        // `FetchSessionHandler` drops as no error.
        let throttle_time_ms = response.throttle_time_ms.unwrap_or_default();
        if throttle_time_ms > 0
            && response
                .responses
                .as_deref()
                .is_none_or(|responses| responses.is_empty())
        {
            debug!(node_id, throttle_time_ms, "the broker throttled the fetch");
            return;
        }

        // A fetch without a session is a full fetch, whose response holds exactly the
        // partitions that it asked for. Kafka's `FetchSessionHandler` discards a response with
        // an extra or a missing partition as a whole, so the consumer buffers nothing of one.
        // The consumer buffers the partitions in the order of the response, as Kafka does. It
        // checks each entry by its borrowed name before it copies anything, and stops at the
        // first entry that the request did not ask for, so that a response of many such
        // entries costs no memory, and the log names none of the broker's topic names.
        let mut requested_by_topic = BTreeMap::<&str, BTreeSet<i32>>::new();
        for partition in requested.keys() {
            _ = requested_by_topic
                .entry(partition.topic.as_str())
                .or_default()
                .insert(partition.index);
        }

        let mut fetched = Vec::new();
        let mut seen = BTreeSet::new();
        let mut unexpected = None;

        'topics: for topic in response.responses.unwrap_or_default() {
            let name = topic
                .topic
                .filter(|name| !name.is_empty())
                .or_else(|| topic.topic_id.and_then(|id| topic_ids.get(&id).cloned()));

            for data in topic.partitions.unwrap_or_default() {
                let index = data.partition_index;
                let asked_for = name.as_deref().is_some_and(|name| {
                    requested_by_topic
                        .get(name)
                        .is_some_and(|indexes| indexes.contains(&index))
                });

                let Some(name) = name.as_deref().filter(|_| asked_for) else {
                    unexpected = Some(format!(
                        "partition {index} of a topic that the request did not ask for"
                    ));
                    break 'topics;
                };

                let partition = Partition::new(name, index);
                if !seen.insert(partition.clone()) {
                    unexpected = Some(format!("{partition} more than once"));
                    break 'topics;
                }
                fetched.push((partition, data));
            }
        }

        let missing = requested
            .keys()
            .filter(|partition| !seen.contains(*partition))
            .count();

        if unexpected.is_some() || missing > 0 {
            // The consumer backs off from the broker, so that one that keeps sending such
            // responses does not get the same fetch again at once.
            self.back_off_node(node_id, now);
            warn!(
                node_id,
                unexpected = unexpected.as_deref().unwrap_or("none"),
                missing,
                requested = requested.len(),
                "dropping a full fetch response whose partitions differ from those of the request"
            );
            return;
        }

        for (partition, data) in fetched {
            let fetch_offset = requested.get(&partition).copied().unwrap_or_default();
            if self.subscriptions.is_assigned(&partition) {
                self.buffer.add(CompletedFetch::new(
                    partition,
                    fetch_offset,
                    data,
                    self.config.isolation_level,
                    self.config.check_crcs,
                    self.config.max_decoded_batch_bytes(),
                ));
            }
        }
    }
}

/// Returns the offset of each partition of `offsets`, without the metadata, which the
/// application chooses, for a log line.
fn offsets_only(offsets: &BTreeMap<Partition, OffsetAndMetadata>) -> BTreeMap<&Partition, i64> {
    offsets
        .iter()
        .map(|(partition, offset)| (partition, offset.offset))
        .collect()
}

/// Returns the destination of a request to `leader`.
fn broker(leader: &Leader) -> Destination {
    Destination::Broker {
        node_id: leader.node_id,
        host: leader.broker.host.clone(),
        port: leader.broker.port,
    }
}

/// Returns an OffsetFetch request for the committed offsets of `partitions` in `group_id`, which
/// asks for stable offsets, as Kafka's consumer always does.
fn offset_fetch_request(group_id: &str, partitions: &BTreeSet<Partition>) -> OffsetFetchRequest {
    let mut by_topic = BTreeMap::<&str, Vec<i32>>::new();
    for partition in partitions {
        by_topic
            .entry(partition.topic.as_str())
            .or_default()
            .push(partition.index);
    }

    OffsetFetchRequest::default()
        .group_id(Some(group_id.into()))
        .topics(Some(
            by_topic
                .iter()
                .map(|(topic, indexes)| {
                    OffsetFetchRequestTopic::default()
                        .name((*topic).into())
                        .partition_indexes(Some(indexes.clone()))
                })
                .collect(),
        ))
        .groups(Some(vec![
            OffsetFetchRequestGroup::default()
                .group_id(group_id.into())
                .member_id(None)
                .member_epoch(Some(-1))
                .topics(Some(
                    by_topic
                        .iter()
                        .map(|(topic, indexes)| {
                            OffsetFetchRequestTopics::default()
                                .name((*topic).into())
                                .partition_indexes(Some(indexes.clone()))
                        })
                        .collect(),
                )),
        ]))
        .require_stable(Some(true))
}

/// Returns each partition of a ListOffsets response, with its error and its offset. A version
/// 0 response holds its offset in `old_style_offsets`.
fn list_offsets(
    response: &ListOffsetsResponse,
) -> impl Iterator<Item = (Partition, ErrorCode, Option<i64>)> + '_ {
    response
        .topics
        .as_deref()
        .unwrap_or_default()
        .iter()
        .flat_map(|topic| {
            topic
                .partitions
                .as_deref()
                .unwrap_or_default()
                .iter()
                .map(|partition| {
                    let offset = partition.offset.or_else(|| {
                        partition
                            .old_style_offsets
                            .as_deref()
                            .and_then(|offsets| offsets.first().copied())
                    });

                    (
                        Partition::new(topic.name.clone(), partition.partition_index),
                        error_code(partition.error_code),
                        offset,
                    )
                })
        })
}

/// Returns the time `by` after `now`.
///
/// `ConsumerConfig` limits each duration to `i32::MAX` milliseconds, so the sum overflows only
/// for an `Instant` that the platform cannot reach. The fallback to `now` keeps the consumer
/// from panicking in that case.
fn later(now: Instant, by: Duration) -> Instant {
    now.checked_add(by).unwrap_or(now)
}

/// Returns the time `timeout` after `now`, for a timeout that the application passes, or an
/// error when that time is too far to compute.
fn deadline(now: Instant, timeout: Duration) -> Result<Instant, ConsumerError> {
    now.checked_add(timeout)
        .ok_or(ConsumerError::TimeoutTooLong(timeout))
}

/// Returns `duration` in milliseconds. `ConsumerConfig` checks that it fits.
fn duration_millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

/// Returns the error of `code`, and [`ErrorCode::UnknownServerError`] for a code that Kafka
/// does not define, as Kafka's `Errors.forCode` does.
fn error_code(code: i16) -> ErrorCode {
    ErrorCode::try_from(code).unwrap_or(ErrorCode::UnknownServerError)
}

/// Returns whether Kafka's exception for `error` is a `RetriableException`.
fn is_retriable(error: ErrorCode) -> bool {
    matches!(
        error,
        ErrorCode::CorruptMessage
            | ErrorCode::UnknownTopicOrPartition
            | ErrorCode::LeaderNotAvailable
            | ErrorCode::NotLeaderOrFollower
            | ErrorCode::RequestTimedOut
            | ErrorCode::NetworkException
            | ErrorCode::CoordinatorLoadInProgress
            | ErrorCode::CoordinatorNotAvailable
            | ErrorCode::NotCoordinator
            | ErrorCode::NotEnoughReplicas
            | ErrorCode::NotEnoughReplicasAfterAppend
            | ErrorCode::KafkaStorageError
            | ErrorCode::FetchSessionIdNotFound
            | ErrorCode::InvalidFetchSessionEpoch
            | ErrorCode::ListenerNotFound
            | ErrorCode::FencedLeaderEpoch
            | ErrorCode::UnknownLeaderEpoch
            | ErrorCode::OffsetNotAvailable
            | ErrorCode::PreferredLeaderNotAvailable
            | ErrorCode::EligibleLeadersNotAvailable
            | ErrorCode::ElectionNotNeeded
            | ErrorCode::UnstableOffsetCommit
            | ErrorCode::ThrottlingQuotaExceeded
            | ErrorCode::ConcurrentTransactions
            | ErrorCode::ReplicaNotAvailable
            | ErrorCode::UnknownTopicId
            | ErrorCode::FetchSessionTopicIdError
            | ErrorCode::InconsistentTopicId
    )
}

#[cfg(test)]
mod tests;
