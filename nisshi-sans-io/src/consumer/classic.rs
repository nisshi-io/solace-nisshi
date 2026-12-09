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
//! [`ClassicConsumer::on_response`], and passes the time into each call. The application calls
//! [`ClassicConsumer::poll`] for records, and reads each [`ConsumerEvent`] in order.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::{Duration, Instant},
};

use tracing::{debug, info, warn};

use crate::{
    ApiName as _, Body, Error, ErrorCode, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, NULL_TOPIC_ID, OffsetFetchRequest,
    OffsetFetchResponse,
    consumer::{
        backoff::ExponentialBackoff,
        member::{ClassicGroupMember, MemberError, MemberEvent, Partition},
        request::{
            Coordinator, Destination, OutboundRequest, RequestFailure, RequestId, RequestIds,
        },
    },
    fetch_request::{FetchPartition, FetchTopic, ReplicaState},
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
    metadata_request::MetadataRequestTopic,
    offset_fetch_request::{
        OffsetFetchRequestGroup, OffsetFetchRequestTopic, OffsetFetchRequestTopics,
    },
};

mod completed_fetch;
mod config;
mod error;
mod event;
mod fetch_buffer;
mod metadata;
mod record;
mod subscription;

pub use config::{ConsumerConfig, OffsetResetStrategy};
pub use error::ConsumerError;
pub use event::ConsumerEvent;
pub use record::ConsumerRecord;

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
    /// The request ids of a consumer without a group. A consumer in a group takes its ids from
    /// the member, so that the ids of both never collide.
    request_ids: RequestIds,
    /// The topics of each Metadata request of the member that waits for its response, with
    /// the request's deadline. The consumer reads such a response for those topics only.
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
    closed: bool,
}

/// The backoff of a broker after failed requests: the consumer sends it nothing before
/// `until`.
#[derive(Clone, Copy, Debug)]
struct NodeBackoff {
    failures: u32,
    until: Instant,
}

/// A request of the consumer that waits for its outcome.
#[derive(Clone, Debug)]
struct InFlight {
    purpose: Purpose,
    deadline: Instant,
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
}

impl Purpose {
    fn expected_response(&self) -> &'static str {
        match self {
            Self::Metadata(_) => MetadataResponse::NAME,
            Self::Fetch { .. } => FetchResponse::NAME,
            Self::ResetOffsets { .. } | Self::EndOffsets { .. } => ListOffsetsResponse::NAME,
            Self::CommittedPositions { .. } => OffsetFetchResponse::NAME,
        }
    }

    fn coordinator(&self) -> Option<&Coordinator> {
        match self {
            Self::CommittedPositions { coordinator, .. } => Some(coordinator),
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

/// The committed offset of a partition from an OffsetFetch response.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Committed {
    offset: i64,
    leader_epoch: Option<i32>,
}

/// What an OffsetFetch response says about the committed offsets that the consumer asked for.
enum OffsetFetchOutcome {
    /// The committed offset of each partition that has one, by partition. A partition without
    /// one maps to `None`.
    Committed(BTreeMap<Partition, Option<Committed>>),
    /// The consumer asks again after a backoff.
    Retry,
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
            events: VecDeque::new(),
            member_error: None,
            positions_error: None,
            reset_error: None,
            other_error: None,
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
        if self
            .member
            .as_ref()
            .is_some_and(ClassicGroupMember::is_leaving)
        {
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
        self.drain_member_events();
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

        self.buffer
            .retain(|partition| partitions.contains(partition));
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

        if let Some(member) = self.member.as_mut() {
            member.unsubscribe(now);
        }
        self.drain_member_events();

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
        self.drain_member_events();

        if let Some(error) = self.take_deferred_error() {
            return Err(error);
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
        self.ensure_open()?;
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
        self.ensure_open()?;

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

    /// Returns the partitions that the consumer owns, including those that it gives up until
    /// the application acknowledges it.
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
    pub fn revocation_complete(&mut self) {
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
        self.drain_member_events();
    }

    /// Closes the consumer: it gives up its partitions, and leaves its group, as Kafka's
    /// [`close`] does.
    ///
    /// After the call, [`ClassicConsumer::next_request`] returns only the requests of leaving
    /// the group, and every other call fails.
    ///
    /// [`close`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1128-L1171
    pub fn close(&mut self, now: Instant) {
        if self.closed {
            return;
        }

        self.closed = true;
        self.buffer.clear();

        if let Some(member) = self.member.as_mut() {
            member.close(now);
        }
        self.drain_member_events();
    }

    /// Returns the next request to send at `now`, or `None` when the consumer has nothing to
    /// send before [`ClassicConsumer::next_deadline`] or the next response.
    ///
    /// The driver calls this until it returns `None`, after every other call. A request that
    /// has no outcome after its timeout fails as [`RequestFailure::TimedOut`].
    pub fn next_request(&mut self, now: Instant) -> Option<OutboundRequest> {
        self.expire_requests(now);
        self.fail_requests_to_a_lost_coordinator(now);
        self.clear_elapsed_backoffs(now);

        let coordinator_needed = !self.closed && self.coordinator_needed();
        if let Some(member) = self.member.as_mut() {
            member.set_coordinator_needed(coordinator_needed);
            let request = member.next_request(now);
            self.drain_member_events();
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
                        .insert(request.id, (topics, later(now, request.timeout)));
                }
                return Some(request);
            }
        }

        if self.closed {
            return None;
        }

        self.reset_without_committed_offsets();

        self.metadata_step(now)
            .or_else(|| self.committed_positions_step(now))
            .or_else(|| self.reset_step(now))
            .or_else(|| self.end_offsets_step(now))
            .or_else(|| self.fetch_step(now))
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
            self.drain_member_events();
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
                    partitions,
                    topic_ids,
                    ..
                },
                Ok(Body::FetchResponse(response)),
            ) => self.on_fetch(response, &partitions, &topic_ids),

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
            return member;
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
            self.metadata_refreshed_at
                .and_then(|refreshed| refreshed.checked_add(self.config.metadata_max_age))
        };

        self.in_flight
            .values()
            .map(|in_flight| in_flight.deadline)
            .chain(member)
            .chain(metadata_refresh)
            .chain(self.offset_fetch_not_before)
            .chain(resets)
            .chain(self.node_backoffs.values().map(|backoff| backoff.until))
            .chain(self.member_metadata.values().map(|(_, deadline)| *deadline))
            .min()
    }

    /// Returns the next event, in the order in which the consumer raised them. The
    /// application reads every event after each call.
    pub fn next_event(&mut self) -> Option<ConsumerEvent> {
        self.events.pop_front()
    }

    /// Returns the membership of the consumer's group, or `None` for a consumer without a
    /// group.
    pub fn member(&self) -> Option<&ClassicGroupMember> {
        self.member.as_ref()
    }
}

impl ClassicConsumer {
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

        self.node_backoffs.retain(|_, backoff| now < backoff.until);
        self.member_metadata
            .retain(|_, (_, deadline)| now < *deadline);
    }

    /// Returns whether the consumer sends nothing to the broker `node_id` at `now`.
    fn node_is_backing_off(&self, node_id: i32, now: Instant) -> bool {
        self.node_backoffs
            .get(&node_id)
            .is_some_and(|backoff| now < backoff.until)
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
                until: later(now, delay),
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
        let id = self.allocate_request_id();
        let timeout = self.config.member.request_timeout;

        _ = self.in_flight.insert(
            id,
            InFlight {
                purpose,
                deadline: later(now, timeout),
            },
        );

        OutboundRequest {
            id,
            destination,
            body,
            timeout,
            max_version: None,
        }
    }

    /// Passes each event of the member on to the application, and follows the partitions that
    /// the member gives up and receives.
    fn drain_member_events(&mut self) {
        while let Some(event) = self
            .member
            .as_mut()
            .and_then(ClassicGroupMember::next_event)
        {
            match event {
                MemberEvent::PartitionsRevoked(revoked) => {
                    self.start_revocation(&revoked);
                    self.events
                        .push_back(ConsumerEvent::PartitionsRevoked(revoked));
                }

                MemberEvent::PartitionsLost(lost) => {
                    self.start_revocation(&lost);
                    self.events.push_back(ConsumerEvent::PartitionsLost(lost));
                }

                MemberEvent::PartitionsAssigned { added, assignment } => {
                    let owned = assignment
                        .union(&self.revoking)
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    self.subscriptions.assign(&owned);

                    let subscriptions = &self.subscriptions;
                    self.buffer
                        .retain(|partition| subscriptions.is_assigned(partition));

                    self.events
                        .push_back(ConsumerEvent::PartitionsAssigned { added, assignment });
                }

                MemberEvent::RevocationTimedOut(_) => {}

                MemberEvent::Fatal(error) => {
                    if self.member_error.is_none() {
                        self.member_error = Some(error);
                    }
                }
            }
        }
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

    /// Returns whether the consumer waits for the coordinator to look up committed offsets.
    fn coordinator_needed(&self) -> bool {
        self.positions_error.is_none() && self.subscriptions.has_initializing()
    }

    /// Fails each request that has had no outcome before its deadline.
    fn expire_requests(&mut self, now: Instant) {
        let expired = self
            .in_flight
            .iter()
            .filter(|(_, in_flight)| now >= in_flight.deadline)
            .map(|(id, _)| *id)
            .collect::<Vec<_>>();

        for id in expired {
            if let Some(in_flight) = self.in_flight.remove(&id) {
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

            Purpose::CommittedPositions { coordinator, .. } => {
                if let Some(member) = self.member.as_mut()
                    && member.coordinator() == Some(&coordinator)
                {
                    member.coordinator_disconnected("the OffsetFetch request failed", now);
                }
                self.drain_member_events();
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
        let unauthorized = self.metadata.update(response, requested);
        self.metadata_refreshed_at = Some(now);
        self.metadata_attempted_at = Some(now);

        if let Some(member) = self.member.as_mut() {
            member.update_metadata(id, response);
        }

        if !unauthorized.is_empty() {
            self.raise_other_error(ConsumerError::TopicAuthorization(unauthorized));
        }

        if wanted
            .iter()
            .any(|topic| !self.metadata.contains_topic(topic))
        {
            self.metadata_update_needed = true;
        }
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

        if !self.metadata_update_needed
            && !expired
            && wanted
                .iter()
                .all(|topic| self.metadata.contains_topic(topic))
        {
            return None;
        }

        self.metadata_update_needed = false;

        let request = MetadataRequest::default()
            .topics(Some(
                wanted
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
            Purpose::Metadata(wanted),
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

            OffsetFetchOutcome::Retry => self.back_off_committed_positions(now),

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
        let group = response
            .groups
            .as_deref()
            .and_then(|groups| groups.iter().find(|group| group.group_id == group_id));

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
                self.drain_member_events();
                return OffsetFetchOutcome::Retry;
            }

            error if is_retriable(error) => return OffsetFetchOutcome::Retry,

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
                        .map(|partition| {
                            (
                                Partition::new(topic.name.clone(), partition.partition_index),
                                partition.error_code,
                                partition.committed_offset,
                                Some(partition.committed_leader_epoch),
                            )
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
                        .map(|partition| {
                            (
                                Partition::new(topic.name.clone(), partition.partition_index),
                                partition.error_code,
                                partition.committed_offset,
                                partition.committed_leader_epoch,
                            )
                        })
                })
                .collect::<Vec<_>>(),
        };

        let mut committed = BTreeMap::new();
        let mut unauthorized = BTreeSet::new();
        let mut unstable = BTreeSet::new();

        for (partition, error, offset, leader_epoch) in partitions {
            if !requested.contains(&partition) {
                continue;
            }

            match error_code(error) {
                ErrorCode::None => {
                    let offset = (offset >= 0).then(|| Committed {
                        offset,
                        leader_epoch: leader_epoch.filter(|epoch| *epoch >= 0),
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
            OffsetFetchOutcome::Retry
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

        // Kafka sends one reset of a partition at a time: the next waits for the response, or
        // for the request timeout.
        let retry = later(now, self.config.member.request_timeout);
        for partition in partitions.keys() {
            if let Some(state) = self.subscriptions.state_mut(partition) {
                state.next_retry = Some(retry);
            }
        }

        let request = self.list_offsets_request(
            &leader,
            partitions
                .iter()
                .map(|(partition, strategy)| (partition, strategy.timestamp())),
        );

        Some(self.send(
            broker(&leader),
            request.into(),
            Purpose::ResetOffsets {
                node_id: leader.node_id,
                partitions,
            },
            now,
        ))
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

        // The consumer asks for the end offsets of the other leaders at its next step.
        self.end_offsets_wanted
            .extend(
                wanted
                    .into_iter()
                    .map(|(partition, ())| partition)
                    .filter(|partition| {
                        group
                            .as_ref()
                            .is_none_or(|(_, sent)| !sent.contains_key(partition))
                            && self.metadata.leader(partition).is_some()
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
                self.metadata_update_needed = true;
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
                self.metadata_update_needed = true;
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

        let request = FetchRequest::default()
            .replica_id(Some(CONSUMER_REPLICA_ID))
            .replica_state(Some(
                ReplicaState::default()
                    .replica_id(CONSUMER_REPLICA_ID)
                    .replica_epoch(-1),
            ))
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
        response: FetchResponse,
        requested: &BTreeMap<Partition, i64>,
        topic_ids: &BTreeMap<[u8; 16], String>,
    ) {
        let error = error_code(response.error_code.unwrap_or_default());
        if error != ErrorCode::None {
            // A fetch without a session meets a session error only from a broker that
            // misbehaves, and Kafka drops the response of every session error.
            warn!(?error, "dropping a fetch response with a top-level error");
            if error == ErrorCode::FetchSessionTopicIdError {
                self.metadata_update_needed = true;
            }
            return;
        }

        for topic in response.responses.unwrap_or_default() {
            let name = topic
                .topic
                .filter(|name| !name.is_empty())
                .or_else(|| topic.topic_id.and_then(|id| topic_ids.get(&id).cloned()));

            let Some(name) = name else {
                debug!("ignoring fetched data of a topic that the request did not name");
                continue;
            };

            for data in topic.partitions.unwrap_or_default() {
                let partition = Partition::new(name.clone(), data.partition_index);

                let Some(fetch_offset) = requested.get(&partition) else {
                    debug!(%partition, "ignoring fetched data of a partition that the request did not ask for");
                    continue;
                };

                if self.subscriptions.is_assigned(&partition) {
                    self.buffer.add(CompletedFetch::new(
                        partition,
                        *fetch_offset,
                        data,
                        self.config.isolation_level,
                        self.config.check_crcs,
                        self.config.max_decoded_batch_bytes(),
                    ));
                }
            }
        }
    }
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
