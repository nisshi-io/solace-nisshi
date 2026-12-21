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
    fmt,
    marker::PhantomData,
    str::FromStr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::{Buf as _, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, instrument};

use crate::{
    Body, Decoder, Encoder, Error, ErrorCode, HeartbeatRequest, HeartbeatResponse,
    JoinGroupRequest, JoinGroupResponse, MetadataResponse, SyncGroupRequest, SyncGroupResponse,
    join_group_request::JoinGroupRequestProtocol, join_group_response::JoinGroupResponseMember,
    sync_group_request::SyncGroupRequestAssignment,
};

mod assignor;
pub(crate) mod backoff;
pub mod classic;
mod codec;
pub mod member;
pub mod request;

pub use assignor::{
    CooperativeStickyAssignor, RangeAssignor, RoundRobinAssignor, StickyAssignor, UniformAssignor,
};

pub const CONSUMER: &str = "consumer";

/// A rebalance protocol of the classic consumer group: how a member gives up its partitions in a
/// rebalance.
///
/// This is Kafka's [`RebalanceProtocol`]. The order is Kafka's order of the protocol ids, and a
/// group uses the highest protocol that each of its assignors supports.
///
/// [`RebalanceProtocol`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerPartitionAssignor.java#L260-L283
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum RebalanceProtocol {
    /// The member revokes all its partitions before it joins.
    Eager,
    /// The member keeps its partitions while it joins, and revokes two kinds of partition: before
    /// it joins, those of a topic that it no longer subscribes to, and after the assignment, those
    /// that the assignment moves away from it, after which it rejoins.
    Cooperative,
}

pub trait ConsumerAssignor {
    fn assign(
        &self,
        members: &[JoinGroupResponseMember],
        metadata: &MetadataResponse,
    ) -> Result<Vec<SyncGroupRequestAssignment>, Error>;

    /// Returns the rebalance protocols that this assignor supports.
    ///
    /// This is Kafka's [`supportedProtocols`].
    ///
    /// [`supportedProtocols`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerPartitionAssignor.java#L81-L88
    fn rebalance_protocols(&self) -> &'static [RebalanceProtocol] {
        &[RebalanceProtocol::Eager]
    }

    /// Returns the user data that a member sends in its subscription to this assignor.
    ///
    /// `last_assignment` holds the partitions of the last assignment that the member received,
    /// or `None` before its first assignment. `generation` is the generation of that assignment,
    /// or -1 before the first. Kafka's assignors keep both from their [`onAssignment`], so they
    /// do not change when the member loses its partitions.
    ///
    /// This is Kafka's [`subscriptionUserData`].
    ///
    /// [`onAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerPartitionAssignor.java#L73-L80
    /// [`subscriptionUserData`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerPartitionAssignor.java#L52-L63
    fn subscription_user_data(
        &self,
        last_assignment: Option<&[TopicPartition]>,
        generation: i32,
    ) -> Result<Option<Bytes>, Error> {
        _ = (last_assignment, generation);
        Ok(None)
    }
}

#[non_exhaustive]
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum Assignor {
    Uniform,
    Range,
    RoundRobin,
    Sticky,
    CooperativeSticky,
}

impl Assignor {
    pub const COOPERATIVE_STICKY: &str = "cooperative-sticky";
    pub const RANGE: &str = "range";
    pub const ROUND_ROBIN: &str = "roundrobin";
    pub const STICKY: &str = "sticky";
    pub const UNIFORM: &str = "uniform";

    /// Returns whether a group that chose this assignor rebalances cooperatively: a member gives
    /// up only the partitions that move, and rejoins after it has, as Kafka's
    /// [`CooperativeStickyAssignor`] declares in `supportedProtocols`.
    ///
    /// [`CooperativeStickyAssignor`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java#L66-L69
    pub fn is_cooperative(self) -> bool {
        matches!(self, Self::CooperativeSticky)
    }
}

impl AsRef<str> for Assignor {
    fn as_ref(&self) -> &str {
        match self {
            Self::CooperativeSticky => Self::COOPERATIVE_STICKY,
            Self::Range => Self::RANGE,
            Self::RoundRobin => Self::ROUND_ROBIN,
            Self::Sticky => Self::STICKY,
            Self::Uniform => Self::UNIFORM,
        }
    }
}

impl FromStr for Assignor {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            Self::COOPERATIVE_STICKY => Ok(Self::CooperativeSticky),
            Self::RANGE => Ok(Self::Range),
            Self::ROUND_ROBIN => Ok(Self::RoundRobin),
            Self::STICKY => Ok(Self::Sticky),
            Self::UNIFORM => Ok(Self::Uniform),
            otherwise => Err(Error::UnknownAssignor(otherwise.into())),
        }
    }
}

impl ConsumerAssignor for Assignor {
    fn assign(
        &self,
        members: &[JoinGroupResponseMember],
        metadata: &MetadataResponse,
    ) -> Result<Vec<SyncGroupRequestAssignment>, Error> {
        match self {
            Self::CooperativeSticky => CooperativeStickyAssignor.assign(members, metadata),
            Self::Range => RangeAssignor.assign(members, metadata),
            Self::RoundRobin => RoundRobinAssignor.assign(members, metadata),
            Self::Sticky => StickyAssignor.assign(members, metadata),
            Self::Uniform => UniformAssignor.assign(members, metadata),
        }
    }

    fn rebalance_protocols(&self) -> &'static [RebalanceProtocol] {
        match self {
            Self::CooperativeSticky => CooperativeStickyAssignor.rebalance_protocols(),
            Self::Range => RangeAssignor.rebalance_protocols(),
            Self::RoundRobin => RoundRobinAssignor.rebalance_protocols(),
            Self::Sticky => StickyAssignor.rebalance_protocols(),
            Self::Uniform => UniformAssignor.rebalance_protocols(),
        }
    }

    fn subscription_user_data(
        &self,
        last_assignment: Option<&[TopicPartition]>,
        generation: i32,
    ) -> Result<Option<Bytes>, Error> {
        match self {
            Self::CooperativeSticky => {
                CooperativeStickyAssignor.subscription_user_data(last_assignment, generation)
            }
            Self::Range => RangeAssignor.subscription_user_data(last_assignment, generation),
            Self::RoundRobin => {
                RoundRobinAssignor.subscription_user_data(last_assignment, generation)
            }
            Self::Sticky => StickyAssignor.subscription_user_data(last_assignment, generation),
            Self::Uniform => UniformAssignor.subscription_user_data(last_assignment, generation),
        }
    }
}

#[derive(Clone, Default, Deserialize, Eq, Hash, Debug, Ord, PartialEq, PartialOrd)]
#[serde(try_from = "codec::MemberMetadata")]
pub struct MemberMetadata {
    pub version: i16,
    pub subscription: ConsumerProtocolSubscription,
}

impl fmt::Display for MemberMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v: {}, sub: {}", self.version, self.subscription)
    }
}

impl MemberMetadata {
    pub fn version(self, version: i16) -> Self {
        Self { version, ..self }
    }

    pub fn subscription(self, subscription: ConsumerProtocolSubscription) -> Self {
        Self {
            subscription,
            ..self
        }
    }
}

impl Serialize for MemberMetadata {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        codec::MemberMetadata::try_from(self.clone())
            .map_err(serde::ser::Error::custom)?
            .serialize(serializer)
    }
}

impl TryFrom<Bytes> for MemberMetadata {
    type Error = Error;

    fn try_from(value: Bytes) -> Result<Self, Self::Error> {
        // The consumer codec reads byte by byte and never reaches the
        // decoder's length-prefixed reads, so this bound changes nothing
        // today; it keeps those reads bounded if the codec starts using them.
        let message_max_size = value.len();
        let mut reader = value.reader();
        let mut decoder = Decoder::new(&mut reader).with_message_max_size(message_max_size);
        Self::deserialize(&mut decoder)
    }
}

impl TryFrom<&MemberMetadata> for Bytes {
    type Error = Error;

    fn try_from(value: &MemberMetadata) -> Result<Self, Self::Error> {
        let mut encoder = Encoder::new(BytesMut::new());

        value.serialize(&mut encoder).and(Ok(Bytes::from(encoder)))
    }
}

#[derive(Clone, Default, Deserialize, Eq, Hash, Debug, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ConsumerProtocolSubscription {
    pub topics: Vec<String>,
    pub user_data: Option<Bytes>,
    pub owned_partitions: Option<Vec<TopicPartition>>,
    pub generation_id: Option<i32>,
    pub rack_id: Option<String>,
}

impl fmt::Display for ConsumerProtocolSubscription {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "owned: {}",
            self.owned_partitions
                .as_deref()
                .map(|partitions| {
                    partitions
                        .iter()
                        .map(|partition| partition.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                })
                .unwrap_or_default()
        )
    }
}

impl ConsumerProtocolSubscription {
    pub const V0: i16 = 0;
    pub const V1: i16 = 1;
    pub const V2: i16 = 2;
    pub const V3: i16 = 3;

    pub fn topics(self, topics: impl IntoIterator<Item = String>) -> Self {
        Self {
            topics: topics.into_iter().collect(),
            ..self
        }
    }

    pub fn user_data(self, user_data: Option<Bytes>) -> Self {
        Self { user_data, ..self }
    }

    pub fn owned_partitions(self, owned_partitions: impl Iterator<Item = TopicPartition>) -> Self {
        Self {
            owned_partitions: Some(owned_partitions.collect()),
            ..self
        }
    }

    pub fn generation_id(self, generation_id: Option<i32>) -> Self {
        Self {
            generation_id,
            ..self
        }
    }

    pub fn rack_id(self, rack_id: Option<String>) -> Self {
        Self { rack_id, ..self }
    }
}

#[derive(Clone, Default, Deserialize, Eq, Hash, Debug, Ord, PartialEq, PartialOrd, Serialize)]
pub struct TopicPartition {
    pub topic: String,
    pub partitions: Vec<i32>,
}

impl<T, P> From<(T, P)> for TopicPartition
where
    T: Into<String>,
    P: IntoIterator<Item = i32>,
{
    fn from(value: (T, P)) -> TopicPartition {
        let topic = value.0.into();
        let partitions = value.1.into_iter().collect();

        Self { topic, partitions }
    }
}

impl fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}: [{}]",
            self.topic,
            self.partitions
                .iter()
                .map(|partition| partition.to_string())
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

impl TopicPartition {
    pub fn topic(self, topic: impl Into<String>) -> Self {
        Self {
            topic: topic.into(),
            ..self
        }
    }

    pub fn partitions(self, partitions: impl Iterator<Item = i32>) -> Self {
        Self {
            partitions: partitions.collect(),
            ..self
        }
    }
}

#[derive(Clone, Default, Deserialize, Eq, Hash, Debug, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "codec::MemberAssignment")]
#[serde(into = "codec::MemberAssignment")]
pub struct MemberAssignment {
    pub version: i16,
    pub assignment: ConsumerProtocolAssignment,
}

impl fmt::Display for MemberAssignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.assignment.to_string().as_str())
    }
}

impl MemberAssignment {
    pub fn version(self, version: i16) -> Self {
        Self { version, ..self }
    }

    pub fn assignment(self, assignment: ConsumerProtocolAssignment) -> Self {
        Self { assignment, ..self }
    }
}

impl TryFrom<Bytes> for MemberAssignment {
    type Error = Error;

    fn try_from(value: Bytes) -> Result<Self, Self::Error> {
        // Bounded for the same reason as `MemberMetadata` above.
        let message_max_size = value.len();
        let mut reader = value.reader();
        let mut codec = Decoder::new(&mut reader).with_message_max_size(message_max_size);
        Self::deserialize(&mut codec)
    }
}

impl TryFrom<&MemberAssignment> for Bytes {
    type Error = Error;

    fn try_from(value: &MemberAssignment) -> Result<Self, Self::Error> {
        let mut encoder = Encoder::new(BytesMut::new());

        value.serialize(&mut encoder).and(Ok(Bytes::from(encoder)))
    }
}

#[derive(Clone, Default, Deserialize, Eq, Hash, Debug, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ConsumerProtocolAssignment {
    pub assigned_partitions: Vec<TopicPartition>,
    pub user_data: Option<Bytes>,
}

impl fmt::Display for ConsumerProtocolAssignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            self.assigned_partitions
                .iter()
                .map(|assigned| assigned.to_string())
                .collect::<Vec<_>>()
                .join(", ")
                .as_str(),
        )
    }
}

impl ConsumerProtocolAssignment {
    pub fn assigned_partitions(
        self,
        assigned_partitions: impl IntoIterator<Item = impl Into<TopicPartition>>,
    ) -> Self {
        Self {
            assigned_partitions: assigned_partitions.into_iter().map(|p| p.into()).collect(),
            ..self
        }
    }

    pub fn user_data(self, user_data: impl IntoIterator<Item = Bytes>) -> Self {
        Self {
            user_data: user_data.into_iter().next(),
            ..self
        }
    }
}

pub type DynConsumerAssignment = dyn Fn(String, MemberAssignment) + Send + Sync + 'static;

#[deprecated(note = "use `ClassicGroupMember`, which behaves as Kafka's consumer")]
pub struct Builder<M, T> {
    group_id: String,
    topics: T,
    metadata: M,
    on_assignment: Option<Arc<DynConsumerAssignment>>,
    rebalance_timeout: Option<Duration>,
    session_timeout: Option<Duration>,
}

#[allow(deprecated)]
impl Builder<PhantomData<MetadataResponse>, PhantomData<Vec<String>>> {
    fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            topics: PhantomData,
            metadata: PhantomData,
            on_assignment: None,
            rebalance_timeout: None,
            session_timeout: None,
        }
    }
}

#[allow(deprecated)]
impl<M, T> Builder<M, T> {
    pub fn topics(
        self,
        topics: impl IntoIterator<Item = impl Into<String>>,
    ) -> Builder<M, Vec<String>> {
        Builder {
            group_id: self.group_id,
            topics: topics.into_iter().map(Into::into).collect(),
            metadata: self.metadata,
            on_assignment: self.on_assignment,
            rebalance_timeout: self.rebalance_timeout,
            session_timeout: self.session_timeout,
        }
    }

    pub fn metadata(self, metadata: MetadataResponse) -> Builder<MetadataResponse, T> {
        Builder {
            group_id: self.group_id,
            topics: self.topics,
            metadata,
            on_assignment: self.on_assignment,
            rebalance_timeout: self.rebalance_timeout,
            session_timeout: self.session_timeout,
        }
    }

    pub fn rebalance_timeout(self, rebalance_timeout: Option<Duration>) -> Self {
        Self {
            rebalance_timeout,
            ..self
        }
    }

    pub fn session_timeout(self, session_timeout: Option<Duration>) -> Self {
        Self {
            session_timeout,
            ..self
        }
    }

    pub fn on_assignment(self, on_assignment: Option<Arc<DynConsumerAssignment>>) -> Builder<M, T> {
        Builder {
            group_id: self.group_id,
            topics: self.topics,
            metadata: self.metadata,
            on_assignment,
            rebalance_timeout: self.rebalance_timeout,
            session_timeout: self.session_timeout,
        }
    }
}

#[allow(deprecated)]
impl Builder<MetadataResponse, Vec<String>> {
    const REBALANCE_TIMEOUT_MS_DEFAULT: u64 = 60_000;
    const SESSION_TIMEOUT_MS_DEFAULT: u64 = 10_000;

    pub fn build(self) -> GroupConsumer {
        GroupConsumer {
            group_id: self.group_id,
            topics: self.topics,
            rebalance_timeout: self
                .rebalance_timeout
                .unwrap_or_else(|| Duration::from_millis(Self::REBALANCE_TIMEOUT_MS_DEFAULT)),
            session_timeout: self
                .session_timeout
                .unwrap_or_else(|| Duration::from_millis(Self::SESSION_TIMEOUT_MS_DEFAULT)),
            member_state: MemberState::Outsider {
                generation_id: None,
                member_id: None,
                member_assignment: None,
            },
            on_assignment: self.on_assignment,
            metadata: self.metadata,
            errors: Default::default(),
        }
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
enum MemberState {
    Outsider {
        generation_id: Option<i32>,
        member_id: Option<String>,
        member_assignment: Option<MemberAssignment>,
    },
    Follower {
        generation_id: i32,
        member_id: String,
        member_assignment: Option<MemberAssignment>,
        joined: Joined,
    },
    Leader {
        generation_id: i32,
        member_id: String,
        member_assignment: Option<MemberAssignment>,
        joined: Joined,
    },
}

/// What a member knew when its join succeeded: the assignor that the group chose, if this
/// consumer knows it, and the assignment that the member owned when it joined. The SyncGroup
/// response tells from them which partitions a cooperative rebalance took from the member, and a
/// failed SyncGroup rejoins with the partitions that the member still owns.
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct Joined {
    assignor: Option<Assignor>,
    owned: Option<MemberAssignment>,
}

impl MemberState {
    fn is_outsider(&self) -> bool {
        matches!(self, Self::Outsider { .. })
    }

    fn is_follower(&self) -> bool {
        matches!(self, Self::Follower { .. })
    }

    fn is_leader(&self) -> bool {
        matches!(self, Self::Leader { .. })
    }

    fn generation_id(&self) -> Option<i32> {
        match self {
            MemberState::Outsider { generation_id, .. } => *generation_id,
            MemberState::Follower { generation_id, .. } => Some(*generation_id),
            MemberState::Leader { generation_id, .. } => Some(*generation_id),
        }
    }

    fn member_id(&self) -> Option<&str> {
        match self {
            MemberState::Outsider { member_id, .. } => member_id.as_deref(),
            MemberState::Follower { member_id, .. } => Some(member_id.as_str()),
            MemberState::Leader { member_id, .. } => Some(member_id.as_str()),
        }
    }

    fn member_assignment(&self) -> Option<&MemberAssignment> {
        match self {
            MemberState::Outsider {
                member_assignment, ..
            } => member_assignment.as_ref(),
            MemberState::Follower {
                member_assignment, ..
            } => member_assignment.as_ref(),
            MemberState::Leader {
                member_assignment, ..
            } => member_assignment.as_ref(),
        }
    }
}

/// Returns each partition of `assignment`, as its topic and its index.
fn partitions_of(assignment: &MemberAssignment) -> impl Iterator<Item = (&str, i32)> {
    assignment
        .assignment
        .assigned_partitions
        .iter()
        .flat_map(|topic| {
            topic
                .partitions
                .iter()
                .map(|partition| (topic.topic.as_str(), *partition))
        })
}

/// Returns the partitions of `owned` that `assigned` does not hold, each once, with their topic
/// names borrowed from `owned`.
fn revoked<'a>(
    owned: &'a MemberAssignment,
    assigned: &MemberAssignment,
) -> BTreeSet<(&'a str, i32)> {
    let assigned = partitions_of(assigned).collect::<BTreeSet<_>>();
    partitions_of(owned)
        .filter(|partition| !assigned.contains(partition))
        .collect()
}

#[deprecated(note = "use `ClassicGroupMember`, which behaves as Kafka's consumer")]
pub struct GroupConsumer {
    pub group_id: String,
    pub topics: Vec<String>,
    pub rebalance_timeout: Duration,
    pub session_timeout: Duration,
    member_state: MemberState,
    metadata: MetadataResponse,
    on_assignment: Option<Arc<DynConsumerAssignment>>,
    errors: Arc<Mutex<BTreeMap<ErrorCode, u64>>>,
}

#[allow(deprecated)]
impl GroupConsumer {
    pub fn builder(
        group_id: impl Into<String>,
    ) -> Builder<PhantomData<MetadataResponse>, PhantomData<Vec<String>>> {
        Builder::new(group_id)
    }

    pub fn is_outsider(&self) -> bool {
        self.member_state.is_outsider()
    }

    pub fn is_follower(&self) -> bool {
        self.member_state.is_follower()
    }

    pub fn is_leader(&self) -> bool {
        self.member_state.is_leader()
    }

    pub fn generation_id(&self) -> Option<i32> {
        self.member_state.generation_id()
    }

    pub fn member_id(&self) -> Option<&str> {
        self.member_state.member_id()
    }

    pub fn member_assignment(&self) -> Option<&MemberAssignment> {
        self.member_state.member_assignment()
    }

    pub fn rebalance_timeout(&self) -> Duration {
        self.rebalance_timeout
    }

    pub fn session_timeout(&self) -> Duration {
        self.session_timeout
    }

    pub fn errors(&self) -> Result<BTreeMap<ErrorCode, u64>, Error> {
        self.errors
            .lock()
            .map(|errors| errors.clone())
            .map_err(Into::into)
    }
}

#[allow(deprecated)]
impl GroupConsumer {
    const ASSIGNORS: &[Assignor] = &[
        Assignor::Range,
        Assignor::RoundRobin,
        Assignor::Uniform,
        Assignor::CooperativeSticky,
    ];

    fn join_protocol(
        &self,
        assignor: &Assignor,
        generation_id: Option<i32>,
        member_assignment: Option<&MemberAssignment>,
    ) -> Result<JoinGroupRequestProtocol, Error> {
        // The member always sends a version 3 subscription, as Kafka's [`ConsumerProtocol`]
        // does. An older version drops the owned partitions (0), the generation (1) or the
        // rack (2), so the next leader would not leave the member its partitions.
        //
        // [`ConsumerProtocol`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerProtocol.java#L68-L74
        Bytes::try_from(
            &MemberMetadata::default()
                .version(ConsumerProtocolSubscription::V3)
                .subscription(
                    ConsumerProtocolSubscription::default()
                        .topics(self.topics.clone())
                        .owned_partitions(
                            member_assignment
                                .as_ref()
                                .map(|member_assignment| {
                                    member_assignment.assignment.assigned_partitions.clone()
                                })
                                .unwrap_or_default()
                                .into_iter(),
                        )
                        .generation_id(generation_id.or(Some(-1))),
                ),
        )
        .map(|metadata| {
            JoinGroupRequestProtocol::default()
                .name(assignor.as_ref().into())
                .metadata(metadata)
        })
    }

    fn join_protocols(
        &self,
        generation_id: Option<i32>,
        member_assignment: Option<&MemberAssignment>,
    ) -> Result<Vec<JoinGroupRequestProtocol>, Error> {
        Self::ASSIGNORS
            .iter()
            .map(|assignor| self.join_protocol(assignor, generation_id, member_assignment))
            .collect::<Result<Vec<_>, Error>>()
    }

    fn join_request(
        &self,
        generation_id: Option<i32>,
        member_id: Option<String>,
        member_assignment: Option<MemberAssignment>,
        reason: &str,
    ) -> Result<JoinGroupRequest, Error> {
        let rebalance_timeout_ms = i32::try_from(self.rebalance_timeout.as_millis())?;
        let session_timeout_ms = i32::try_from(self.session_timeout.as_millis())?;

        self.join_protocols(generation_id, member_assignment.as_ref())
            .map(Some)
            .map(|protocols| {
                JoinGroupRequest::default()
                    .group_id(self.group_id.clone())
                    .protocol_type(CONSUMER.into())
                    .rebalance_timeout_ms(Some(rebalance_timeout_ms))
                    .session_timeout_ms(session_timeout_ms)
                    .member_id(member_id.to_owned().unwrap_or_default())
                    .reason(Some(reason.into()))
                    .protocols(protocols)
            })
    }

    /// Resets the consumer to an outsider after the coordinator rejected its membership with
    /// `error_code`, and returns the JoinGroup request that rejoins the group.
    ///
    /// Kafka's consumer clears its generation after a [JoinGroup], a [SyncGroup] or a
    /// [Heartbeat] error, and so treats its partitions as [lost]. This consumer does the same,
    /// and clears its assignment. It keeps its member id only for
    /// [`ErrorCode::IllegalGeneration`], because the coordinator still knows the member and
    /// rejects only its generation.
    ///
    /// [JoinGroup]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L682-L690
    /// [SyncGroup]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L876-L882
    /// [Heartbeat]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1263-L1270
    /// [lost]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L773-L774
    fn rejoin(&mut self, error_code: ErrorCode, reason: &str) -> Result<Body, Error> {
        self.errors
            .lock()
            .map(|mut errors| *errors.entry(error_code).or_default() += 1)?;

        let member_id = if error_code == ErrorCode::IllegalGeneration {
            self.member_state.member_id().map(ToOwned::to_owned)
        } else {
            None
        };

        self.member_state = MemberState::Outsider {
            generation_id: None,
            member_id: member_id.clone(),
            member_assignment: None,
        };

        self.join_request(None, member_id, None, reason)
            .map(Into::into)
    }

    #[instrument(skip(self, input), fields(group_id = self.group_id, member_state = ?self.member_state), ret)]
    pub fn next_action(&mut self, input: Option<Body>) -> Result<Body, Error> {
        match (&mut self.member_state, input) {
            // initial
            //
            (
                MemberState::Outsider {
                    generation_id,
                    member_id,
                    member_assignment,
                },
                None,
            ) => {
                let generation_id = *generation_id;
                let member_id = member_id.clone();
                let member_assignment = member_assignment.clone();

                self.join_request(generation_id, member_id, member_assignment, "join")
                    .map(Into::into)
            }

            // Join
            //
            (
                MemberState::Outsider { .. },
                Some(Body::JoinGroupResponse(JoinGroupResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::InvalidSessionTimeout) => {
                self.errors.lock().map(|mut errors| {
                    *errors.entry(ErrorCode::InvalidSessionTimeout).or_default() += 1
                })?;
                Err(Error::ApiError(ErrorCode::InvalidSessionTimeout))
            }

            (
                MemberState::Outsider {
                    generation_id,
                    member_id,
                    member_assignment,
                },
                Some(Body::JoinGroupResponse(JoinGroupResponse { error_code, .. })),
            ) if i16::from(ErrorCode::NotCoordinator) == error_code => {
                self.errors
                    .lock()
                    .map(|mut errors| *errors.entry(ErrorCode::NotCoordinator).or_default() += 1)?;

                let generation_id = *generation_id;
                let member_id = member_id.clone();
                let member_assignment = member_assignment.clone();

                self.join_request(generation_id, member_id, member_assignment, "join")
                    .map(Into::into)
            }

            (
                MemberState::Outsider {
                    generation_id,
                    member_id,
                    member_assignment,
                },
                Some(Body::JoinGroupResponse(JoinGroupResponse {
                    error_code,
                    generation_id: current_generation_id,
                    member_id: required_member_id,
                    ..
                })),
            ) if error_code == i16::from(ErrorCode::MemberIdRequired) => {
                self.errors.lock().map(|mut errors| {
                    *errors.entry(ErrorCode::MemberIdRequired).or_default() += 1
                })?;

                _ = generation_id.replace(current_generation_id);
                _ = member_id.replace(required_member_id);

                let generation_id = *generation_id;
                let member_id = member_id.clone();
                let member_assignment = member_assignment.clone();

                self.join_request(
                    generation_id,
                    member_id,
                    member_assignment,
                    "join member id required",
                )
                .map(Into::into)
            }

            (
                MemberState::Outsider { .. },
                Some(Body::JoinGroupResponse(JoinGroupResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::UnknownMemberId) => self.rejoin(
                ErrorCode::UnknownMemberId,
                "join after join with unknown member id",
            ),

            (
                MemberState::Outsider {
                    member_assignment: owned,
                    ..
                },
                Some(Body::JoinGroupResponse(JoinGroupResponse {
                    error_code,
                    generation_id,
                    protocol_type,
                    protocol_name,
                    leader,
                    member_id,
                    members,
                    ..
                })),
            ) if error_code == i16::from(ErrorCode::None) && leader == member_id => {
                self.errors
                    .lock()
                    .map(|mut errors| *errors.entry(ErrorCode::None).or_default() += 1)?;

                let assignor = protocol_name
                    .as_deref()
                    .and_then(|name| name.parse::<Assignor>().ok());

                self.member_state = MemberState::Leader {
                    generation_id,
                    member_id,
                    member_assignment: None,
                    joined: Joined {
                        assignor,
                        owned: owned.take(),
                    },
                };

                debug!(?self.member_state);

                assignor
                    .map_or_else(
                        || Box::new(RangeAssignor) as Box<dyn ConsumerAssignor>,
                        |assignor| Box::new(assignor) as Box<dyn ConsumerAssignor>,
                    )
                    .assign(members.as_deref().unwrap_or_default(), &self.metadata)
                    .inspect(|assignments| {
                        for assignment in assignments {
                            debug!(
                                member_id = assignment.member_id,
                                assignment =
                                    ?MemberAssignment::try_from(assignment.assignment.clone()).ok()
                            );
                        }
                    })
                    .map(Some)
                    .map(|assignments| {
                        SyncGroupRequest::default()
                            .generation_id(generation_id)
                            .group_id(self.group_id.clone())
                            .member_id(leader)
                            .assignments(assignments)
                            .protocol_name(protocol_name)
                            .protocol_type(protocol_type)
                    })
                    .map(Into::into)
            }

            (
                MemberState::Outsider {
                    member_assignment: owned,
                    ..
                },
                Some(Body::JoinGroupResponse(JoinGroupResponse {
                    error_code,
                    generation_id,
                    protocol_type,
                    protocol_name,
                    member_id,
                    ..
                })),
            ) if i16::from(ErrorCode::None) == error_code => {
                self.errors
                    .lock()
                    .map(|mut errors| *errors.entry(ErrorCode::None).or_default() += 1)?;

                self.member_state = MemberState::Follower {
                    generation_id,
                    member_id: member_id.clone(),
                    member_assignment: None,
                    joined: Joined {
                        assignor: protocol_name
                            .as_deref()
                            .and_then(|name| name.parse::<Assignor>().ok()),
                        owned: owned.take(),
                    },
                };

                debug!(?self.member_state);

                Ok(SyncGroupRequest::default()
                    .generation_id(generation_id)
                    .group_id(self.group_id.clone())
                    .member_id(member_id)
                    .assignments(Some([].into()))
                    .protocol_name(protocol_name)
                    .protocol_type(protocol_type)
                    .into())
            }

            // Sync
            //
            (
                MemberState::Leader {
                    member_assignment,
                    generation_id,
                    member_id,
                    joined,
                }
                | MemberState::Follower {
                    member_assignment,
                    generation_id,
                    member_id,
                    joined,
                },
                Some(Body::SyncGroupResponse(SyncGroupResponse {
                    error_code,
                    assignment,
                    ..
                })),
            ) if i16::from(ErrorCode::None) == error_code => {
                self.errors
                    .lock()
                    .map(|mut errors| *errors.entry(ErrorCode::None).or_default() += 1)?;

                assert!(!assignment.is_empty(), "member: {member_id}");

                let ma = MemberAssignment::try_from(assignment).inspect(|ma| debug!(%ma))?;
                _ = member_assignment.replace(ma.clone());

                if let Some(on_assignment) = self.on_assignment.as_ref() {
                    on_assignment(self.group_id.clone(), ma.clone())
                }

                // A cooperative rebalance assigns a partition that moves only once its owner has
                // given it up, so a member that this assignment revoked partitions from rejoins at
                // once, as Kafka's consumer does after it revokes them ([`onJoinComplete`]), and
                // the next rebalance assigns them to their new owner.
                //
                // [`onJoinComplete`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L382-L408
                //
                // A member that another member's claims take all its partitions from rejoins at
                // once too, as in Kafka, so a hostile member can keep a cooperative group
                // rebalancing. Any member can already do that by rejoining, and Kafka's consumer
                // has the same trade-off.
                //
                // An eager member gives up its partitions before it joins, so only a cooperative
                // member that owned partitions has any to compare.
                let revoked = match (joined.assignor, joined.owned.as_ref()) {
                    (Some(assignor), Some(owned)) if assignor.is_cooperative() => {
                        revoked(owned, &ma)
                    }
                    _ => BTreeSet::new(),
                };
                if !revoked.is_empty() {
                    // The info line logs only the number of revoked partitions, because a group
                    // with many partitions makes one info line too long to read or to ship. The
                    // debug line lists them.
                    info!(
                        group_id = self.group_id,
                        member_id,
                        generation_id,
                        revoked_count = revoked.len(),
                        "need to revoke partitions as indicated by the current assignment and \
                         re-join"
                    );
                    debug!(
                        group_id = self.group_id,
                        member_id,
                        generation_id,
                        ?revoked,
                        "need to revoke partitions as indicated by the current assignment and \
                         re-join"
                    );
                    let generation_id = Some(*generation_id);
                    let member_id = Some(member_id.clone());
                    self.member_state = MemberState::Outsider {
                        generation_id,
                        member_id: member_id.clone(),
                        member_assignment: Some(ma.clone()),
                    };
                    return self
                        .join_request(
                            generation_id,
                            member_id,
                            Some(ma),
                            "need to revoke partitions and re-join",
                        )
                        .map(Into::into);
                }

                Ok(HeartbeatRequest::default()
                    .group_id(self.group_id.clone())
                    .generation_id(*generation_id)
                    .member_id(member_id.clone())
                    .into())
            }

            (
                MemberState::Leader {
                    generation_id,
                    member_id,
                    joined,
                    ..
                }
                | MemberState::Follower {
                    generation_id,
                    member_id,
                    joined,
                    ..
                },
                Some(Body::SyncGroupResponse(SyncGroupResponse {
                    error_code,
                    assignment,
                    ..
                })),
            ) if error_code == i16::from(ErrorCode::RebalanceInProgress) => {
                self.errors.lock().map(|mut errors| {
                    *errors.entry(ErrorCode::RebalanceInProgress).or_default() += 1
                })?;

                assert!(assignment.is_empty());

                // The member received no assignment, so it still owns what it owned when it
                // joined, and rejoins with those partitions and the generation that it joined, as
                // Kafka's consumer does ([`SyncGroupResponseHandler`]). Rejoining with none would
                // let a cooperative leader give them to another member while this one still
                // consumes them.
                //
                // [`SyncGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L866-L869
                let generation_id = Some(*generation_id);
                let member_id = Some(member_id.to_owned());
                let member_assignment = joined.owned.clone();

                self.member_state = MemberState::Outsider {
                    generation_id,
                    member_id: member_id.clone(),
                    member_assignment: member_assignment.clone(),
                };

                self.join_request(
                    generation_id,
                    member_id,
                    member_assignment,
                    "join after sync with rebalance",
                )
                .map(Into::into)
            }

            (
                MemberState::Leader { .. } | MemberState::Follower { .. },
                Some(Body::SyncGroupResponse(SyncGroupResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::UnknownMemberId) => self.rejoin(
                ErrorCode::UnknownMemberId,
                "join after sync with unknown member id",
            ),

            (
                MemberState::Leader { .. } | MemberState::Follower { .. },
                Some(Body::SyncGroupResponse(SyncGroupResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::IllegalGeneration) => self.rejoin(
                ErrorCode::IllegalGeneration,
                "join after sync with illegal generation",
            ),

            // Heartbeat
            //
            (
                MemberState::Leader { .. } | MemberState::Follower { .. },
                Some(Body::HeartbeatResponse(HeartbeatResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::UnknownMemberId) => {
                self.rejoin(ErrorCode::UnknownMemberId, "join after unknown member id")
            }

            (
                MemberState::Leader { .. } | MemberState::Follower { .. },
                Some(Body::HeartbeatResponse(HeartbeatResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::IllegalGeneration) => self.rejoin(
                ErrorCode::IllegalGeneration,
                "join after illegal generation",
            ),

            (
                MemberState::Leader {
                    generation_id,
                    member_id,
                    member_assignment,
                    ..
                }
                | MemberState::Follower {
                    generation_id,
                    member_id,
                    member_assignment,
                    ..
                },
                Some(Body::HeartbeatResponse(HeartbeatResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::RebalanceInProgress) => {
                self.errors.lock().map(|mut errors| {
                    *errors.entry(ErrorCode::RebalanceInProgress).or_default() += 1
                })?;

                let generation_id = Some(generation_id.to_owned());
                let member_id = Some(member_id.to_owned());
                let member_assignment = member_assignment.to_owned();

                self.member_state = MemberState::Outsider {
                    generation_id,
                    member_id: member_id.clone(),
                    member_assignment: member_assignment.clone(),
                };

                self.join_request(
                    generation_id,
                    member_id,
                    member_assignment,
                    "join after rebalance",
                )
                .map(Into::into)
            }

            (
                MemberState::Leader {
                    generation_id,
                    member_id,
                    ..
                }
                | MemberState::Follower {
                    generation_id,
                    member_id,
                    ..
                },
                Some(Body::HeartbeatResponse(HeartbeatResponse { error_code, .. })),
            ) if error_code == i16::from(ErrorCode::None) => {
                self.errors
                    .lock()
                    .map(|mut errors| *errors.entry(ErrorCode::None).or_default() += 1)?;

                Ok(HeartbeatRequest::default()
                    .group_id(self.group_id.clone())
                    .generation_id(*generation_id)
                    .member_id(member_id.clone())
                    .into())
            }

            // Fall through
            //
            (state, input) => todo!("state: {state:?}, input: {input:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assignment(partitions: impl IntoIterator<Item = (&'static str, i32)>) -> MemberAssignment {
        MemberAssignment::default().assignment(
            ConsumerProtocolAssignment::default().assigned_partitions(
                partitions
                    .into_iter()
                    .map(|(topic, partition)| TopicPartition {
                        topic: topic.into(),
                        partitions: vec![partition],
                    })
                    .collect::<Vec<_>>(),
            ),
        )
    }

    /// The owned assignment holds partitions 0-999 of one topic, and the new one holds partition
    /// 7. Each of the 999 revoked entries borrows the owned assignment's topic name, so no entry
    /// copies it. `revoked`'s signature already requires the borrow; the test keeps it from
    /// changing to an owned name unnoticed.
    #[test]
    fn revoked_partitions_borrow_the_owned_topic_names() {
        let owned = MemberAssignment::default().assignment(
            ConsumerProtocolAssignment::default().assigned_partitions([TopicPartition {
                topic: "a-long-topic-name".into(),
                partitions: (0..1_000).collect(),
            }]),
        );
        let name = owned.assignment.assigned_partitions[0].topic.as_ptr();

        let revoked = revoked(&owned, &assignment([("a-long-topic-name", 7)]));

        assert_eq!(999, revoked.len());
        assert!(!revoked.contains(&("a-long-topic-name", 7)));
        assert!(revoked.iter().all(|(topic, _)| topic.as_ptr() == name));
    }
}
