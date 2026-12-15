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

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use crate::{
    Error, MetadataResponse,
    consumer::{
        ConsumerProtocolAssignment, ConsumerProtocolSubscription, MemberAssignment, TopicPartition,
    },
    join_group_response::JoinGroupResponseMember,
    sync_group_request::SyncGroupRequestAssignment,
};

mod cooperative_sticky;
mod range;
mod round_robin;
mod sticky;
mod sticky_assignment;
mod uniform;

pub use cooperative_sticky::CooperativeStickyAssignor;
pub use range::RangeAssignor;
pub use round_robin::RoundRobinAssignor;
pub use sticky::StickyAssignor;
pub use uniform::UniformAssignor;

/// The order in which Kafka's assignors visit the members of a group: each static member, by
/// its group instance id, then each dynamic member, by its member id.
///
/// A static member keeps its group instance id when it rejoins with a new member id, so this
/// order keeps its partitions with it.
///
/// Kafka's [`MemberInfo.compareTo`] compares the ids as UTF-16 strings, and this order compares
/// their UTF-8 bytes. The two orders differ only for an id that holds a character above U+FFFF.
///
/// [`MemberInfo.compareTo`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractPartitionAssignor.java#L160-L174
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum MemberOrder<'a> {
    Static(&'a str),
    Dynamic(&'a str),
}

impl<'a> MemberOrder<'a> {
    fn of(member: &'a JoinGroupResponseMember) -> Self {
        member
            .group_instance_id
            .as_deref()
            .map_or(Self::Dynamic(member.member_id.as_str()), Self::Static)
    }
}

#[derive(Clone, Default, Eq, Hash, Debug, Ord, PartialEq, PartialOrd)]
struct Topition {
    topic: String,
    partition: i32,
}

impl From<&MetadataResponse> for BTreeSet<Topition> {
    fn from(value: &MetadataResponse) -> Self {
        value
            .topics
            .as_deref()
            .unwrap_or_default()
            .iter()
            .flat_map(|topic| {
                if let Some(name) = topic.name.as_deref() {
                    topic
                        .partitions
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .map(|partition| Topition {
                            topic: name.into(),
                            partition: partition.partition_index,
                        })
                        .collect::<Vec<_>>()
                } else {
                    vec![]
                }
            })
            .collect::<BTreeSet<_>>()
    }
}

/// Returns the partition count of each topic in `metadata` that has partitions and that is in
/// `subscribed`.
///
/// Kafka's assignors leave out a subscribed topic without metadata, as
/// [`AbstractPartitionAssignor.assign`] does.
///
/// [`AbstractPartitionAssignor.assign`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractPartitionAssignor.java#L66-L93
fn partitions_per_topic<'a>(
    metadata: &MetadataResponse,
    subscribed: impl IntoIterator<Item = &'a String>,
) -> BTreeMap<String, i32> {
    let subscribed = subscribed.into_iter().collect::<BTreeSet<_>>();

    metadata
        .topics
        .as_deref()
        .unwrap_or_default()
        .iter()
        .filter_map(|topic| {
            let name = topic.name.as_ref()?;
            let count =
                i32::try_from(topic.partitions.as_deref().unwrap_or_default().len()).ok()?;
            (count > 0 && subscribed.contains(name)).then(|| (name.clone(), count))
        })
        .collect()
}

/// Logs the partition count of each member of `assignment` at info, and the partitions at debug,
/// because a group with many partitions would make one info line too long to read or to ship.
fn log_assignment(assignor: &str, assignment: &BTreeMap<String, Vec<Topition>>) {
    let counts = assignment
        .iter()
        .map(|(member_id, partitions)| (member_id.as_str(), partitions.len()))
        .collect::<BTreeMap<_, _>>();
    tracing::info!(assignor, ?counts, "final assignment");
    tracing::debug!(assignor, ?assignment, "final assignment");
}

/// Encodes the partitions of each member as the assignment that a leader sends in its
/// SyncGroup request.
fn sync_group_assignments(
    assignment: BTreeMap<String, Vec<Topition>>,
) -> Result<Vec<SyncGroupRequestAssignment>, Error> {
    assignment
        .into_iter()
        .map(|(member_id, partitions)| {
            let mut by_topic = BTreeMap::<String, Vec<i32>>::new();
            for partition in partitions {
                by_topic
                    .entry(partition.topic)
                    .or_default()
                    .push(partition.partition);
            }

            Bytes::try_from(
                &MemberAssignment::default()
                    .version(ConsumerProtocolSubscription::V3)
                    .assignment(
                        ConsumerProtocolAssignment::default().assigned_partitions(
                            by_topic
                                .into_iter()
                                .map(|(topic, partitions)| TopicPartition { topic, partitions }),
                        ),
                    ),
            )
            .map(|assignment| {
                SyncGroupRequestAssignment::default()
                    .member_id(member_id)
                    .assignment(assignment)
            })
        })
        .collect()
}
