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
};

use crate::consumer::TopicPartition;

/// One partition of a topic, as a consumer group assigns it to a member.
///
/// The order is the order of Kafka's [`COMPARATOR`] for a member's partitions: by topic, then by
/// index.
///
/// [`COMPARATOR`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L100
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Partition {
    pub topic: String,
    pub index: i32,
}

impl Partition {
    pub fn new(topic: impl Into<String>, index: i32) -> Self {
        Self {
            topic: topic.into(),
            index,
        }
    }

    /// Returns each partition of `grouped`, which lists the partitions of each topic, as the
    /// consumer protocol does.
    pub(super) fn ungroup(grouped: &[TopicPartition]) -> BTreeSet<Self> {
        grouped
            .iter()
            .flat_map(|topic| {
                topic
                    .partitions
                    .iter()
                    .map(|index| Self::new(topic.topic.clone(), *index))
            })
            .collect()
    }

    /// Returns `partitions` grouped by topic, as the consumer protocol lists them, in the order
    /// of the partitions.
    pub(super) fn group<'a>(partitions: impl IntoIterator<Item = &'a Self>) -> Vec<TopicPartition> {
        let mut by_topic = BTreeMap::<&str, Vec<i32>>::new();
        for partition in partitions {
            by_topic
                .entry(partition.topic.as_str())
                .or_default()
                .push(partition.index);
        }

        by_topic
            .into_iter()
            .map(|(topic, partitions)| TopicPartition {
                topic: topic.into(),
                partitions,
            })
            .collect()
    }
}

impl fmt::Display for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.topic, self.index)
    }
}
