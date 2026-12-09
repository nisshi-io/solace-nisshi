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

use tracing::warn;

use crate::{ErrorCode, MetadataResponse, NULL_TOPIC_ID, consumer::member::Partition};

/// A broker's address, from a Metadata response.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Broker {
    pub(super) host: String,
    pub(super) port: u16,
}

/// The leader of a partition, with its address and the epoch of its leadership.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Leader {
    pub(super) node_id: i32,
    pub(super) broker: Broker,
    pub(super) epoch: Option<i32>,
}

#[derive(Clone, Debug, Default)]
struct TopicMetadata {
    id: [u8; 16],
    /// The leader and its epoch, by partition index. A partition without a leader has none.
    leaders: BTreeMap<i32, (Option<i32>, Option<i32>)>,
}

/// The metadata that a consumer keeps of its cluster and its topics: Kafka's
/// `ConsumerMetadata`.
#[derive(Clone, Debug, Default)]
pub(super) struct MetadataCache {
    brokers: BTreeMap<i32, Broker>,
    topics: BTreeMap<String, TopicMetadata>,
}

impl MetadataCache {
    /// Forgets every topic that `wanted` does not name.
    pub(super) fn retain(&mut self, wanted: &BTreeSet<String>) {
        self.topics.retain(|topic, _| wanted.contains(topic));
    }

    /// Updates the cache from `response` to a request for the topics `requested`. A topic of
    /// `requested` that the response leaves out, or refuses, is unknown afterwards.
    ///
    /// Returns the topics that the response refuses with `TOPIC_AUTHORIZATION_FAILED`.
    pub(super) fn update(
        &mut self,
        response: &MetadataResponse,
        requested: &BTreeSet<String>,
    ) -> BTreeSet<String> {
        if let Some(brokers) = response.brokers.as_deref() {
            self.brokers = brokers
                .iter()
                .filter_map(|broker| {
                    // The consumer cannot connect to a broker whose port is not a TCP port, so
                    // it treats the broker as unknown, and the partitions it leads as leaderless.
                    let Ok(port) = u16::try_from(broker.port) else {
                        warn!(
                            node_id = broker.node_id,
                            port = broker.port,
                            "ignoring a broker with an invalid port"
                        );
                        return None;
                    };

                    Some((
                        broker.node_id,
                        Broker {
                            host: broker.host.clone(),
                            port,
                        },
                    ))
                })
                .collect();
        }

        for topic in requested {
            _ = self.topics.remove(topic);
        }

        let mut unauthorized = BTreeSet::new();

        for topic in response.topics.as_deref().unwrap_or_default() {
            let Some(name) = topic.name.as_ref().filter(|name| requested.contains(*name)) else {
                continue;
            };

            match ErrorCode::try_from(topic.error_code) {
                Ok(ErrorCode::None) => {
                    let leaders = topic
                        .partitions
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .map(|partition| {
                            let leader = (partition.leader_id >= 0).then_some(partition.leader_id);
                            let epoch = partition.leader_epoch.filter(|epoch| *epoch >= 0);
                            (partition.partition_index, (leader, epoch))
                        })
                        .collect();

                    _ = self.topics.insert(
                        name.clone(),
                        TopicMetadata {
                            id: topic.topic_id.unwrap_or(NULL_TOPIC_ID),
                            leaders,
                        },
                    );
                }

                Ok(ErrorCode::TopicAuthorizationFailed) => _ = unauthorized.insert(name.clone()),

                _ => {}
            }
        }

        unauthorized
    }

    pub(super) fn contains_topic(&self, topic: &str) -> bool {
        self.topics.contains_key(topic)
    }

    /// Returns the leader of `partition`, when the cache knows the leader and its address.
    pub(super) fn leader(&self, partition: &Partition) -> Option<Leader> {
        let (leader, epoch) = self
            .topics
            .get(&partition.topic)?
            .leaders
            .get(&partition.index)?;
        let node_id = (*leader)?;

        self.brokers.get(&node_id).map(|broker| Leader {
            node_id,
            broker: broker.clone(),
            epoch: *epoch,
        })
    }

    /// Returns the id of `topic`, or the null id when the cache does not know one.
    pub(super) fn topic_id(&self, topic: &str) -> [u8; 16] {
        self.topics
            .get(topic)
            .map_or(NULL_TOPIC_ID, |topic| topic.id)
    }
}
