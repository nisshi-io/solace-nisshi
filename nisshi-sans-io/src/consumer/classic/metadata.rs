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

use tracing::{debug, warn};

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
    /// The newest leader epoch of each partition, by topic and partition index, with the
    /// topic's id: Kafka's `lastSeenLeaderEpochs`. The cache keeps it while the consumer wants
    /// the topic, also after a response leaves the topic out, so that a delayed response with
    /// the same id does not bring back an older leader. It holds only the partitions of the
    /// last response that named the topic.
    last_seen_epochs: BTreeMap<String, ([u8; 16], BTreeMap<i32, i32>)>,
}

/// The topics of a Metadata response that the cache did not take, with their errors.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct RefusedTopics {
    /// The topics refused with `TOPIC_AUTHORIZATION_FAILED`.
    pub(super) unauthorized: BTreeSet<String>,
    /// The topics refused with `INVALID_TOPIC_EXCEPTION`.
    pub(super) invalid: BTreeSet<String>,
}

impl MetadataCache {
    /// Forgets every topic that `wanted` does not name, with its leader epochs, as Kafka's
    /// `retainTopic` prunes them.
    pub(super) fn retain(&mut self, wanted: &BTreeSet<String>) {
        self.topics.retain(|topic, _| wanted.contains(topic));
        self.last_seen_epochs
            .retain(|topic, _| wanted.contains(topic));
    }

    /// Updates the cache from `response` to a request for the topics `requested`. A topic of
    /// `requested` that the response leaves out, or refuses, is unknown afterwards.
    ///
    /// A partition whose leader epoch is older than the newest that the cache has seen keeps
    /// its cached leader, or has none, unless the topic has a new id, as Kafka's
    /// [`updateLatestMetadata`] does.
    ///
    /// Returns the topics that the response refuses with `TOPIC_AUTHORIZATION_FAILED` or
    /// `INVALID_TOPIC_EXCEPTION`.
    ///
    /// [`updateLatestMetadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/Metadata.java#L563-L595
    pub(super) fn update(
        &mut self,
        response: &MetadataResponse,
        requested: &BTreeSet<String>,
    ) -> RefusedTopics {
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

        let mut previous = BTreeMap::new();
        for topic in requested {
            if let Some(metadata) = self.topics.remove(topic) {
                _ = previous.insert(topic.as_str(), metadata);
            }
        }

        let mut refused = RefusedTopics::default();

        for topic in response.topics.as_deref().unwrap_or_default() {
            let Some(name) = topic.name.as_ref().filter(|name| requested.contains(*name)) else {
                continue;
            };

            match ErrorCode::try_from(topic.error_code) {
                Ok(ErrorCode::None) => {
                    let id = topic.topic_id.unwrap_or(NULL_TOPIC_ID);
                    let previous = previous.get(name.as_str());
                    let (seen_id, seen) = self
                        .last_seen_epochs
                        .remove(name.as_str())
                        .unwrap_or_default();
                    let id_changed = id != NULL_TOPIC_ID && seen_id != id;
                    let mut epochs = BTreeMap::new();

                    let leaders = topic
                        .partitions
                        .as_deref()
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|partition| {
                            let leader = (partition.leader_id >= 0).then_some(partition.leader_id);
                            let epoch = partition.leader_epoch.filter(|epoch| *epoch >= 0);
                            let index = partition.partition_index;
                            let latest = latest_leader(
                                Latest {
                                    topic: name,
                                    index,
                                    fresh: (leader, epoch),
                                    id_changed,
                                    previous,
                                },
                                &seen,
                                &mut epochs,
                            );
                            latest.map(|latest| (index, latest))
                        })
                        .collect();

                    if !epochs.is_empty() {
                        _ = self.last_seen_epochs.insert(name.clone(), (id, epochs));
                    }
                    _ = self
                        .topics
                        .insert(name.clone(), TopicMetadata { id, leaders });
                }

                Ok(ErrorCode::TopicAuthorizationFailed) => {
                    _ = refused.unauthorized.insert(name.clone())
                }

                Ok(ErrorCode::InvalidTopicException) => _ = refused.invalid.insert(name.clone()),

                _ => {}
            }
        }

        refused
    }

    /// Returns whether the last Metadata response named the broker `node_id`.
    pub(super) fn knows_broker(&self, node_id: i32) -> bool {
        self.brokers.contains_key(&node_id)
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

/// A partition of a Metadata response, with what the cache knew of its topic.
struct Latest<'a> {
    topic: &'a str,
    index: i32,
    /// The leader and the epoch of the partition in the response.
    fresh: (Option<i32>, Option<i32>),
    /// Set when the response gives the topic a new id.
    id_changed: bool,
    /// The topic as the cache had it before the response.
    previous: Option<&'a TopicMetadata>,
}

/// Returns the leader and epoch of `partition` to keep: its fresh ones when their epoch is not
/// older than the newest in `seen`, or when the topic has a new id, and the cached ones, if
/// any, otherwise. Records the newest epoch of the partition in `epochs`.
fn latest_leader(
    partition: Latest<'_>,
    seen: &BTreeMap<i32, i32>,
    epochs: &mut BTreeMap<i32, i32>,
) -> Option<(Option<i32>, Option<i32>)> {
    let Latest {
        topic,
        index,
        fresh,
        id_changed,
        previous,
    } = partition;

    let Some(epoch) = fresh.1 else {
        return Some(fresh);
    };

    match seen.get(&index) {
        Some(seen) if epoch < *seen && !id_changed => {
            debug!(
                topic,
                partition = index,
                epoch,
                seen,
                "keeping the cached leader of a partition over an older epoch"
            );
            _ = epochs.insert(index, *seen);
            previous.and_then(|previous| previous.leaders.get(&index).copied())
        }
        _ => {
            _ = epochs.insert(index, epoch);
            Some(fresh)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata_response::{
        MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
    };

    const TOPIC: &str = "topic";

    /// A Metadata response for partition 0 of [`TOPIC`], with the id `id`, led by `leader` in
    /// `epoch`.
    fn response(id: u8, leader: i32, epoch: i32) -> MetadataResponse {
        MetadataResponse::default()
            .brokers(Some(
                [1, 2]
                    .into_iter()
                    .map(|node_id| {
                        MetadataResponseBroker::default()
                            .node_id(node_id)
                            .host("localhost".into())
                            .port(9092)
                    })
                    .collect(),
            ))
            .topics(Some(vec![
                MetadataResponseTopic::default()
                    .name(Some(TOPIC.into()))
                    .topic_id(Some([id; 16]))
                    .partitions(Some(vec![
                        MetadataResponsePartition::default()
                            .partition_index(0)
                            .leader_id(leader)
                            .leader_epoch(Some(epoch)),
                    ])),
            ]))
    }

    fn leader(cache: &MetadataCache) -> Option<(i32, Option<i32>)> {
        cache
            .leader(&Partition::new(TOPIC, 0))
            .map(|leader| (leader.node_id, leader.epoch))
    }

    /// Kafka's [`testRejectOldMetadata`] and [`testEpochUpdateAfterTopicDeletion`]: a delayed
    /// response with an older leader epoch keeps the newer leader, and a topic with a new id
    /// starts afresh.
    ///
    /// [`testRejectOldMetadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/MetadataTest.java#L465-L519
    /// [`testEpochUpdateAfterTopicDeletion`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/MetadataTest.java#L399-L422
    #[test]
    fn older_leader_epoch_keeps_the_newer_leader() {
        let requested = BTreeSet::from([TOPIC.to_owned()]);
        let mut cache = MetadataCache::default();

        _ = cache.update(&response(1, 2, 5), &requested);
        assert_eq!(Some((2, Some(5))), leader(&cache));

        _ = cache.update(&response(1, 1, 4), &requested);
        assert_eq!(Some((2, Some(5))), leader(&cache));

        _ = cache.update(&response(1, 1, 6), &requested);
        assert_eq!(Some((1, Some(6))), leader(&cache));

        // A response without the topic forgets its leader, but not its epoch.
        _ = cache.update(&MetadataResponse::default(), &requested);
        assert_eq!(None, leader(&cache));
        _ = cache.update(&response(1, 2, 5), &requested);
        assert_eq!(None, leader(&cache));
        _ = cache.update(&response(1, 1, 6), &requested);
        assert_eq!(Some((1, Some(6))), leader(&cache));

        _ = cache.update(&response(2, 2, 1), &requested);
        assert_eq!(Some((2, Some(1))), leader(&cache));
    }

    /// The cache forgets the epochs of a topic that the consumer no longer wants, as Kafka's
    /// `retainTopic` prunes them, so a broker that names new partitions cannot grow it.
    #[test]
    fn epochs_of_topics_no_longer_wanted_are_forgotten() {
        let requested = BTreeSet::from([TOPIC.to_owned()]);
        let mut cache = MetadataCache::default();
        _ = cache.update(&response(1, 2, 5), &requested);
        assert!(!cache.last_seen_epochs.is_empty());

        cache.retain(&BTreeSet::new());

        assert!(cache.last_seen_epochs.is_empty());
        _ = cache.update(&response(1, 1, 4), &requested);
        assert_eq!(Some((1, Some(4))), leader(&cache));
    }
}
