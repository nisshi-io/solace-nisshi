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

use crate::{
    ErrorCode, MetadataResponse, NULL_TOPIC_ID,
    consumer::{member::Partition, request::RequestId},
};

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
    /// The id of the Metadata request whose response last set `brokers`.
    brokers_set_by: Option<RequestId>,
    topics: BTreeMap<String, TopicMetadata>,
    /// The id of the Metadata request whose response last set each topic, also one that the
    /// response left out or refused.
    topics_set_by: BTreeMap<String, RequestId>,
    /// The newest leader epoch of each partition, by topic and partition index, with the id of
    /// the topic that the epochs were seen with: Kafka's `lastSeenLeaderEpochs`.
    ///
    /// While the consumer wants a topic and the topic keeps its id, the cache keeps the epoch
    /// of each partition that a response named, also after a later response leaves the topic
    /// or the partition out, so that a delayed response does not bring back an older leader.
    /// As in Kafka, only the partition indices that the broker names bound the map. A topic
    /// with a new id starts afresh, and a partition that a response names without an epoch
    /// forgets its epoch.
    last_seen_epochs: BTreeMap<String, ([u8; 16], BTreeMap<i32, i32>)>,
}

/// The topics that a Metadata response set in the cache, and those of them that it refused.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct MetadataUpdate {
    /// The requested topics that the response set, with their metadata, an error or nothing:
    /// each except those that the response to a later request has set.
    pub(super) topics_set: BTreeSet<String>,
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
        self.topics_set_by.retain(|topic, _| wanted.contains(topic));
        self.last_seen_epochs
            .retain(|topic, _| wanted.contains(topic));
    }

    /// Updates the cache from `response` to the Metadata request `id` for the topics
    /// `requested`. A topic of `requested` that the response leaves out, or refuses, is unknown
    /// afterwards.
    ///
    /// The cache keeps the brokers, and each topic, of the latest request whose response it
    /// has read. Kafka sends one Metadata request at a time, so its responses never arrive out
    /// of order, while the consumer's and the member's requests can.
    ///
    /// A partition whose leader epoch is older than the newest that the cache has seen keeps
    /// its cached leader, or has none, unless the topic has a new id, as Kafka's
    /// [`updateLatestMetadata`] does.
    ///
    /// Returns the topics that the response set, and those of them that it refuses with
    /// `TOPIC_AUTHORIZATION_FAILED` or `INVALID_TOPIC_EXCEPTION`.
    ///
    /// [`updateLatestMetadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/Metadata.java#L557-L602
    pub(super) fn update(
        &mut self,
        id: RequestId,
        response: &MetadataResponse,
        requested: &BTreeSet<String>,
    ) -> MetadataUpdate {
        if let Some(brokers) = response.brokers.as_deref()
            && is_latest(self.brokers_set_by, id)
        {
            self.brokers_set_by = Some(id);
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

        let requested = requested
            .iter()
            .filter(|topic| is_latest(self.topics_set_by.get(*topic).copied(), id))
            .cloned()
            .collect::<BTreeSet<_>>();

        let mut previous = BTreeMap::new();
        for topic in &requested {
            _ = self.topics_set_by.insert(topic.clone(), id);
            if let Some(metadata) = self.topics.remove(topic) {
                _ = previous.insert(topic.as_str(), metadata);
            }
        }

        let mut update = MetadataUpdate::default();

        for topic in response.topics.as_deref().unwrap_or_default() {
            let Some(name) = topic.name.as_ref().filter(|name| requested.contains(*name)) else {
                continue;
            };

            match ErrorCode::try_from(topic.error_code) {
                Ok(ErrorCode::None) => {
                    let response_id = topic.topic_id.unwrap_or(NULL_TOPIC_ID);
                    let (seen_id, seen) = self
                        .last_seen_epochs
                        .remove(name.as_str())
                        .unwrap_or_default();
                    // A topic with a new id starts its epochs afresh. Otherwise each partition
                    // keeps its own last seen epoch, also one that this response leaves out, as
                    // Kafka checks each partition against its own.
                    let mut epochs = if response_id != NULL_TOPIC_ID && response_id != seen_id {
                        BTreeMap::new()
                    } else {
                        seen
                    };
                    // A response without the topic's id keeps the id that the epochs were seen
                    // with.
                    let epochs_id = if response_id == NULL_TOPIC_ID {
                        seen_id
                    } else {
                        response_id
                    };

                    let previous = previous.get(name.as_str());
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
                                    previous,
                                },
                                &mut epochs,
                            );
                            latest.map(|latest| (index, latest))
                        })
                        .collect();

                    if !epochs.is_empty() {
                        _ = self
                            .last_seen_epochs
                            .insert(name.clone(), (epochs_id, epochs));
                    }
                    _ = self.topics.insert(
                        name.clone(),
                        TopicMetadata {
                            id: response_id,
                            leaders,
                        },
                    );
                }

                Ok(ErrorCode::TopicAuthorizationFailed) => {
                    _ = update.unauthorized.insert(name.clone())
                }

                Ok(ErrorCode::InvalidTopicException) => _ = update.invalid.insert(name.clone()),

                _ => {}
            }
        }

        update.topics_set = requested;
        update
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

/// Returns whether the response to the Metadata request `id` is at least as new as the one
/// that last set an entry, `set_by`.
fn is_latest(set_by: Option<RequestId>, id: RequestId) -> bool {
    set_by.is_none_or(|set_by| set_by <= id)
}

/// A partition of a Metadata response, with what the cache knew of its topic.
struct Latest<'a> {
    topic: &'a str,
    index: i32,
    /// The leader and the epoch of the partition in the response.
    fresh: (Option<i32>, Option<i32>),
    /// The topic as the cache had it before the response.
    previous: Option<&'a TopicMetadata>,
}

/// Returns the leader and epoch of a partition to keep: the fresh ones, unless their epoch is
/// older than the partition's last seen epoch in `epochs`, and then the cached ones, if any.
/// Records the fresh epoch in `epochs`, or, for a fresh leader without an epoch, forgets the
/// partition's epoch, as Kafka does for a response from an older broker or with an error.
fn latest_leader(
    partition: Latest<'_>,
    epochs: &mut BTreeMap<i32, i32>,
) -> Option<(Option<i32>, Option<i32>)> {
    let Latest {
        topic,
        index,
        fresh,
        previous,
    } = partition;

    let Some(epoch) = fresh.1 else {
        _ = epochs.remove(&index);
        return Some(fresh);
    };

    match epochs.get(&index).copied() {
        Some(seen) if epoch < seen => {
            debug!(
                topic,
                partition = index,
                epoch,
                seen,
                "keeping the cached leader of a partition over an older epoch"
            );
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
    use crate::{
        consumer::request::RequestIds,
        metadata_response::{
            MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
        },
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

    /// A response like [`response`] with the topic id 1, whose partitions are `partitions`:
    /// each an index, its leader and the leader's epoch.
    fn response_with_partitions(partitions: &[(i32, i32, i32)]) -> MetadataResponse {
        let mut response = response(1, 2, 5);
        if let Some(topic) = response
            .topics
            .as_mut()
            .and_then(|topics| topics.first_mut())
        {
            topic.partitions = Some(
                partitions
                    .iter()
                    .map(|(index, leader, epoch)| {
                        MetadataResponsePartition::default()
                            .partition_index(*index)
                            .leader_id(*leader)
                            .leader_epoch(Some(*epoch))
                    })
                    .collect(),
            );
        }
        response
    }

    /// Returns the leader of partition `index` of [`TOPIC`], with its epoch.
    fn leader(cache: &MetadataCache, index: i32) -> Option<(i32, Option<i32>)> {
        cache
            .leader(&Partition::new(TOPIC, index))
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
        let mut ids = RequestIds::default();
        let mut cache = MetadataCache::default();

        _ = cache.update(ids.allocate(), &response(1, 2, 5), &requested);
        assert_eq!(Some((2, Some(5))), leader(&cache, 0));

        _ = cache.update(ids.allocate(), &response(1, 1, 4), &requested);
        assert_eq!(Some((2, Some(5))), leader(&cache, 0));

        _ = cache.update(ids.allocate(), &response(1, 1, 6), &requested);
        assert_eq!(Some((1, Some(6))), leader(&cache, 0));

        // A response without the topic forgets its leader, but not its epoch.
        _ = cache.update(ids.allocate(), &MetadataResponse::default(), &requested);
        assert_eq!(None, leader(&cache, 0));
        _ = cache.update(ids.allocate(), &response(1, 2, 5), &requested);
        assert_eq!(None, leader(&cache, 0));
        _ = cache.update(ids.allocate(), &response(1, 1, 6), &requested);
        assert_eq!(Some((1, Some(6))), leader(&cache, 0));

        _ = cache.update(ids.allocate(), &response(2, 2, 1), &requested);
        assert_eq!(Some((2, Some(1))), leader(&cache, 0));
    }

    /// Kafka checks each partition against its own last seen epoch ([`updateLatestMetadata`]).
    /// Partition 1 has leader 2 at epoch 5, and the next response leaves it out. A delayed
    /// response then names leader 1 at epoch 4. The cache keeps no leader for partition 1,
    /// because it remembers epoch 5, and a response at epoch 6 sets leader 1.
    ///
    /// [`updateLatestMetadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/Metadata.java#L557-L602
    #[test]
    fn epoch_of_a_partition_left_out_is_kept() {
        let requested = BTreeSet::from([TOPIC.to_owned()]);
        let mut ids = RequestIds::default();
        let mut cache = MetadataCache::default();

        let both = response_with_partitions(&[(0, 2, 5), (1, 2, 5)]);
        _ = cache.update(ids.allocate(), &both, &requested);
        let only_0 = response_with_partitions(&[(0, 2, 5)]);
        _ = cache.update(ids.allocate(), &only_0, &requested);
        assert_eq!(None, leader(&cache, 1));

        let older = response_with_partitions(&[(0, 2, 5), (1, 1, 4)]);
        _ = cache.update(ids.allocate(), &older, &requested);
        assert_eq!(None, leader(&cache, 1));

        let newer = response_with_partitions(&[(0, 2, 5), (1, 1, 6)]);
        _ = cache.update(ids.allocate(), &newer, &requested);
        assert_eq!(Some((1, Some(6))), leader(&cache, 1));
    }

    /// A partition that a response names without a leader epoch forgets its last seen epoch,
    /// as Kafka's [`updateLatestMetadata`] does for an older broker or an error, so a later
    /// response at an older epoch than the one forgotten sets its leader.
    ///
    /// [`updateLatestMetadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/Metadata.java#L596-L601
    #[test]
    fn partition_without_an_epoch_forgets_its_epoch() {
        let requested = BTreeSet::from([TOPIC.to_owned()]);
        let mut ids = RequestIds::default();
        let mut cache = MetadataCache::default();
        _ = cache.update(ids.allocate(), &response(1, 2, 5), &requested);

        let mut without_epoch = response(1, 1, 5);
        if let Some(partition) = without_epoch
            .topics
            .as_mut()
            .and_then(|topics| topics.first_mut())
            .and_then(|topic| topic.partitions.as_mut())
            .and_then(|partitions| partitions.first_mut())
        {
            partition.leader_epoch = None;
        }
        _ = cache.update(ids.allocate(), &without_epoch, &requested);
        assert_eq!(Some((1, None)), leader(&cache, 0));

        _ = cache.update(ids.allocate(), &response(1, 2, 4), &requested);
        assert_eq!(Some((2, Some(4))), leader(&cache, 0));
    }

    /// The response to an earlier Metadata request, read after a later one's, changes neither
    /// the brokers nor the topics that the later one set: here it names only broker 1, and
    /// leaves the topic out.
    #[test]
    fn response_to_an_earlier_request_does_not_replace_a_later_one() {
        let requested = BTreeSet::from([TOPIC.to_owned()]);
        let mut ids = RequestIds::default();
        let earlier = ids.allocate();
        let later = ids.allocate();
        let mut cache = MetadataCache::default();
        _ = cache.update(later, &response(1, 2, 5), &requested);

        let only_broker_1 = MetadataResponse::default().brokers(Some(vec![
            MetadataResponseBroker::default()
                .node_id(1)
                .host("localhost".into())
                .port(9092),
        ]));
        _ = cache.update(earlier, &only_broker_1, &requested);

        assert!(cache.contains_topic(TOPIC));
        assert_eq!(Some((2, Some(5))), leader(&cache, 0));
    }

    /// The consumer requests topics A and B, and then A alone. The response to the second
    /// request arrives first, so the response to the first sets only B, and reports that.
    #[test]
    fn late_response_sets_only_the_topics_that_no_later_response_set() {
        let mut ids = RequestIds::default();
        let earlier = ids.allocate();
        let later = ids.allocate();
        let mut cache = MetadataCache::default();
        let update = cache.update(
            later,
            &MetadataResponse::default(),
            &BTreeSet::from(["a".to_owned()]),
        );
        assert_eq!(BTreeSet::from(["a".to_owned()]), update.topics_set);

        let update = cache.update(
            earlier,
            &MetadataResponse::default(),
            &BTreeSet::from(["a".to_owned(), "b".to_owned()]),
        );
        assert_eq!(BTreeSet::from(["b".to_owned()]), update.topics_set);
    }

    /// The cache forgets the epochs of a topic that the consumer no longer wants, as Kafka's
    /// `retainTopic` prunes them.
    #[test]
    fn epochs_of_topics_no_longer_wanted_are_forgotten() {
        let requested = BTreeSet::from([TOPIC.to_owned()]);
        let mut ids = RequestIds::default();
        let mut cache = MetadataCache::default();
        _ = cache.update(ids.allocate(), &response(1, 2, 5), &requested);
        assert!(!cache.last_seen_epochs.is_empty());

        cache.retain(&BTreeSet::new());

        assert!(cache.last_seen_epochs.is_empty());
        _ = cache.update(ids.allocate(), &response(1, 1, 4), &requested);
        assert_eq!(Some((1, Some(4))), leader(&cache, 0));
    }
}
