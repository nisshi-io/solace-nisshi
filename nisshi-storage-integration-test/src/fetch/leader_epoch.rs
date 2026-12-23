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

//! Cases about the partition leader epoch that a consumer checks its position with (KIP-320):
//! the epoch that Fetch sets on each batch, and the end offset that OffsetForLeaderEpoch answers
//! for an epoch.
//!
//! Every partition has one epoch, [`LEADER_EPOCH`], as a Kafka partition has before its first
//! leader change. Kafka's leader sets its epoch on each batch that it appends, and
//! OffsetForLeaderEpoch returns the log end for that epoch. For -1 or an epoch above the leader
//! epoch, it returns epoch -1 and end offset -1. For an epoch below -1, it returns that epoch
//! and the log start ([LeaderEpochFileCache.java#L286-L320]).
//!
//! An engine either sends Fetch the batches that it stored, as the in-memory and S3 engines do,
//! or the records that it stored, which Fetch builds into batches, as the PostgreSQL and SQLite
//! engines do. The cases run on both kinds.
//!
//! [LeaderEpochFileCache.java#L286-L320]: https://github.com/apache/kafka/blob/3.9.1/storage/src/main/java/org/apache/kafka/storage/internals/epoch/LeaderEpochFileCache.java#L286-L320

use nisshi_broker::{Error, Result};
use nisshi_sans_io::{
    ErrorCode, OffsetForLeaderEpochRequest, RequestInput,
    offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic},
    record::deflated,
};
use nisshi_storage::{
    LEADER_EPOCH, OffsetCommitRequest, OffsetForLeaderEpochService, Storage, Topition,
};
use rama::{Service as _, extensions::Extensions};

use crate::{
    commit_metadata::{self, Committed, METADATA, PARTITION},
    fetch, random,
};

/// Each batch that Fetch returns has the partition's leader epoch, although its producer wrote
/// epoch 5. On engines that store whole batches, replacing only the default epoch (-1)
/// would leave epoch 5 intact.
pub async fn fetch_returns_each_batch_at_the_leader_epoch<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;
    let high_watermark = produce(&storage, &topic, 3).await?;
    assert_eq!(3, high_watermark);

    let batches = fetch_batches(&storage, &topic, 0).await?;
    assert!(!batches.is_empty());

    for batch in batches {
        assert_eq!(LEADER_EPOCH, batch.partition_leader_epoch, "{batch:?}");
    }

    Ok(())
}

/// The leader epoch answers the log end, which is the high watermark, also on an empty partition.
pub async fn the_leader_epoch_answers_the_log_end<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;

    assert_eq!(
        vec![answer(ErrorCode::None, LEADER_EPOCH, 0)],
        end_offsets(
            &storage,
            &topic,
            &[asked(PARTITION, Some(LEADER_EPOCH), LEADER_EPOCH)]
        )
        .await?
    );

    let high_watermark = produce(&storage, &topic, 3).await?;

    assert_eq!(
        vec![
            answer(ErrorCode::None, LEADER_EPOCH, high_watermark),
            answer(ErrorCode::None, LEADER_EPOCH, high_watermark),
        ],
        end_offsets(
            &storage,
            &topic,
            &[
                asked(PARTITION, Some(LEADER_EPOCH), LEADER_EPOCH),
                // Versions 0 and 1 have no current leader epoch.
                asked(PARTITION, None, LEADER_EPOCH),
            ]
        )
        .await?
    );

    Ok(())
}

/// For -1 or an epoch above the leader epoch, OffsetForLeaderEpoch returns epoch -1 and end
/// offset -1. For an epoch below -1, it returns that epoch and the log start.
pub async fn minus_one_or_an_epoch_above_the_leader_epoch_returns_no_end_offset<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;
    _ = produce(&storage, &topic, 2).await?;

    assert_eq!(
        vec![
            answer(ErrorCode::None, -1, -1),
            answer(ErrorCode::None, -1, -1),
            answer(ErrorCode::None, -2, 0),
        ],
        end_offsets(
            &storage,
            &topic,
            &[
                asked(PARTITION, Some(LEADER_EPOCH), LEADER_EPOCH + 1),
                asked(PARTITION, Some(LEADER_EPOCH), -1),
                asked(PARTITION, Some(LEADER_EPOCH), -2),
            ]
        )
        .await?
    );

    Ok(())
}

/// A current leader epoch below the partition's is fenced, and one above it is unknown. A current
/// leader epoch of -1 is not checked.
pub async fn the_current_leader_epoch_is_checked<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;
    let high_watermark = produce(&storage, &topic, 1).await?;

    assert_eq!(
        vec![
            answer(ErrorCode::FencedLeaderEpoch, -1, -1),
            answer(ErrorCode::UnknownLeaderEpoch, -1, -1),
            answer(ErrorCode::None, LEADER_EPOCH, high_watermark),
        ],
        end_offsets(
            &storage,
            &topic,
            &[
                asked(PARTITION, Some(LEADER_EPOCH - 2), LEADER_EPOCH),
                asked(PARTITION, Some(LEADER_EPOCH + 1), LEADER_EPOCH),
                asked(PARTITION, Some(-1), LEADER_EPOCH),
            ]
        )
        .await?
    );

    Ok(())
}

/// A partition that does not exist answers `UNKNOWN_TOPIC_OR_PARTITION`, also when its current
/// leader epoch would be unknown, because Kafka finds the partition before it checks the epoch
/// ([ReplicaManager.scala#L2585-L2611]).
///
/// [ReplicaManager.scala#L2585-L2611]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/ReplicaManager.scala#L2585-L2611
pub async fn an_unknown_partition_is_unknown_before_its_epoch_is_checked<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;

    assert_eq!(
        vec![
            answer(ErrorCode::UnknownTopicOrPartition, -1, -1),
            answer(ErrorCode::UnknownTopicOrPartition, -1, -1),
        ],
        end_offsets(
            &storage,
            &topic,
            &[
                asked(PARTITION + 1, Some(LEADER_EPOCH + 1), LEADER_EPOCH),
                asked(PARTITION + 1, Some(LEADER_EPOCH), LEADER_EPOCH),
            ]
        )
        .await?
    );

    let unknown_topic = random::alphanumeric_string(15);

    assert_eq!(
        vec![answer(ErrorCode::UnknownTopicOrPartition, -1, -1)],
        end_offsets(
            &storage,
            &unknown_topic,
            &[asked(PARTITION, Some(LEADER_EPOCH), LEADER_EPOCH)]
        )
        .await?
    );

    Ok(())
}

/// A consumer commits the epoch of the last batch that it read, reads the commit back when it
/// starts, and checks its position with that epoch. The check answers an end offset at or after
/// the committed offset, so the consumer keeps its position.
pub async fn a_committed_epoch_from_a_fetch_validates_its_offset<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;
    let high_watermark = produce(&storage, &topic, 3).await?;

    let last_batch = fetch_batches(&storage, &topic, 0)
        .await?
        .pop()
        .ok_or_else(|| Error::Message(format!("{topic} returned no batch")))?;
    let position = last_batch.max_offset() + 1;
    let epoch = last_batch.partition_leader_epoch;

    let group_id = random::alphanumeric_string(15);
    commit_metadata::offset_commit(
        &storage,
        &group_id,
        &topic,
        OffsetCommitRequest {
            offset: position,
            leader_epoch: Some(epoch),
            timestamp: None,
            metadata: Some(METADATA.into()),
        },
    )
    .await?;

    commit_metadata::assert_fetched(
        storage.clone(),
        &group_id,
        &topic,
        &Committed::new(position, LEADER_EPOCH, METADATA),
    )
    .await?;

    let answers = end_offsets(
        &storage,
        &topic,
        &[asked(PARTITION, Some(LEADER_EPOCH), epoch)],
    )
    .await?;
    assert_eq!(
        vec![answer(ErrorCode::None, LEADER_EPOCH, high_watermark)],
        answers
    );
    assert!(position <= answers[0].end_offset);

    Ok(())
}

/// A partition of an OffsetForLeaderEpoch request.
struct Asked {
    partition: i32,
    current_leader_epoch: Option<i32>,
    leader_epoch: i32,
}

fn asked(partition: i32, current_leader_epoch: Option<i32>, leader_epoch: i32) -> Asked {
    Asked {
        partition,
        current_leader_epoch,
        leader_epoch,
    }
}

/// What OffsetForLeaderEpoch answered for a partition.
#[derive(Debug, Eq, PartialEq)]
struct Answer {
    error_code: ErrorCode,
    leader_epoch: i32,
    end_offset: i64,
}

fn answer(error_code: ErrorCode, leader_epoch: i32, end_offset: i64) -> Answer {
    Answer {
        error_code,
        leader_epoch,
        end_offset,
    }
}

/// Produces `count` batches of one record each to the partition, and returns the high watermark.
async fn produce<G>(storage: &G, topic: &str, count: usize) -> Result<i64>
where
    G: Storage,
{
    let topition = Topition::new(topic.to_owned(), PARTITION);

    for _ in 0..count {
        let mut batch = fetch::single_record_batch()?;
        batch.partition_leader_epoch = 5;

        _ = storage.produce(None, &topition, batch).await?;
    }

    Ok(storage.offset_stage(&topition).await?.high_watermark())
}

/// Returns the batches with records that [`nisshi_storage::FetchService`] sends for the
/// partition at `fetch_offset`.
async fn fetch_batches<G>(
    storage: &G,
    topic: &str,
    fetch_offset: i64,
) -> Result<Vec<deflated::Batch>>
where
    G: Storage + Clone,
{
    let partitions = fetch::partition_data(
        fetch::fetch_offsets_within(
            storage,
            topic,
            &[(PARTITION, fetch_offset)],
            500,
            1,
            1024 * 1024,
            1024 * 1024,
        )
        .await?,
    );
    assert_eq!(1, partitions.len());
    assert_eq!(
        ErrorCode::None,
        ErrorCode::try_from(partitions[0].error_code)?
    );

    // The PostgreSQL and SQLite engines can return an empty batch before the records.
    Ok(partitions[0]
        .records
        .as_ref()
        .map(|frame| frame.batches.clone())
        .unwrap_or_default()
        .into_iter()
        .filter(|batch| batch.record_count > 0)
        .collect())
}

/// Sends one OffsetForLeaderEpoch request for `partitions` of `topic`, as a consumer does, and
/// returns the answers in the order of the request.
async fn end_offsets<G>(storage: &G, topic: &str, partitions: &[Asked]) -> Result<Vec<Answer>>
where
    G: Storage + Clone,
{
    let response = OffsetForLeaderEpochService {
        storage: storage.clone(),
    }
    .serve(RequestInput {
        request: OffsetForLeaderEpochRequest::default()
            .replica_id(Some(-1))
            .topics(Some(vec![
                OffsetForLeaderTopic::default()
                    .topic(topic.into())
                    .partitions(Some(
                        partitions
                            .iter()
                            .map(|asked| {
                                OffsetForLeaderPartition::default()
                                    .partition(asked.partition)
                                    .current_leader_epoch(asked.current_leader_epoch)
                                    .leader_epoch(asked.leader_epoch)
                            })
                            .collect(),
                    )),
            ])),
        extensions: Extensions::default(),
    })
    .await?;

    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len());
    assert_eq!(topic, topics[0].topic);

    topics[0]
        .partitions
        .iter()
        .flatten()
        .map(|partition| {
            Ok(Answer {
                error_code: ErrorCode::try_from(partition.error_code)?,
                leader_epoch: partition.leader_epoch.unwrap_or(-1),
                end_offset: partition.end_offset,
            })
        })
        .collect()
}
