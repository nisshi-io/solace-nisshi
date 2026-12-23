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

//! Kafka answers `-3` with the lowest offset among records with the largest timestamp
//! ([UnifiedLog.scala#L1379-L1390]).
//!
//! [UnifiedLog.scala#L1379-L1390]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/log/UnifiedLog.scala#L1379-L1390

use nisshi_broker::{Error, Result};
use nisshi_sans_io::{
    Compression, DeleteRecordsRequest, ErrorCode, FetchRequest, IsolationLevel, ListOffset,
    NULL_TOPIC_ID, RequestInput,
    create_topics_request::CreatableTopicConfig,
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
    fetch_request::{FetchPartition, FetchTopic},
    record::inflated,
};
use nisshi_storage::{
    DeleteRecordsService, FetchService, FetchValidationLayer, Storage, message_timestamp_type,
};
use rama::{Layer as _, Service as _, extensions::Extensions};

use crate::{
    list_offsets::{an_hour_ago, batch, create_topic, produce},
    list_offsets_route::{Answer, Lookup, list_offsets},
};

/// The first version that has `-3`, the version that has `-4` too, and the version that has all
/// three timestamps.
const VERSIONS_WITH_MAX_TIMESTAMP: [i16; 3] = [7, 8, 9];

#[derive(Clone, Copy, Debug)]
struct FetchedRecord {
    offset: i64,
    timestamp: i64,
}

/// Returns the offset and timestamp of each record of partition 0 of `topic`, as a fetch from
/// offset 0 returns them.
async fn fetched_timestamps<G>(storage: &G, topic: &str) -> Result<Vec<FetchedRecord>>
where
    G: Storage + Clone,
{
    let response = FetchValidationLayer::new()
        .layer(FetchService {
            storage: storage.clone(),
        })
        .serve(RequestInput {
            request: FetchRequest::default()
                .max_wait_ms(0)
                .min_bytes(1)
                .max_bytes(Some(1024 * 1024))
                .isolation_level(Some(IsolationLevel::ReadUncommitted.into()))
                .topics(Some(vec![
                    FetchTopic::default()
                        .topic(Some(topic.into()))
                        .topic_id(Some(NULL_TOPIC_ID))
                        .partitions(Some(vec![
                            FetchPartition::default()
                                .partition(0)
                                .current_leader_epoch(Some(-1))
                                .fetch_offset(0)
                                .last_fetched_epoch(Some(-1))
                                .log_start_offset(Some(-1))
                                .partition_max_bytes(1024 * 1024)
                                .replica_directory_id(None),
                        ])),
                ])),
            extensions: Extensions::default(),
        })
        .await?;

    let mut records = vec![];

    for partition in response
        .responses
        .unwrap_or_default()
        .into_iter()
        .flat_map(|topic| topic.partitions.unwrap_or_default())
    {
        assert_eq!(ErrorCode::None, ErrorCode::try_from(partition.error_code)?);

        for deflated in partition
            .records
            .map(|frame| frame.batches)
            .unwrap_or_default()
        {
            let inflated = inflated::Batch::try_from(deflated)?;

            for record in &inflated.records {
                records.push(FetchedRecord {
                    offset: inflated.base_offset + i64::from(record.offset_delta),
                    timestamp: inflated.record_timestamp(record),
                });
            }
        }
    }

    Ok(records)
}

/// Returns the answer to `-3` at each version in [`VERSIONS_WITH_MAX_TIMESTAMP`].
async fn max_timestamp_at_each_version<G>(storage: &G, topic: &str) -> Result<Vec<Answer>>
where
    G: Storage + Clone,
{
    let mut answers = vec![];

    for api_version in VERSIONS_WITH_MAX_TIMESTAMP {
        answers.extend(
            list_offsets(
                storage.clone(),
                api_version,
                IsolationLevel::ReadUncommitted,
                topic,
                &[Lookup {
                    partition: 0,
                    timestamp: ListOffset::MAX_TIMESTAMP,
                }],
            )
            .await?,
        );
    }

    Ok(answers)
}

/// The record with the largest timestamp is in the middle of the first batch, and a later batch
/// has a smaller timestamp, so neither the first nor the last record is the answer.
pub async fn answers_the_record_with_the_largest_timestamp<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;

    let base_offsets = produce(
        &storage,
        &topic,
        vec![
            batch(Compression::None, &[time + 1, time + 5, time + 3])?,
            batch(Compression::None, &[time + 2])?,
        ],
    )
    .await?;
    assert_eq!(vec![0, 3], base_offsets);

    assert_eq!(
        vec![Answer::found(1, time + 5); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );

    Ok(())
}

pub async fn records_without_timestamps_answer_the_first_offset<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    _ = produce(&storage, &topic, vec![batch(Compression::None, &[-1, -1])?]).await?;
    assert_eq!(
        vec![Answer::found(0, -1); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );
    Ok(())
}

/// Two records in two batches have the largest timestamp, and the one with the lower offset is
/// the answer.
pub async fn a_tie_answers_the_lowest_offset<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;

    _ = produce(
        &storage,
        &topic,
        vec![
            batch(Compression::None, &[time + 1, time + 5])?,
            batch(Compression::None, &[time + 5, time + 2])?,
        ],
    )
    .await?;

    assert_eq!(
        vec![Answer::found(1, time + 5); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );

    Ok(())
}

/// The record with the largest timestamp is in the middle of a compressed batch.
pub async fn a_compressed_batch_answers_its_record_with_the_largest_timestamp<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;

    _ = produce(
        &storage,
        &topic,
        vec![batch(Compression::Lz4, &[time, time + 9, time + 4])?],
    )
    .await?;

    assert_eq!(
        vec![Answer::found(1, time + 9); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );

    Ok(())
}

/// On a `LogAppendTime` topic, each record has its batch's append time, so the answer is the first
/// record of the earliest batch with the largest append time. The case reads the append times
/// back with a fetch, because two batches can get the same append time.
pub async fn a_log_append_time_topic_answers_the_first_record_with_the_latest_append_time<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(
        cluster_id,
        broker_id,
        &storage,
        &[CreatableTopicConfig::default()
            .name(message_timestamp_type::KEY.into())
            .value(Some("LogAppendTime".into()))],
    )
    .await?;
    let time = an_hour_ago()?;

    // The create times decrease, so the answer comes from the append times, not the create times.
    _ = produce(
        &storage,
        &topic,
        vec![
            batch(Compression::None, &[time + 9, time + 8])?,
            batch(Compression::None, &[time + 2, time + 1])?,
        ],
    )
    .await?;

    let fetched = fetched_timestamps(&storage, &topic).await?;
    assert_eq!(4, fetched.len(), "{fetched:?}");

    let largest = fetched
        .iter()
        .map(|record| record.timestamp)
        .max()
        .ok_or_else(|| Error::Message("no record".into()))?;
    let FetchedRecord { offset, timestamp } = fetched
        .iter()
        .find(|record| record.timestamp == largest)
        .copied()
        .ok_or_else(|| Error::Message("no record".into()))?;

    // A batch gets one append time, and the produce stamps it at or after the case's clock.
    assert!(timestamp > time + 9, "{fetched:?}");
    assert!(offset == 0 || offset == 2, "{fetched:?}");

    assert_eq!(
        vec![Answer::found(offset, timestamp); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );

    Ok(())
}

pub async fn an_empty_partition_answers_no_offset<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;

    assert_eq!(
        vec![Answer::not_found(); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );

    Ok(())
}

/// DeleteRecords removes the record with the largest timestamp, and the answer is the record with
/// the largest timestamp of those left.
pub async fn after_delete_records_answers_the_largest_timestamp_left<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;

    _ = produce(
        &storage,
        &topic,
        vec![
            batch(Compression::None, &[time + 1, time + 9])?,
            batch(Compression::None, &[time + 3, time + 7, time + 2])?,
        ],
    )
    .await?;

    delete_before(storage.clone(), &topic, 2).await?;
    assert_eq!(
        vec![Answer::found(3, time + 7); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );

    Ok(())
}

async fn delete_before<G: Storage + Clone>(storage: G, topic: &str, low: i64) -> Result<()> {
    let response = DeleteRecordsService { storage }
        .serve(RequestInput {
            request: DeleteRecordsRequest::default().topics(Some(vec![
                DeleteRecordsTopic::default()
                    .name(topic.into())
                    .partitions(Some(vec![
                        DeleteRecordsPartition::default()
                            .partition_index(0)
                            .offset(low),
                    ])),
            ])),
            extensions: Extensions::default(),
        })
        .await?;

    let deleted = response
        .topics
        .unwrap_or_default()
        .into_iter()
        .flat_map(|topic| topic.partitions.unwrap_or_default())
        .collect::<Vec<_>>();
    assert_eq!(1, deleted.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(deleted[0].error_code)?);
    assert_eq!(low, deleted[0].low_watermark);

    Ok(())
}

pub async fn a_log_start_inside_a_batch_keeps_its_remaining_records<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;
    _ = produce(
        &storage,
        &topic,
        vec![
            batch(Compression::None, &[time + 9, time + 7])?,
            batch(Compression::None, &[time + 3])?,
        ],
    )
    .await?;
    delete_before(storage.clone(), &topic, 1).await?;
    assert_eq!(
        vec![Answer::found(1, time + 7); 3],
        max_timestamp_at_each_version(&storage, &topic).await?
    );
    Ok(())
}

pub async fn an_unknown_partition_answers_unknown_topic_or_partition<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;

    assert_eq!(
        vec![Answer::error(ErrorCode::UnknownTopicOrPartition)],
        list_offsets(
            storage,
            7,
            IsolationLevel::ReadUncommitted,
            &topic,
            &[Lookup {
                partition: 2,
                timestamp: ListOffset::MAX_TIMESTAMP
            }],
        )
        .await?
    );

    Ok(())
}
