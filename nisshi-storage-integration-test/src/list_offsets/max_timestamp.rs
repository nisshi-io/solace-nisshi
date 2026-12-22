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

//! Cases about the timestamps that ListOffsets versions 7 to 9 add: the record with the largest
//! timestamp (`-3`, KIP-734), the earliest local offset (`-4`, KIP-405) and the last tiered offset
//! (`-5`, KIP-1005).
//!
//! Kafka answers `-3` with the record that has the largest timestamp, and with the lowest offset
//! when several records have it ([UnifiedLog.scala#L1379-L1390]). A record's timestamp is the one
//! that a fetch returns: its own on a `CreateTime` topic, and its batch's append time on a
//! `LogAppendTime` topic. Kafka answers `-4` as the earliest offset, and `-5` with offset -1 and
//! leader epoch -1, on a partition without tiered storage. It answers `UNSUPPORTED_VERSION` for a
//! timestamp that the request's version does not have ([KafkaApis.scala#L1163-L1199]).
//!
//! [UnifiedLog.scala#L1379-L1390]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/log/UnifiedLog.scala#L1379-L1390
//! [KafkaApis.scala#L1163-L1199]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L1163-L1199

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use nisshi_broker::{Error, Result};
use nisshi_sans_io::{
    BatchAttribute, Compression, CreateTopicsRequest, DeleteRecordsRequest, ErrorCode,
    FetchRequest, IsolationLevel, NULL_TOPIC_ID, ProduceRequest, RequestInput,
    create_topics_request::{CreatableTopic, CreatableTopicConfig},
    delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic},
    fetch_request::{FetchPartition, FetchTopic},
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use nisshi_storage::{
    CreateTopicsService, CreateTopicsValidationLayer, DeleteRecordsService, FetchService,
    FetchValidationLayer, ProduceService, Storage, message_timestamp_type,
};
use rama::{Layer as _, Service as _, extensions::Extensions};

use crate::{
    broker::register_broker,
    list_offsets_route::{Answer, list_offsets},
    random::alphanumeric_string,
};

const MAX_TIMESTAMP: i64 = -3;

const EARLIEST_LOCAL_TIMESTAMP: i64 = -4;

const LATEST_TIERED_TIMESTAMP: i64 = -5;

/// The first version that has `-3`, the version that has `-4` too, and the version that has all
/// three timestamps.
const VERSIONS_WITH_MAX_TIMESTAMP: [i16; 3] = [7, 8, 9];

/// Registers a broker and creates a topic with two partitions and `configs`, and returns its name.
/// The cases produce to partition 0, and partition 1 stays empty.
async fn create_topic<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: &G,
    configs: &[(&str, &str)],
) -> Result<String>
where
    G: Storage + Clone,
{
    register_broker(cluster_id, broker_id, storage).await?;

    let topic = alphanumeric_string(15);

    let response = CreateTopicsValidationLayer::new()
        .layer(CreateTopicsService {
            storage: storage.clone(),
        })
        .serve(RequestInput {
            request: CreateTopicsRequest::default()
                .validate_only(Some(false))
                .topics(Some(vec![
                    CreatableTopic::default()
                        .name(topic.clone())
                        .num_partitions(2)
                        .replication_factor(1)
                        .assignments(Some([].into()))
                        .configs(Some(
                            configs
                                .iter()
                                .map(|(name, value)| {
                                    CreatableTopicConfig::default()
                                        .name((*name).into())
                                        .value(Some((*value).into()))
                                })
                                .collect(),
                        )),
                ])),
            extensions: Extensions::default(),
        })
        .await?;

    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(topics[0].error_code)?);

    Ok(topic)
}

/// Returns a time an hour before now, in milliseconds, so that every timestamp that a case adds
/// to it is in the past, where Produce accepts it.
fn an_hour_ago() -> Result<i64> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| Error::Message(error.to_string()))?
        .as_millis();

    i64::try_from(now)
        .map(|now| now - 3_600_000)
        .map_err(|error| Error::Message(error.to_string()))
}

/// A `CreateTime` batch with one record at each of `timestamps`, compressed with `compression`.
fn batch(compression: Compression, timestamps: &[i64]) -> Result<deflated::Batch> {
    let base_timestamp = timestamps[0];
    let last_offset_delta =
        i32::try_from(timestamps.len()).map_err(|error| Error::Message(error.to_string()))? - 1;

    let mut builder = inflated::Batch::builder()
        .attributes(BatchAttribute::default().compression(compression).into())
        .base_timestamp(base_timestamp)
        .last_offset_delta(last_offset_delta);

    for (offset_delta, timestamp) in (0..).zip(timestamps) {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset_delta)
                .timestamp_delta(timestamp - base_timestamp)
                .value(Some(Bytes::from_static(b"Lorem ipsum"))),
        );
    }

    builder
        .max_timestamp_of_records()
        .build()
        .and_then(TryInto::try_into)
        .map_err(Into::into)
}

/// Produces `batches` to partition 0 of `topic` through the Produce service, one request each, as
/// a client does, and returns the base offset of each.
async fn produce<G>(storage: &G, topic: &str, batches: Vec<deflated::Batch>) -> Result<Vec<i64>>
where
    G: Storage + Clone,
{
    let mut base_offsets = vec![];

    for batch in batches {
        let response = ProduceService::with_schemas(storage.clone(), None)
            .with_validation()
            .boxed()
            .serve(RequestInput {
                request: ProduceRequest::default().acks(-1).topic_data(Some(vec![
                    TopicProduceData::default()
                        .name(topic.into())
                        .partition_data(Some(vec![
                            PartitionProduceData::default().index(0).records(Some(
                                deflated::Frame {
                                    batches: vec![batch],
                                },
                            )),
                        ])),
                ])),
                extensions: Extensions::default(),
            })
            .await?;

        let partition = response
            .responses
            .unwrap_or_default()
            .into_iter()
            .flat_map(|topic| topic.partition_responses.unwrap_or_default())
            .next()
            .ok_or_else(|| Error::Message("the produce has no partition".into()))?;

        assert_eq!(
            ErrorCode::None,
            ErrorCode::try_from(partition.error_code)?,
            "{partition:?}"
        );
        base_offsets.push(partition.base_offset);
    }

    Ok(base_offsets)
}

/// Returns the offset and timestamp of each record of partition 0 of `topic`, as a fetch from
/// offset 0 returns them.
async fn fetched_timestamps<G>(storage: &G, topic: &str) -> Result<Vec<(i64, i64)>>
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
                records.push((
                    inflated.base_offset + i64::from(record.offset_delta),
                    inflated.record_timestamp(record),
                ));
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
                &[(0, MAX_TIMESTAMP)],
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
pub async fn a_log_append_time_topic_answers_the_first_record_of_the_last_appended_batch<G>(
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
        &[(message_timestamp_type::KEY, "LogAppendTime")],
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
        .map(|(_, timestamp)| *timestamp)
        .max()
        .ok_or_else(|| Error::Message("no record".into()))?;
    let (offset, timestamp) = fetched
        .iter()
        .find(|(_, timestamp)| *timestamp == largest)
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

    let response = DeleteRecordsService {
        storage: storage.clone(),
    }
    .serve(RequestInput {
        request: DeleteRecordsRequest::default().topics(Some(vec![
            DeleteRecordsTopic::default()
                .name(topic.clone())
                .partitions(Some(vec![
                    DeleteRecordsPartition::default()
                        .partition_index(0)
                        .offset(2),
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
    assert_eq!(2, deleted[0].low_watermark);

    assert_eq!(
        vec![Answer::found(3, time + 7); 3],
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
            &[(2, MAX_TIMESTAMP)],
        )
        .await?
    );

    Ok(())
}

/// The partition has no tiered storage, so `-4` answers the earliest offset, and `-5` answers no
/// offset and no leader epoch.
pub async fn earliest_local_and_latest_tiered_answer_as_without_tiered_storage<G>(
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
        vec![batch(Compression::None, &[time, time + 1])?],
    )
    .await?;

    assert_eq!(
        vec![Answer {
            timestamp: -1,
            ..Answer::found(0, time)
        }],
        list_offsets(
            storage.clone(),
            8,
            IsolationLevel::ReadUncommitted,
            &topic,
            &[(0, EARLIEST_LOCAL_TIMESTAMP)],
        )
        .await?
    );

    assert_eq!(
        vec![Answer {
            leader_epoch: -1,
            ..Answer::not_found()
        }],
        list_offsets(
            storage,
            9,
            IsolationLevel::ReadUncommitted,
            &topic,
            &[(0, LATEST_TIERED_TIMESTAMP)],
        )
        .await?
    );

    Ok(())
}

/// Each new timestamp answers `UNSUPPORTED_VERSION` below its version, and a lookup beside it in
/// the same request still answers.
pub async fn a_timestamp_above_the_request_version_answers_unsupported_version<G>(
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
        vec![batch(Compression::None, &[time, time + 1])?],
    )
    .await?;

    // Partition 1 is empty, so its latest offset is 0.
    let latest = Answer {
        timestamp: -1,
        ..Answer::found(0, time)
    };
    let unsupported = Answer::error(ErrorCode::UnsupportedVersion);

    for (api_version, timestamp) in [
        (6, MAX_TIMESTAMP),
        (7, EARLIEST_LOCAL_TIMESTAMP),
        (8, LATEST_TIERED_TIMESTAMP),
    ] {
        assert_eq!(
            vec![unsupported, latest],
            list_offsets(
                storage.clone(),
                api_version,
                IsolationLevel::ReadUncommitted,
                &topic,
                &[(0, timestamp), (1, -1)],
            )
            .await?,
            "v{api_version} {timestamp}"
        );
    }

    Ok(())
}
