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

//! Cases about what a ListOffsets request answers from an engine's records.

pub mod max_timestamp;
pub mod version_sentinels;

use crate::{broker::register_broker, random::alphanumeric_string};
use bytes::Bytes;
use nisshi_broker::{Error, Result};
use nisshi_sans_io::{
    BatchAttribute, Compression, CreateTopicsRequest, ErrorCode, ProduceRequest, RequestInput,
    create_topics_request::{CreatableTopic, CreatableTopicConfig},
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use nisshi_storage::{CreateTopicsService, CreateTopicsValidationLayer, ProduceService, Storage};
use rama::{Layer as _, Service as _, extensions::Extensions};
use std::time::SystemTime;

/// Registers a broker and creates a topic with two partitions and `configs`, and returns its name.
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
    Ok(nisshi_sans_io::to_timestamp(&SystemTime::now())? - 3_600_000)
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
