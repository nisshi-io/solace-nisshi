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

//! Cases about Fetch byte limits and the leader epoch a consumer uses to check its position.

pub mod fetch_limits;
pub mod leader_epoch;

use bytes::Bytes;
use nisshi_broker::Result;
use nisshi_sans_io::{
    FetchRequest, FetchResponse, IsolationLevel, NULL_TOPIC_ID, RequestInput,
    fetch_request::{FetchPartition, FetchTopic},
    record::{Record, deflated, inflated},
};
use nisshi_storage::{FetchService, FetchValidationLayer, Storage};
use rama::{Layer as _, Service as _, extensions::Extensions};

use crate::random;

fn single_record_batch() -> Result<deflated::Batch> {
    Ok(inflated::Batch::builder()
        .record(Record::builder().value(Some(Bytes::copy_from_slice(
            random::alphanumeric_string(15).as_bytes(),
        ))))
        .build()
        .and_then(TryInto::try_into)?)
}

/// Fetch through [`FetchService`], one entry per `(partition, fetch_offset)`,
/// with the given `min_bytes`, `max_bytes` and `partition_max_bytes`.
async fn fetch_offsets_within<G>(
    sc: &G,
    topic: &str,
    partitions: &[(i32, i64)],
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    partition_max_bytes: i32,
) -> Result<FetchResponse>
where
    G: Storage + Clone,
{
    FetchValidationLayer::new()
        .layer(FetchService {
            storage: sc.clone(),
        })
        .serve(RequestInput {
            request: FetchRequest::default()
                .max_wait_ms(max_wait_ms)
                .min_bytes(min_bytes)
                .max_bytes(Some(max_bytes))
                .isolation_level(Some((&IsolationLevel::ReadUncommitted).into()))
                .topics(Some(
                    [FetchTopic::default()
                        .topic(Some(topic.into()))
                        .topic_id(Some(NULL_TOPIC_ID))
                        .partitions(Some(
                            partitions
                                .iter()
                                .map(|(partition, fetch_offset)| {
                                    FetchPartition::default()
                                        .partition(*partition)
                                        .current_leader_epoch(Some(-1))
                                        .fetch_offset(*fetch_offset)
                                        .last_fetched_epoch(Some(-1))
                                        .log_start_offset(Some(-1))
                                        .partition_max_bytes(partition_max_bytes)
                                })
                                .collect(),
                        ))]
                    .into(),
                )),
            extensions: Extensions::default(),
        })
        .await
        .map_err(Into::into)
}

/// The partition answers in a fetch response, in request order.
fn partition_data(response: FetchResponse) -> Vec<nisshi_sans_io::fetch_response::PartitionData> {
    response
        .responses
        .unwrap_or_default()
        .into_iter()
        .flat_map(|topic| topic.partitions.unwrap_or_default())
        .collect()
}
