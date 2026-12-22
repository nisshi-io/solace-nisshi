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

use std::{collections::BTreeSet, slice};

use futures::{StreamExt as _, stream};
use nisshi_sans_io::{
    ApiKey, ErrorCode, IsolationLevel, ListOffset, ListOffsetsRequest, ListOffsetsResponse,
    RequestInput,
    list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse},
};
use rama::Service;
use tokio::time::Instant;
use tracing::{debug, error, instrument, warn};

use crate::{
    Error, ListOffsetResponse, Result, Storage, StorageOperation, Topition,
    service::{
        read_deadline::{LIST_OFFSETS_READ_DEADLINE, ReadDeadline},
        read_share::{ClientIdentity, ListOffsetsReadShare},
        storage_error_code,
    },
};

/// How many partitions of one ListOffsets request are read from storage at
/// once.
///
/// A storage engine with a connection pool adds its own limit across all
/// requests, where it can size that limit from the pool.
pub const LIST_OFFSETS_CONCURRENCY: usize = 4;

/// How many partitions each per-request warning of a timeout or a storage
/// error names.
const PARTITION_SAMPLE: usize = 8;

/// A [`Service`] using its [`Storage`] taking [`ListOffsetsRequest`] returning [`ListOffsetsResponse`].
/// ```no_run
/// use rama::Service;
/// use nisshi_sans_io::{
///     ErrorCode, IsolationLevel, ListOffset, ListOffsetsRequest,
///     list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
/// };
/// use nisshi_storage::{Error, ListOffsetsService, StorageContainer};
/// use url::Url;
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Error> {
/// const HOST: &str = "localhost";
/// const PORT: i32 = 9092;
/// const NODE_ID: i32 = 111;
///
/// let storage = StorageContainer::builder()
///     .cluster_id("nisshi")
///     .node_id(NODE_ID)
///     .advertised_listener(Url::parse(&format!("tcp://{HOST}:{PORT}"))?)
///     .storage(Url::parse("memory://nisshi/")?)
///     .build()
///     .await?;
///
/// let service = ListOffsetsService { storage };
///
/// let topic = "abcba";
///
/// let response = service
///     .serve(
///         ListOffsetsRequest::default()
///             .isolation_level(Some(IsolationLevel::ReadUncommitted.into()))
///             .replica_id(NODE_ID)
///             .topics(Some(
///                 [ListOffsetsTopic::default()
///                     .name(topic.into())
///                     .partitions(Some(
///                         [ListOffsetsPartition::default()
///                             .current_leader_epoch(Some(-1))
///                             .max_num_offsets(Some(3))
///                             .partition_index(0)
///                             .timestamp(ListOffset::Earliest.try_into()?)]
///                         .into(),
///                     ))]
///                 .into(),
///             )),
///     )
///     .await?;
///
/// let topics = response.topics.as_deref().unwrap_or_default();
/// assert_eq!(1, topics.len());
/// assert_eq!(topic, topics[0].name);
///
/// let partitions = topics[0].partitions.as_deref().unwrap_or_default();
/// assert_eq!(1, partitions.len());
/// assert_eq!(0, partitions[0].partition_index);
/// assert_eq!(Some(vec![0]), partitions[0].old_style_offsets);
/// assert_eq!(
///     ErrorCode::None,
///     ErrorCode::try_from(partitions[0].error_code)?
/// );
/// assert_eq!(Some(-1), partitions[0].timestamp);
/// assert_eq!(Some(0), partitions[0].offset);
/// assert_eq!(Some(0), partitions[0].leader_epoch);
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct ListOffsetsService<G> {
    pub storage: G,
}

impl<G> ApiKey for ListOffsetsService<G> {
    const KEY: i16 = ListOffsetsRequest::KEY;
}

impl<G> ListOffsetsService<G>
where
    G: Storage,
{
    /// Reads each partition's offset separately, a few at a time, each
    /// bounded by one deadline for the whole request. A partition still
    /// unanswered at the deadline gets `REQUEST_TIMED_OUT`, which clients
    /// retry, so one slow partition neither delays the others nor holds the
    /// request past the client's own timeout. A storage error answers in its
    /// own partition (see [`storage_error_code`]), and the other
    /// partitions still answer.
    async fn list_offsets(
        &self,
        isolation_level: IsolationLevel,
        offsets: &[(Topition, ListOffset)],
    ) -> Vec<(Topition, ListOffsetResponse)> {
        let started_at = Instant::now();
        let deadline = started_at + LIST_OFFSETS_READ_DEADLINE;

        // The reads are built up front (but not started) rather than in a
        // `StreamExt::map` closure, whose lifetimes keep `serve` from being `Send`.
        let reads = offsets
            .iter()
            .enumerate()
            .map(|(index, offset)| async move {
                let answer = ReadDeadline::new(StorageOperation::ListOffsets, deadline)
                    .run_until_deadline(
                        self.storage
                            .list_offsets(isolation_level, slice::from_ref(offset)),
                    )
                    .await;

                (index, offset, answer)
            })
            .collect::<Vec<_>>();

        let mut answers = stream::iter(reads).buffer_unordered(LIST_OFFSETS_CONCURRENCY);

        let mut responses = vec![Vec::new(); offsets.len()];
        let mut timed_out = Vec::new();
        let mut failed = Vec::new();
        let mut first_error = None;

        while let Some((index, (topition, list_offset), answer)) = answers.next().await {
            responses[index] = match answer {
                // Kafka answers `Earliest` and `Latest` without a timestamp
                // ([Partition.scala#L1617-L1619], [UnifiedLog.scala#L1325-L1336]),
                // so the timestamp that a storage engine returns for them is
                // dropped here, for every engine.
                //
                // [Partition.scala#L1617-L1619]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/cluster/Partition.scala#L1617-L1619
                // [UnifiedLog.scala#L1325-L1336]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/log/UnifiedLog.scala#L1325-L1336
                Ok(Ok(answer))
                    if matches!(list_offset, ListOffset::Earliest | ListOffset::Latest) =>
                {
                    answer
                        .into_iter()
                        .map(|(topition, response)| {
                            (
                                topition,
                                ListOffsetResponse {
                                    timestamp: None,
                                    ..response
                                },
                            )
                        })
                        .collect()
                }

                Ok(Ok(answer)) => answer,

                Ok(Err(error)) => {
                    let error_code = storage_error_code(&error);
                    debug!(?error, ?topition, ?error_code, "list offsets");

                    failed.push((topition, error_code));
                    _ = first_error.get_or_insert(error);

                    vec![(
                        topition.clone(),
                        ListOffsetResponse {
                            error_code,
                            timestamp: None,
                            offset: Some(-1),
                        },
                    )]
                }

                // Nisshi answers `REQUEST_TIMED_OUT` for a partition that it has not read by the
                // deadline. Kafka 3.9.1 reads each partition without a time limit, so it never
                // returns this error from ListOffsets. Nisshi differs, because a read without a
                // deadline holds the request after its client has given up. The 3.9.1 consumer
                // retries a partition on any error that it does not handle by name
                // ([OffsetFetcherUtils.java#L170-L174]). Kafka 4.0 returns this error for a
                // remote-storage lookup that expires ([DelayedRemoteListOffsets.scala]).
                //
                // [OffsetFetcherUtils.java#L170-L174]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherUtils.java#L170-L174
                // [DelayedRemoteListOffsets.scala]: https://github.com/apache/kafka/blob/4.0.0/core/src/main/scala/kafka/server/DelayedRemoteListOffsets.scala#L144-L149
                Err(reason) => {
                    timed_out.push((topition, reason));

                    vec![(
                        topition.clone(),
                        ListOffsetResponse {
                            error_code: ErrorCode::RequestTimedOut,
                            timestamp: None,
                            offset: Some(-1),
                        },
                    )]
                }
            };
        }

        if !timed_out.is_empty() {
            let count = |stage: &str| {
                timed_out
                    .iter()
                    .filter(|(_, reason)| reason.stage() == stage)
                    .count()
            };

            // A client at its share is named in the log, not in the metric, because a client
            // chooses its `client_id`. See the same line in `fetch.rs`.
            let client = ClientIdentity::current();

            warn!(
                client_id = ?client.as_ref().and_then(ClientIdentity::client_id),
                principal = ?client.as_ref().and_then(ClientIdentity::principal),
                deadline = ?LIST_OFFSETS_READ_DEADLINE,
                elapsed = ?started_at.elapsed(),
                timed_out = timed_out.len(),
                partitions = offsets.len(),
                reading = count("reading"),
                queued = count("queued"),
                not_started = count("not_started"),
                sample = ?&timed_out[..timed_out.len().min(PARTITION_SAMPLE)],
                "list offsets answered REQUEST_TIMED_OUT for partitions unread at the deadline"
            );
        }

        // One line per request, not per partition, so an unavailable storage
        // engine can't flood the log with a line for every partition of every
        // retry; each partition is at `debug!` above.
        if let Some(first_error) = first_error {
            error!(
                failed = failed.len(),
                partitions = offsets.len(),
                sample = ?&failed[..failed.len().min(PARTITION_SAMPLE)],
                ?first_error,
                "list offsets answered an error for partitions whose storage read failed"
            );
        }

        responses.into_iter().flatten().collect()
    }
}

impl<G, I> Service<I> for ListOffsetsService<G>
where
    G: Storage,
    I: Into<RequestInput<ListOffsetsRequest>> + Send + 'static,
{
    type Output = ListOffsetsResponse;
    type Error = Error;

    #[instrument(skip(self, input))]
    async fn serve(&self, input: I) -> Result<Self::Output, Self::Error> {
        let input = input.into();
        let throttle_time_ms = Some(0);

        // `isolation_level` applies to the whole request, and the wire response has no
        // top-level error code (only per-partition ones), so an out of range value is
        // reported by marking every requested partition `INVALID_REQUEST`.
        //
        // This deliberately differs from Kafka, whose `IsolationLevel.forId` throws
        // `IllegalArgumentException` for an unknown id, so the client only sees
        // `UNKNOWN_SERVER_ERROR`. `INVALID_REQUEST` tells it what it got wrong.
        let isolation_level = match input.request.isolation_level.map_or(
            Ok(IsolationLevel::ReadUncommitted),
            IsolationLevel::try_from,
        ) {
            Ok(isolation_level) => isolation_level,

            Err(error) => {
                warn!(?error, isolation_level = ?input.request.isolation_level, "invalid isolation level, answering INVALID_REQUEST");

                return Ok(ListOffsetsResponse::default()
                    .throttle_time_ms(throttle_time_ms)
                    .topics(input.request.topics.map(|topics| {
                        topics
                            .into_iter()
                            .map(|topic| {
                                ListOffsetsTopicResponse::default()
                                    .name(topic.name)
                                    .partitions(topic.partitions.map(|partitions| {
                                        partitions
                                            .into_iter()
                                            .map(|partition| {
                                                ListOffsetsPartitionResponse::default()
                                                    .partition_index(partition.partition_index)
                                                    .error_code(ErrorCode::InvalidRequest.into())
                                                    .old_style_offsets(None)
                                                    .timestamp(Some(-1))
                                                    .offset(Some(0))
                                                    .leader_epoch(Some(0))
                                            })
                                            .collect()
                                    }))
                            })
                            .collect()
                    })));
            }
        };

        let topics = if let Some(topics) = input.request.topics {
            let mut offsets = vec![];

            // An out of range `timestamp` is scoped to its own partition (unlike
            // `isolation_level` above), so only that partition is marked
            // `INVALID_TIMESTAMP`; every other requested partition still resolves
            // normally through storage.
            let mut invalid_timestamps = vec![];

            for topic in topics {
                if let Some(ref partitions) = topic.partitions {
                    for partition in partitions {
                        let tp = Topition::new(topic.name.clone(), partition.partition_index);

                        match ListOffset::try_from(partition.timestamp) {
                            Ok(offset) => offsets.push((tp, offset)),

                            Err(error) => {
                                debug!(
                                    ?error,
                                    ?tp,
                                    timestamp = partition.timestamp,
                                    "invalid timestamp, answering INVALID_TIMESTAMP"
                                );

                                invalid_timestamps.push((
                                    tp,
                                    ListOffsetResponse {
                                        error_code: ErrorCode::InvalidTimestamp,
                                        ..Default::default()
                                    },
                                ));
                            }
                        }
                    }
                }
            }

            // One line per request, not per partition, so a large request of bad timestamps
            // can't flood the log; each entry is at `debug!` above.
            if let Some((tp, _)) = invalid_timestamps.first() {
                warn!(
                    count = invalid_timestamps.len(),
                    first = ?tp,
                    "invalid timestamps, answering INVALID_TIMESTAMP"
                );
            }

            let mut offsets = ListOffsetsReadShare::of(&input.extensions)
                .scope(self.list_offsets(isolation_level, &offsets))
                .await;
            debug!(?offsets);

            offsets.extend(invalid_timestamps);

            Some(
                offsets
                    .iter()
                    .fold(BTreeSet::new(), |mut topics, (topition, _)| {
                        _ = topics.insert(topition.topic());
                        topics
                    })
                    .iter()
                    .map(|topic_name| {
                        ListOffsetsTopicResponse::default()
                            .name((*topic_name).into())
                            .partitions(Some(
                                offsets
                                    .iter()
                                    .filter_map(|(topition, offset)| {
                                        if topition.topic() == *topic_name {
                                            Some(
                                                ListOffsetsPartitionResponse::default()
                                                    .partition_index(topition.partition())
                                                    .error_code(offset.error_code().into())
                                                    // Only present on the wire for a v0
                                                    // request (`OldStyleOffsets` is
                                                    // `"versions": "0"` in
                                                    // `ListOffsetsResponse.json`); the
                                                    // encoder drops this field for any
                                                    // later version based on the request's
                                                    // own negotiated version, so populating
                                                    // it unconditionally is safe for v1+.
                                                    .old_style_offsets(Some(
                                                        offset.offset().into_iter().collect(),
                                                    ))
                                                    .timestamp(
                                                        offset
                                                            .timestamp()
                                                            .unwrap_or(Some(-1))
                                                            .or(Some(-1)),
                                                    )
                                                    // `None` is sent as -1, as Kafka does:
                                                    // [KafkaApis.scala#L1171-L1177].
                                                    //
                                                    // [KafkaApis.scala#L1171-L1177]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L1171-L1177
                                                    .offset(offset.offset().or(Some(-1)))
                                                    // Kafka sends -1 (the schema default) when
                                                    // the offset is unknown; nisshi always sends
                                                    // 0. Clients ignore the epoch for offset -1.
                                                    .leader_epoch(Some(0)),
                                            )
                                        } else {
                                            None
                                        }
                                    })
                                    .collect(),
                            ))
                    })
                    .collect(),
            )
        } else {
            None
        };

        Ok(ListOffsetsResponse::default()
            .throttle_time_ms(throttle_time_ms)
            .topics(topics))
        .inspect(|r| debug!(?r))
    }
}

#[cfg(test)]
mod tests;
