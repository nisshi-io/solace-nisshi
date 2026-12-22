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

use futures::{StreamExt as _, stream};
use nisshi_sans_io::{
    ApiKey, ErrorCode, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse, RequestInput,
    offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic},
    offset_for_leader_epoch_response::{EpochEndOffset, OffsetForLeaderTopicResult},
};
use rama::Service;
use tokio::time::Instant;
use tracing::{debug, instrument, warn};

use crate::{
    Error, LEADER_EPOCH, OffsetStage, Result, Storage, StorageOperation, TopicId, Topition,
    service::{
        read_deadline::{OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE, ReadDeadline, TimedOut},
        storage_error_code,
    },
};

/// How many partitions of one OffsetForLeaderEpoch request are read from storage at once.
///
/// The value is the one of [`LIST_OFFSETS_CONCURRENCY`](crate::LIST_OFFSETS_CONCURRENCY). A Java
/// consumer sends one request for the partitions that it validates on each broker, and a dynostore
/// engine reads each partition's watermark with a GET of its own.
pub const OFFSET_FOR_LEADER_EPOCH_CONCURRENCY: usize = 4;

/// How many partitions each per-request warning of a timeout or a storage error names.
const PARTITION_SAMPLE: usize = 8;

/// The epoch and end offset that a partition answers without an error when its epoch is not
/// known, Kafka's `UNDEFINED_EPOCH` and `UNDEFINED_EPOCH_OFFSET`.
const UNDEFINED_EPOCH: i32 = -1;
const UNDEFINED_EPOCH_OFFSET: i64 = -1;

/// A [`Service`] using its [`Storage`] taking [`OffsetForLeaderEpochRequest`] returning
/// [`OffsetForLeaderEpochResponse`].
///
/// A consumer sends it to check a position that it got from a committed offset, or from a
/// partition whose leader changed, against the log (KIP-320). Every partition of nisshi has one
/// leader epoch, [`LEADER_EPOCH`], which starts at the log start. Each requested partition is
/// answered in the request's order, as Kafka 3.9.1 answers it with that one epoch
/// ([`ReplicaManager.scala`], [`Partition.scala`], [`LeaderEpochFileCache.java`]):
///
/// - A partition that its topic's metadata does not list answers
///   [`ErrorCode::UnknownTopicOrPartition`], before its `current_leader_epoch` is checked, and
///   without a read of its offsets.
/// - A `current_leader_epoch` of -1, or absent (v0 and v1), is not checked. One below
///   [`LEADER_EPOCH`] answers [`ErrorCode::FencedLeaderEpoch`], and one above it
///   [`ErrorCode::UnknownLeaderEpoch`].
/// - `leader_epoch` [`LEADER_EPOCH`] answers that epoch with the log end, the high watermark.
/// - `leader_epoch` -1, or above [`LEADER_EPOCH`], answers epoch -1 and end offset -1, with no
///   error. A consumer then resets its position by `auto.offset.reset`, as it does on Kafka.
/// - `leader_epoch` below -1 answers that epoch with the log start, the start of the first epoch.
///
/// `replica_id` changes nothing, as in Kafka, which serves every caller from the leader.
///
/// Storage is read with [`Storage::current_offset_stage`]. A cached high watermark can be below a
/// position that a consumer read through another broker, and an end offset below its position
/// makes a consumer seek back to that end offset and read the records again.
///
/// The partitions are read [`OFFSET_FOR_LEADER_EPOCH_CONCURRENCY`] at a time, under one deadline
/// for the whole request: a partition that is unanswered at the deadline answers
/// [`ErrorCode::RequestTimedOut`]. Kafka reads each partition from memory, so it never answers this
/// code. The Java consumer and librdkafka retry the validation on it.
///
/// [`ReplicaManager.scala`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/ReplicaManager.scala#L2579-L2619
/// [`Partition.scala`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/cluster/Partition.scala#L1749-L1771
/// [`LeaderEpochFileCache.java`]: https://github.com/apache/kafka/blob/3.9.1/storage/src/main/java/org/apache/kafka/storage/internals/epoch/LeaderEpochFileCache.java#L286-L320
#[derive(Clone, Debug)]
pub struct OffsetForLeaderEpochService<G> {
    pub storage: G,
}

impl<G> ApiKey for OffsetForLeaderEpochService<G> {
    const KEY: i16 = OffsetForLeaderEpochRequest::KEY;
}

/// Returns the error code for a request's `current_leader_epoch`, as Kafka's
/// `Partition.checkCurrentLeaderEpoch` compares it with the partition's epoch ([Partition.scala]).
///
/// [Partition.scala]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/cluster/Partition.scala#L504-L517
fn current_leader_epoch_error(current_leader_epoch: Option<i32>) -> Option<ErrorCode> {
    match current_leader_epoch {
        None | Some(UNDEFINED_EPOCH) => None,
        Some(epoch) if epoch < LEADER_EPOCH => Some(ErrorCode::FencedLeaderEpoch),
        Some(epoch) if epoch > LEADER_EPOCH => Some(ErrorCode::UnknownLeaderEpoch),
        Some(_) => None,
    }
}

/// Returns the epoch and end offset that `stage` answers for `leader_epoch`, as Kafka's
/// `LeaderEpochFileCache.endOffsetFor` answers them from a cache that holds only [`LEADER_EPOCH`],
/// starting at the log start.
fn end_offset_for(leader_epoch: i32, stage: &OffsetStage) -> (i32, i64) {
    match leader_epoch {
        UNDEFINED_EPOCH => (UNDEFINED_EPOCH, UNDEFINED_EPOCH_OFFSET),
        LEADER_EPOCH => (LEADER_EPOCH, stage.high_watermark()),
        earlier if earlier < LEADER_EPOCH => (earlier, stage.log_start()),
        _later => (UNDEFINED_EPOCH, UNDEFINED_EPOCH_OFFSET),
    }
}

/// Returns the answer of a partition from its read.
fn epoch_end_offset(partition: &OffsetForLeaderPartition, stage: OffsetStage) -> EpochEndOffset {
    let answer = EpochEndOffset::default().partition(partition.partition);

    match current_leader_epoch_error(partition.current_leader_epoch) {
        Some(error_code) => answer
            .error_code(error_code.into())
            .leader_epoch(Some(UNDEFINED_EPOCH))
            .end_offset(UNDEFINED_EPOCH_OFFSET),

        None => {
            let (leader_epoch, end_offset) = end_offset_for(partition.leader_epoch, &stage);

            answer
                .error_code(ErrorCode::None.into())
                .leader_epoch(Some(leader_epoch))
                .end_offset(end_offset)
        }
    }
}

/// Returns the answer of a partition that has an error, with the epoch and end offset unknown.
fn failed(partition: i32, error_code: ErrorCode) -> EpochEndOffset {
    EpochEndOffset::default()
        .partition(partition)
        .error_code(error_code.into())
        .leader_epoch(Some(UNDEFINED_EPOCH))
        .end_offset(UNDEFINED_EPOCH_OFFSET)
}

/// What a request's topic resolved to in the metadata.
#[derive(Clone, Copy, Debug)]
enum Resolved {
    /// The topic exists with this many partitions, numbered from 0.
    Partitions(usize),

    /// The topic does not exist.
    Unknown,

    /// The metadata read failed with this error code, or did not end by the deadline.
    Failed(ErrorCode),
}

impl Resolved {
    /// Returns whether `partition` is a partition of the topic.
    fn has(self, partition: i32) -> bool {
        match self {
            Self::Partitions(count) => usize::try_from(partition).is_ok_and(|index| index < count),
            Self::Unknown | Self::Failed(_) => false,
        }
    }
}

/// What a request's partition came to.
enum Outcome {
    /// The partition was not read: its topic or index is unknown, or its topic's metadata read
    /// failed.
    Unread(ErrorCode),

    /// The read of the partition, or the reason that the deadline stopped it.
    Read(Result<Result<OffsetStage>, TimedOut>),
}

impl<G> OffsetForLeaderEpochService<G>
where
    G: Storage,
{
    /// Returns what each of `topics` resolves to in the metadata, read before `deadline`.
    ///
    /// Kafka answers a partition that it does not host with `UNKNOWN_TOPIC_OR_PARTITION` before
    /// it compares the current leader epoch ([ReplicaManager.scala#L2585-L2611]). The index comes
    /// from the client, so it must not reach storage, which may keep state for each partition
    /// that it reads.
    ///
    /// [ReplicaManager.scala#L2585-L2611]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/ReplicaManager.scala#L2585-L2611
    async fn resolve(&self, topics: &[OffsetForLeaderTopic], deadline: Instant) -> Vec<Resolved> {
        let mut resolved = Vec::with_capacity(topics.len());

        for topic in topics {
            let read = ReadDeadline::new(StorageOperation::Metadata, deadline)
                .run_until_deadline(
                    self.storage
                        .metadata(Some(&[TopicId::Name(topic.topic.clone())])),
                )
                .await;

            resolved.push(match read {
                Ok(Ok(metadata)) => match metadata.topics().first() {
                    Some(found) if found.error_code == i16::from(ErrorCode::None) => {
                        Resolved::Partitions(found.partitions.as_deref().map_or(0, <[_]>::len))
                    }
                    _ => Resolved::Unknown,
                },

                Ok(Err(error)) => {
                    debug!(
                        ?error,
                        topic = topic.topic,
                        "offset for leader epoch metadata"
                    );
                    Resolved::Failed(storage_error_code(&error))
                }

                Err(reason) => {
                    debug!(
                        ?reason,
                        topic = topic.topic,
                        "offset for leader epoch metadata"
                    );
                    Resolved::Failed(ErrorCode::RequestTimedOut)
                }
            });
        }

        resolved
    }

    /// Reads each known partition of `topics` with its own storage call, at most
    /// [`OFFSET_FOR_LEADER_EPOCH_CONCURRENCY`] at once, and returns the answers in the order of
    /// the request.
    async fn end_offsets(
        &self,
        topics: &[OffsetForLeaderTopic],
    ) -> Vec<OffsetForLeaderTopicResult> {
        let started_at = Instant::now();
        let deadline = started_at + OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE;

        let resolved = self.resolve(topics, deadline).await;

        // The reads are built up front (but not started) rather than in a `StreamExt::map`
        // closure, whose lifetimes keep `serve` from being `Send`.
        let reads = topics
            .iter()
            .zip(resolved)
            .enumerate()
            .flat_map(|(topic_index, (topic, resolved))| {
                topic
                    .partitions
                    .iter()
                    .flatten()
                    .map(move |partition| (topic_index, topic, resolved, partition))
            })
            .map(|(topic_index, topic, resolved, partition)| async move {
                let outcome = match resolved {
                    Resolved::Failed(error_code) => Outcome::Unread(error_code),

                    resolved if !resolved.has(partition.partition) => {
                        Outcome::Unread(ErrorCode::UnknownTopicOrPartition)
                    }

                    _ => Outcome::Read(
                        ReadDeadline::new(StorageOperation::CurrentOffsetStage, deadline)
                            .run_until_deadline(self.storage.current_offset_stage(&Topition::new(
                                &topic.topic,
                                partition.partition,
                            )))
                            .await,
                    ),
                };

                (topic_index, partition, outcome)
            })
            .collect::<Vec<_>>();

        // `buffered`, not `buffer_unordered`, so that the answers come in the order of the
        // request, which the response keeps.
        let mut answers = stream::iter(reads).buffered(OFFSET_FOR_LEADER_EPOCH_CONCURRENCY);

        let mut responses = topics
            .iter()
            .map(|topic| {
                OffsetForLeaderTopicResult::default()
                    .topic(topic.topic.clone())
                    .partitions(Some(Vec::new()))
            })
            .collect::<Vec<_>>();

        let mut partitions = 0;
        let mut timed_out: Vec<(Topition, TimedOut)> = Vec::new();
        let mut failed_reads: Vec<(Topition, Error)> = Vec::new();

        while let Some((topic_index, partition, outcome)) = answers.next().await {
            let topic = &topics[topic_index].topic;
            partitions += 1;

            let answer = match outcome {
                Outcome::Unread(error_code) => failed(partition.partition, error_code),

                Outcome::Read(Ok(Ok(stage))) => epoch_end_offset(partition, stage),

                Outcome::Read(Ok(Err(error))) => {
                    let topition = Topition::new(topic, partition.partition);
                    let error_code = storage_error_code(&error);
                    debug!(?error, ?topition, ?error_code, "offset for leader epoch");
                    failed_reads.push((topition, error));
                    failed(partition.partition, error_code)
                }

                Outcome::Read(Err(reason)) => {
                    timed_out.push((Topition::new(topic, partition.partition), reason));
                    failed(partition.partition, ErrorCode::RequestTimedOut)
                }
            };

            responses[topic_index]
                .partitions
                .get_or_insert_default()
                .push(answer);
        }

        if !timed_out.is_empty() {
            warn!(
                deadline = ?OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE,
                elapsed = ?started_at.elapsed(),
                timed_out = timed_out.len(),
                partitions,
                sample = ?&timed_out[..timed_out.len().min(PARTITION_SAMPLE)],
                "offset for leader epoch timed out for partitions unread at the deadline"
            );
        }

        // One line per request, not per partition, so an unavailable storage engine can't flood
        // the log with a line for every partition of every retry; each partition is at `debug!`
        // above.
        if let Some((_, first_error)) = failed_reads.first() {
            warn!(
                failed = failed_reads.len(),
                partitions,
                sample = ?failed_reads
                    .iter()
                    .take(PARTITION_SAMPLE)
                    .map(|(topition, _)| topition)
                    .collect::<Vec<_>>(),
                ?first_error,
                "offset for leader epoch failed for partitions whose offsets it could not read"
            );
        }

        responses
    }
}

impl<G, I> Service<I> for OffsetForLeaderEpochService<G>
where
    G: Storage,
    I: Into<RequestInput<OffsetForLeaderEpochRequest>> + Send + 'static,
{
    type Output = OffsetForLeaderEpochResponse;
    type Error = Error;

    #[instrument(skip(self, input))]
    async fn serve(&self, input: I) -> Result<Self::Output, Self::Error> {
        let input = input.into();

        Ok(OffsetForLeaderEpochResponse::default()
            .throttle_time_ms(Some(0))
            .topics(Some(
                self.end_offsets(input.request.topics.as_deref().unwrap_or_default())
                    .await,
            )))
    }
}

#[cfg(test)]
mod tests;
