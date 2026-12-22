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

use std::collections::VecDeque;

use futures::{StreamExt as _, stream::FuturesUnordered};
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
        PARTITION_SAMPLE,
        read_deadline::{OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE, ReadDeadline, TimedOut},
        read_share::{ClientIdentity, FetchReadShare},
        storage_error_code,
    },
};

/// How many metadata and offset reads one OffsetForLeaderEpoch request can run at once.
///
/// The value is the one of [`LIST_OFFSETS_CONCURRENCY`](crate::LIST_OFFSETS_CONCURRENCY). A Java
/// consumer sends one request for the partitions that it validates on each broker, and a dynostore
/// engine reads each partition's watermark with a GET of its own.
pub const OFFSET_FOR_LEADER_EPOCH_CONCURRENCY: usize = 4;

/// A leader epoch that is unknown or unset.
const UNDEFINED_EPOCH: i32 = -1;

/// An unknown end offset.
const UNDEFINED_EPOCH_OFFSET: i64 = -1;

/// A [`Service`] using its [`Storage`] taking [`OffsetForLeaderEpochRequest`] returning
/// [`OffsetForLeaderEpochResponse`].
///
/// A consumer checks its position against the log (KIP-320) when it takes the position from a
/// committed offset or when the partition's leader changes. Every partition of Nisshi has one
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
    let (leader_epoch, end_offset) = end_offset_for(partition.leader_epoch, &stage);
    EpochEndOffset::default()
        .partition(partition.partition)
        .error_code(ErrorCode::None.into())
        .leader_epoch(Some(leader_epoch))
        .end_offset(end_offset)
}

/// Returns the answer of a partition that has an error, with the epoch and end offset unknown.
fn failed(partition: i32, error_code: ErrorCode) -> EpochEndOffset {
    EpochEndOffset::default()
        .partition(partition)
        .error_code(error_code.into())
        .leader_epoch(Some(UNDEFINED_EPOCH))
        .end_offset(UNDEFINED_EPOCH_OFFSET)
}

struct PartitionRead<'a> {
    partition: &'a OffsetForLeaderPartition,
    topic_index: usize,
    partition_index: usize,
}

struct ResolvedTopic {
    index: usize,
    partition_count: Result<usize, ErrorCode>,
}

impl ResolvedTopic {
    /// Kafka checks the partition before the current epoch and both before reading offsets
    /// ([ReplicaManager.scala], [Partition.scala]).
    ///
    /// [ReplicaManager.scala]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/ReplicaManager.scala#L2585-L2611
    /// [Partition.scala]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/cluster/Partition.scala#L1749-L1771
    fn partition_error(&self, partition: &OffsetForLeaderPartition) -> Option<ErrorCode> {
        match self.partition_count {
            Err(error) => Some(error),
            Ok(count) if usize::try_from(partition.partition).is_ok_and(|index| index < count) => {
                current_leader_epoch_error(partition.current_leader_epoch)
            }
            Ok(_) => Some(ErrorCode::UnknownTopicOrPartition),
        }
    }
}

#[derive(Default)]
struct FailedPartitions {
    count: usize,
    sample: Vec<Topition>,
}

impl FailedPartitions {
    fn record(&mut self, partitions: impl ExactSizeIterator<Item = Topition>) {
        self.count += partitions.len();
        self.sample
            .extend(partitions.take(PARTITION_SAMPLE - self.sample.len()));
    }
}

#[derive(Default)]
struct ReadFailures {
    failed: FailedPartitions,
    first_error: Option<Error>,
    timed_out: FailedPartitions,
    first_timeout: Option<TimedOut>,
}

impl ReadFailures {
    fn outcome<T>(
        &mut self,
        read: Result<Result<T>, TimedOut>,
        partitions: impl ExactSizeIterator<Item = Topition>,
    ) -> Result<T, ErrorCode> {
        match read {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(error)) => {
                let error_code = storage_error_code(&error);
                debug!(?error, ?error_code, "offset for leader epoch");
                self.failed.record(partitions);
                _ = self.first_error.get_or_insert(error);
                Err(error_code)
            }
            Err(reason) => {
                self.timed_out.record(partitions);
                _ = self.first_timeout.get_or_insert(reason);
                Err(ErrorCode::RequestTimedOut)
            }
        }
    }

    fn warn(&self, partitions: usize, started_at: Instant) {
        if let Some(first_timeout) = &self.first_timeout {
            let client = ClientIdentity::current();
            warn!(
                client_id = ?client.as_ref().and_then(ClientIdentity::client_id),
                principal = ?client.as_ref().and_then(ClientIdentity::principal),
                deadline = ?OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE,
                elapsed = ?started_at.elapsed(),
                timed_out = self.timed_out.count,
                partitions,
                sample = ?self.timed_out.sample,
                ?first_timeout,
                "offset for leader epoch timed out reading metadata or offsets"
            );
        }
        if let Some(first_error) = &self.first_error {
            warn!(
                failed = self.failed.count,
                partitions,
                sample = ?self.failed.sample,
                ?first_error,
                "offset for leader epoch failed to read metadata or offsets"
            );
        }
    }
}

impl<G> OffsetForLeaderEpochService<G>
where
    G: Storage,
{
    /// Starts offset reads as soon as a topic resolves. If metadata takes the whole deadline,
    /// waiting for every topic would make the consumer retry even the partitions we can answer
    /// ([`OffsetFetcherUtils.java`]).
    ///
    /// [`OffsetFetcherUtils.java`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherUtils.java#L366-L385
    async fn end_offsets(
        &self,
        topics: &[OffsetForLeaderTopic],
    ) -> Vec<OffsetForLeaderTopicResult> {
        let started_at = Instant::now();
        let deadline = started_at + OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE;
        let mut responses = topics
            .iter()
            .map(|topic| OffsetForLeaderTopicResult::default().topic(topic.topic.clone()))
            .collect::<Vec<_>>();

        let mut partitions = 0;
        let mut failures = ReadFailures::default();
        let mut unresolved = topics.iter().enumerate();
        let mut queued = VecDeque::<ResolvedTopic>::new();
        let mut metadata = FuturesUnordered::new();
        let mut offsets = FuturesUnordered::new();

        loop {
            while metadata.len() + offsets.len() < OFFSET_FOR_LEADER_EPOCH_CONCURRENCY {
                // Queue one cursor per topic. A request can repeat a partition millions of times.
                if let Some(resolved) = queued.front() {
                    let topic_index = resolved.index;
                    let topic = &topics[topic_index];
                    let answers = responses[topic_index].partitions.get_or_insert_default();
                    let partition_index = answers.len();
                    let requested = topic.partitions.as_deref().unwrap_or_default();
                    let Some(partition) = requested.get(partition_index) else {
                        _ = queued.pop_front();
                        continue;
                    };

                    tokio::task::consume_budget().await;
                    if let Some(error) = resolved.partition_error(partition) {
                        answers.push(failed(partition.partition, error));
                        continue;
                    }

                    answers.push(EpochEndOffset::default());
                    let read = PartitionRead {
                        topic_index,
                        partition_index,
                        partition,
                    };
                    offsets.push(async move {
                        let topition = Topition::new(&topic.topic, partition.partition);
                        let outcome =
                            ReadDeadline::new(StorageOperation::CurrentOffsetStage, deadline)
                                .run_until_deadline(self.storage.current_offset_stage(&topition))
                                .await;
                        (read, topition, outcome)
                    });
                } else if let Some((topic_index, topic)) = unresolved.next() {
                    metadata.push(async move {
                        let read = ReadDeadline::new(StorageOperation::Metadata, deadline)
                            .run_until_deadline(
                                self.storage
                                    .metadata(Some(&[TopicId::Name(topic.topic.clone())])),
                            )
                            .await;
                        (topic_index, read)
                    });
                } else {
                    break;
                }
            }

            let (read, topition, outcome) = tokio::select! {
                Some((index, read)) = metadata.next() => {
                    let topic = &topics[index];
                    let requested = topic.partitions.as_deref().unwrap_or_default();
                    partitions += requested.len();
                    responses[index].partitions = Some(Vec::with_capacity(requested.len()));
                    let affected = requested.iter().map(|partition| {
                        Topition::new(&topic.topic, partition.partition)
                    });
                    let partition_count = failures.outcome(read, affected).and_then(|metadata| {
                        match metadata.topics().first() {
                            Some(found) if found.error_code == i16::from(ErrorCode::None) => {
                                Ok(found.partitions.as_deref().map_or(0, <[_]>::len))
                            }
                            _ => Err(ErrorCode::UnknownTopicOrPartition),
                        }
                    });
                    queued.push_back(ResolvedTopic { index, partition_count });
                    continue;
                }
                Some(answer) = offsets.next() => answer,
                else => break,
            };

            let answer = match failures.outcome(outcome, std::iter::once(topition)) {
                Ok(stage) => epoch_end_offset(read.partition, stage),
                Err(error) => failed(read.partition.partition, error),
            };
            responses[read.topic_index]
                .partitions
                .get_or_insert_default()[read.partition_index] = answer;
        }

        failures.warn(partitions, started_at);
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
                FetchReadShare::of(&input.extensions)
                    .scope(self.end_offsets(input.request.topics.as_deref().unwrap_or_default()))
                    .await,
            )))
    }
}

#[cfg(test)]
mod tests;
