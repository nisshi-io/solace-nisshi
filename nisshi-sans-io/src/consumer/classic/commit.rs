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

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Instant,
};

use crate::{
    Error, ErrorCode, OffsetCommitRequest,
    consumer::{
        classic::{ConsumerError, ConsumerEvent},
        member::{Generation, Partition, RequestId},
    },
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
};

/// An offset of a partition with its leader epoch and metadata: Kafka's `OffsetAndMetadata`.
///
/// The consumer commits it, and an OffsetFetch response returns it. `Debug` writes the length
/// of `metadata`, not its content, which the application chooses and may not want in a log.
#[derive(Clone, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OffsetAndMetadata {
    /// The offset of the next record that the application reads.
    pub offset: i64,
    /// The leader epoch of the record before `offset`, when the consumer knows it.
    pub leader_epoch: Option<i32>,
    pub metadata: String,
}

impl OffsetAndMetadata {
    /// Returns `offset` without a leader epoch or metadata.
    pub fn new(offset: i64) -> Self {
        Self {
            offset,
            ..Self::default()
        }
    }
}

impl fmt::Debug for OffsetAndMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OffsetAndMetadata")
            .field("offset", &self.offset)
            .field("leader_epoch", &self.leader_epoch)
            .field("metadata_len", &self.metadata.len())
            .finish()
    }
}

/// The id of a commit, which [`ConsumerEvent::CommitCompleted`] reports.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CommitHandle(pub(super) u64);

impl fmt::Display for CommitHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The id of a lookup of committed offsets, which [`ConsumerEvent::Committed`] reports.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CommittedHandle(pub(super) u64);

impl fmt::Display for CommittedHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Who asked for a commit, which decides whether the consumer retries it and what it does once
/// the commit ends.
#[derive(Clone, Debug)]
pub(super) enum CommitKind {
    /// `commitSync`: the consumer retries a retriable error until the deadline, and reports
    /// the outcome.
    Sync,
    /// `commitAsync`: the consumer does not retry, and reports the outcome.
    Async,
    /// An auto-commit from `poll`: the consumer does not retry, and only logs the outcome.
    Auto,
    /// The auto-commit before a revocation: the consumer retries until the deadline, then passes
    /// on the revocation, as Kafka's `onJoinPrepare` waits for its commit, and each event that
    /// the member raised after it, in order.
    Revocation(Vec<ConsumerEvent>),
    /// The auto-commit of `close`: the consumer retries until the deadline, then closes the
    /// membership.
    Close,
}

impl CommitKind {
    /// Returns the name of the kind, for a log line.
    pub(super) fn name(&self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Async => "async",
            Self::Auto => "auto",
            Self::Revocation(_) => "revocation",
            Self::Close => "close",
        }
    }

    /// Returns whether the consumer retries a retriable error of the commit.
    pub(super) fn retries(&self) -> bool {
        matches!(self, Self::Sync | Self::Revocation(_) | Self::Close)
    }

    /// Returns whether a `FENCED_INSTANCE_ID` failure of the commit fails every later poll and
    /// commit. Kafka sends each of these commits asynchronously, and its callback remembers
    /// the fencing, also for the auto-commit before a revocation, which [`onJoinPrepare`] sends
    /// with `maybeAutoCommitOffsetsAsync` and then waits for.
    ///
    /// [`onJoinPrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L721-L732
    pub(super) fn remembers_fencing(&self) -> bool {
        matches!(self, Self::Async | Self::Auto | Self::Revocation(_))
    }
}

/// A commit that has not ended.
#[derive(Clone, Debug)]
pub(super) struct PendingCommit {
    pub(super) handle: CommitHandle,
    pub(super) offsets: BTreeMap<Partition, OffsetAndMetadata>,
    pub(super) kind: CommitKind,
    /// The generation of the call that asked for the commit, or why the call could not commit.
    pub(super) generation: Result<Generation, ConsumerError>,
    /// When the commit fails: after it retried until then, or, for a commit without retries,
    /// after it waited until then for the coordinator.
    pub(super) deadline: Instant,
    pub(super) attempts: u32,
    pub(super) not_before: Option<Instant>,
    pub(super) in_flight: Option<RequestId>,
    /// The error of the last attempt that failed, or `None` for an attempt without a response.
    pub(super) last_error: Option<ErrorCode>,
    /// The outcome of a commit that has ended, which the consumer reports after every earlier
    /// commit has ended.
    pub(super) outcome: Option<Result<(), Error>>,
}

/// A lookup of committed offsets for the application that has not ended.
#[derive(Clone, Debug)]
pub(super) struct PendingLookup {
    pub(super) handle: CommittedHandle,
    pub(super) partitions: BTreeSet<Partition>,
    pub(super) deadline: Instant,
    pub(super) attempts: u32,
    pub(super) not_before: Option<Instant>,
    pub(super) in_flight: Option<RequestId>,
    /// The error of the last attempt that failed, or `None` for an attempt without a response.
    pub(super) last_error: Option<ErrorCode>,
}

/// Returns an OffsetCommit request of `offsets` in `group_id`, from `generation`, as Kafka's
/// [`sendOffsetCommitRequest`] builds it.
///
/// [`sendOffsetCommitRequest`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1231-L1303
pub(super) fn offset_commit_request(
    group_id: &str,
    generation: &Generation,
    group_instance_id: Option<String>,
    offsets: &BTreeMap<Partition, OffsetAndMetadata>,
) -> OffsetCommitRequest {
    let mut topics = BTreeMap::<&str, Vec<OffsetCommitRequestPartition>>::new();
    for (partition, offset) in offsets {
        topics.entry(&partition.topic).or_default().push(
            OffsetCommitRequestPartition::default()
                .partition_index(partition.index)
                .committed_offset(offset.offset)
                .committed_leader_epoch(Some(offset.leader_epoch.unwrap_or(-1)))
                .commit_timestamp(Some(-1))
                .committed_metadata(Some(offset.metadata.clone())),
        );
    }

    OffsetCommitRequest::default()
        .group_id(group_id.into())
        .generation_id_or_member_epoch(Some(generation.generation_id))
        .member_id(Some(generation.member_id.clone()))
        .group_instance_id(group_instance_id)
        .retention_time_ms(Some(-1))
        .topics(Some(
            topics
                .into_iter()
                .map(|(topic, partitions)| {
                    OffsetCommitRequestTopic::default()
                        .name(topic.into())
                        .partitions(Some(partitions))
                })
                .collect(),
        ))
}
