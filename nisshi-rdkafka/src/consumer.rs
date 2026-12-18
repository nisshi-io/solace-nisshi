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

//! Consumers, as rust-rdkafka's `rdkafka::consumer` offers them, over
//! [`nisshi_client::Consumer`].

use std::sync::Arc;

pub use self::{
    base_consumer::{BaseConsumer, Iter},
    stream_consumer::{MessageStream, StreamConsumer},
};
use crate::{
    client::{Client, ClientContext},
    error::{KafkaError, KafkaResult},
    message::BorrowedMessage,
    topic_partition_list::{Offset, TopicPartitionList},
    util::Timeout,
};

pub mod base_consumer;
mod commits;
mod gate;
mod listener;
mod settings;
pub mod stream_consumer;

/// A change of the partitions that the consumer owns.
#[derive(Clone, Debug)]
pub enum Rebalance<'a> {
    /// The consumer receives these partitions.
    Assign(&'a TopicPartitionList),
    /// The consumer gives up these partitions.
    Revoke(&'a TopicPartitionList),
    /// A rebalance failed. Kafka's Java consumer reports a failed rebalance from its poll, so
    /// the consumers of this crate never pass this variant.
    Error(KafkaError),
}

/// The callbacks of a consumer.
///
/// The consumer calls each callback on the thread or task that polls it, commits, unsubscribes
/// or drops it, as Kafka's Java consumer calls its `ConsumerRebalanceListener`. A drop on a
/// current-thread Tokio runtime, or inside a callback of an unsubscribe, closes the consumer
/// on a thread of its own, so the callbacks of that close run there. A callback may call the
/// consumer, for example to commit offsets before it gives up partitions. A callback that
/// unsubscribes or unassigns inside an unsubscribe or a close returns at once, because the
/// consumer leaves already. Inside a poll's rebalance or a commit callback, the call returns
/// `Ok` at once too, and the consumer leaves when that callback's call ends, before it returns:
/// an error of that leave goes to [`ClientContext::error`]. A later `subscribe` or `assign` of
/// the same callback replaces that leave, and `assign` is then refused while the subscription
/// stays. A close ends with no leave left to run.
pub trait ConsumerContext: ClientContext + Sized + 'static {
    /// Runs before the consumer gives up or receives the partitions of `rebalance`.
    ///
    /// For [`Rebalance::Revoke`] of partitions that the consumer gives up, it still owns
    /// them, and gives them up only after this returns, as Kafka's `onPartitionsRevoked` runs.
    /// Lost partitions arrive as [`Rebalance::Revoke`] too, with [`Consumer::assignment_lost`]
    /// set, where Kafka calls `onPartitionsLost`: another consumer may own them already, so a
    /// commit of their offsets fails. A commit here can also fail for other reasons, such as a
    /// rebalance that the coordinator started, so check `assignment_lost` before you commit,
    /// and handle the commit's error. For [`Rebalance::Assign`], the consumer already owns the
    /// partitions, because Kafka's Java consumer assigns them before it calls
    /// `onPartitionsAssigned`.
    fn pre_rebalance(&self, base_consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        _ = (base_consumer, rebalance);
    }

    /// Runs after the consumer gave up or received the partitions of `rebalance`.
    fn post_rebalance(&self, base_consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        _ = (base_consumer, rebalance);
    }

    /// Runs after a commit of [`Consumer::commit`], [`Consumer::commit_consumer_state`] or
    /// [`Consumer::commit_message`] ends, with its outcome and the partitions that it named.
    /// For `commit` and `commit_message`, `offsets` holds the committed offsets. For
    /// `commit_consumer_state`, it holds each assigned partition with [`Offset::Invalid`],
    /// because the consumer commits its positions without reporting them.
    ///
    /// A call whose list has an element without an [`Offset::Offset`], or names a partition
    /// twice, returns [`InvalidArgument`][crate::error::RDKafkaErrorCode::InvalidArgument] and
    /// does not run this callback. An asynchronous commit that the consumer refuses before it
    /// sends it, such as one of a consumer without a group, also returns its error without
    /// the callback. A synchronous commit runs the callback with every other error.
    ///
    /// The callbacks run one at a time, in the order of the commits, synchronous and
    /// asynchronous, on the application's threads, as Kafka's Java consumer runs them. A
    /// synchronous commit runs the callbacks of the commits before it, waiting for those that
    /// have not ended, then its own, before it returns; a commit that a callback or another
    /// thread makes meanwhile reports after it. An asynchronous commit first runs the
    /// callbacks of the earlier commits that ended. Its own callback runs inside a later poll,
    /// commit or close of the consumer, once the commit ended, so an application that stops
    /// polling sees it at its next commit or at the drop. While 1,024 commits wait for their
    /// callbacks, an asynchronous commit waits for the commits before it and runs their
    /// callbacks before it sends, unless it is made inside this callback. A drop that blocks
    /// runs every callback before it returns. A drop on a
    /// current-thread Tokio runtime returns at once, and its close runs the callbacks later,
    /// on a thread of its own: to know that they ran, make the last commit synchronous before
    /// the drop, or drop the consumer outside the runtime and wait for that thread. An
    /// auto-commit does not call it, as Kafka's Java consumer calls no callback for one. The
    /// consumer logs a panic of this callback, and goes on.
    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        _ = (result, offsets);
    }
}

/// A [`ConsumerContext`] without callbacks of its own.
#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultConsumerContext;

impl ClientContext for DefaultConsumerContext {}
impl ConsumerContext for DefaultConsumerContext {}

/// Whether a commit waits for the coordinator's answer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CommitMode {
    /// The commit waits for the answer, and retries a retriable error for at most
    /// `default.api.timeout.ms`, as Kafka's `commitSync` does.
    Sync = 0,
    /// The commit returns at once, and does not retry, as Kafka's `commitAsync` does.
    Async = 1,
}

/// The rebalance protocol of the consumer's group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RebalanceProtocol {
    /// The consumer has no subscription.
    None,
    /// The group revokes every partition before each rebalance.
    Eager,
    /// The group revokes only the partitions that move.
    Cooperative,
}

/// The operations of a consumer.
///
/// The [crate documentation][crate#facade] lists the operations of rust-rdkafka that this
/// trait leaves out, and how each operation follows Kafka's Java consumer.
pub trait Consumer<C = DefaultConsumerContext>
where
    C: ConsumerContext,
{
    /// Returns the client of the consumer.
    fn client(&self) -> &Client<C>;

    /// Returns the context of the consumer.
    fn context(&self) -> &Arc<C> {
        self.client().context()
    }

    /// Subscribes to `topics`, in place of an earlier subscription, as Kafka's `subscribe`
    /// does. The group assigns the partitions while the consumer polls. An empty `topics`
    /// unsubscribes, as [`Consumer::unsubscribe`] does, and returns its error.
    ///
    /// Returns [`KafkaError::Subscription`] for a topic that starts with `^`, which librdkafka
    /// reads as a pattern: this crate does not subscribe to patterns. Returns it too while the
    /// consumer has a manual assignment, as Kafka throws `IllegalStateException`: call
    /// [`Consumer::unsubscribe`] first. A consumer without `group.id` returns it for an empty
    /// `topics` as well, and keeps its assignment, as Kafka throws `InvalidGroupIdException`.
    fn subscribe(&self, topics: &[&str]) -> KafkaResult<()>;

    /// Gives up the subscription or the assignment, and leaves the group, as Kafka's
    /// `unsubscribe` does. The context's rebalance callbacks run for the partitions that the
    /// consumer gives up. A failure goes to [`ClientContext::error`].
    fn unsubscribe(&self);

    /// Assigns the partitions of `assignment` by hand, as Kafka's `assign` does, and seeks
    /// each partition to its offset: [`Offset::Offset`], [`Offset::Beginning`] or
    /// [`Offset::End`]. A partition that the assignment adds, with [`Offset::Stored`] or
    /// [`Offset::Invalid`], starts at its committed offset, or by `auto.offset.reset`. A
    /// partition that stays assigned keeps its position, as in Kafka's `assign`, where
    /// librdkafka restarts it at its committed offset: to read it again from offset `n`, pass
    /// [`Offset::Offset`]`(n)`.
    ///
    /// Returns [`KafkaError::Subscription`] while the consumer has a nonempty subscription,
    /// as Kafka throws `IllegalStateException`: call [`Consumer::unsubscribe`] first.
    fn assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()>;

    /// Gives up the assignment, as Kafka's `assign` with an empty set does, and returns the
    /// error of the unsubscribe that it runs. Inside a callback, see [`ConsumerContext`] for
    /// when that unsubscribe runs.
    fn unassign(&self) -> KafkaResult<()>;

    /// Adds the partitions of `assignment` to the manual assignment, as [`Consumer::assign`]
    /// with the union does.
    fn incremental_assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()>;

    /// Removes the partitions of `assignment` from the manual assignment.
    fn incremental_unassign(&self, assignment: &TopicPartitionList) -> KafkaResult<()>;

    /// Moves the position of `partition` of `topic` to `offset`, as Kafka's `seek`,
    /// `seekToBeginning` or `seekToEnd` does. The seek does not wait, so it ignores
    /// `timeout`. Returns [`KafkaError::Seek`] for [`Offset::Stored`], [`Offset::Invalid`]
    /// and [`Offset::OffsetTail`], which Kafka's Java consumer can't seek to.
    fn seek<T: Into<Timeout>>(
        &self,
        topic: &str,
        partition: i32,
        offset: Offset,
        timeout: T,
    ) -> KafkaResult<()>;

    /// Seeks each partition of `topic_partition_list` to its offset, as [`Consumer::seek`]
    /// does, and returns the list with the error of each partition whose seek failed.
    fn seek_partitions<T: Into<Timeout>>(
        &self,
        topic_partition_list: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList>;

    /// Commits the offset of each partition of `topic_partition_list`: the offset of the
    /// next message that the application reads. Returns [`KafkaError::ConsumerCommit`] with
    /// [`RDKafkaErrorCode::InvalidArgument`][`crate::error::RDKafkaErrorCode::InvalidArgument`]
    /// for an element without an [`Offset::Offset`].
    fn commit(
        &self,
        topic_partition_list: &TopicPartitionList,
        mode: CommitMode,
    ) -> KafkaResult<()>;

    /// Commits the position of each assigned partition, as Kafka's `commitSync` and
    /// `commitAsync` without offsets do.
    fn commit_consumer_state(&self, mode: CommitMode) -> KafkaResult<()>;

    /// Commits the offset after `message`, with the leader epoch of its batch.
    fn commit_message(&self, message: &BorrowedMessage<'_>, mode: CommitMode) -> KafkaResult<()>;

    /// Returns the topics of the subscription, each with partition -1.
    fn subscription(&self) -> KafkaResult<TopicPartitionList>;

    /// Returns the partitions that the consumer owns.
    fn assignment(&self) -> KafkaResult<TopicPartitionList>;

    /// Returns whether the consumer lost its last partitions, as Kafka's
    /// `onPartitionsLost` reports: another consumer may own them already, so a commit of their
    /// offsets fails. A later assignment clears it.
    fn assignment_lost(&self) -> bool;

    /// Returns the committed offset of each assigned partition, as
    /// [`Consumer::committed_offsets`] does.
    fn committed<T>(&self, timeout: T) -> KafkaResult<TopicPartitionList>
    where
        T: Into<Timeout>,
        Self: Sized;

    /// Returns `tpl` with the committed offset and metadata of each partition, or
    /// [`Offset::Invalid`] for a partition without one, as Kafka's `committed` does. Waits at
    /// most `timeout`, or `default.api.timeout.ms` for [`Timeout::Never`].
    fn committed_offsets<T>(
        &self,
        tpl: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList>
    where
        T: Into<Timeout>;

    /// Returns the position of each assigned partition: the offset of the next message that
    /// the consumer returns, or [`Offset::Invalid`] when the consumer does not know it yet.
    /// Unlike Kafka's `position`, this does not wait for a lookup, because rust-rdkafka's
    /// method has no timeout.
    fn position(&self) -> KafkaResult<TopicPartitionList>;

    /// Stops fetching from `partitions`, as Kafka's `pause` does.
    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()>;

    /// Fetches from `partitions` again, as Kafka's `resume` does.
    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()>;

    /// Returns the rebalance protocol of the group: cooperative when every assignor of
    /// `partition.assignment.strategy` is `cooperative-sticky`, as in Kafka's Java consumer.
    fn rebalance_protocol(&self) -> RebalanceProtocol;
}
