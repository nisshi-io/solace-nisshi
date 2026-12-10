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

//! A consumer that the application awaits, as rust-rdkafka's `StreamConsumer`.

use std::{
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use futures_core::Stream;

use super::{
    BaseConsumer, CommitMode, Consumer, ConsumerContext, DefaultConsumerContext, RebalanceProtocol,
};
use crate::{
    client::Client,
    config::{ClientConfig, FromClientConfig, FromClientConfigAndContext},
    error::KafkaResult,
    message::BorrowedMessage,
    topic_partition_list::{Offset, TopicPartitionList},
    util::{AsyncRuntime, DefaultRuntime, Timeout},
};

/// The future of the next message of a [`MessageStream`].
type NextMessage<'a> =
    Pin<Box<dyn Future<Output = KafkaResult<BorrowedMessage<'a>>> + Send + Sync + 'a>>;

/// A stream of the messages of a [`StreamConsumer`], which never ends.
///
/// Dropping the stream drops its wait for the next message. A rebalance runs without an
/// await inside it, so a dropped stream never leaves a rebalance half done: the next poll of
/// the consumer goes on.
#[must_use = "a stream polls the consumer only while it is polled"]
pub struct MessageStream<'a, C: ConsumerContext> {
    consumer: &'a BaseConsumer<C>,
    next: Option<NextMessage<'a>>,
}

impl<C: ConsumerContext> fmt::Debug for MessageStream<'_, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageStream")
            .field("consumer", self.consumer)
            .finish_non_exhaustive()
    }
}

impl<'a, C: ConsumerContext> Stream for MessageStream<'a, C> {
    type Item = KafkaResult<BorrowedMessage<'a>>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let consumer = this.consumer;
        let next = this
            .next
            .get_or_insert_with(|| Box::pin(consumer.next_message()));

        let message = std::task::ready!(next.as_mut().poll(cx));
        this.next = None;
        Poll::Ready(Some(message))
    }
}

/// A consumer that the application awaits, with [`StreamConsumer::recv`] or
/// [`StreamConsumer::stream`].
///
/// A rebalance runs inside an await of a message, on the awaiting task, with the context's
/// callbacks. The consumer sends heartbeats from a thread of its own, so the application only
/// needs to await a message within `max.poll.interval.ms`. The awaits use Tokio's timers, so
/// they run inside a Tokio runtime.
///
/// Dropping the consumer closes it, as [`BaseConsumer`] does.
#[must_use = "the consumer leaves its group when it is dropped"]
pub struct StreamConsumer<C = DefaultConsumerContext, R = DefaultRuntime>
where
    C: ConsumerContext,
{
    base: Arc<BaseConsumer<C>>,
    _runtime: PhantomData<fn() -> R>,
}

impl<C: ConsumerContext, R> fmt::Debug for StreamConsumer<C, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamConsumer")
            .field("base", &self.base)
            .finish()
    }
}

impl<R: AsyncRuntime> FromClientConfig for StreamConsumer<DefaultConsumerContext, R> {
    fn from_config(config: &ClientConfig) -> KafkaResult<Self> {
        Self::from_config_and_context(config, DefaultConsumerContext)
    }
}

impl<C: ConsumerContext, R: AsyncRuntime> FromClientConfigAndContext<C> for StreamConsumer<C, R> {
    fn from_config_and_context(config: &ClientConfig, context: C) -> KafkaResult<Self> {
        BaseConsumer::from_config_and_context(config, context).map(|base| Self {
            base: Arc::new(base),
            _runtime: PhantomData,
        })
    }
}

impl<C: ConsumerContext, R: AsyncRuntime> StreamConsumer<C, R> {
    /// Returns a stream of the messages of the consumer.
    ///
    /// Several streams of one consumer may run at once, on any tasks: each message goes to
    /// one of them.
    pub fn stream(&self) -> MessageStream<'_, C> {
        MessageStream {
            consumer: &self.base,
            next: None,
        }
    }

    /// Returns the next message, and waits for one. The call is cancel safe.
    pub async fn recv(&self) -> KafkaResult<BorrowedMessage<'_>> {
        self.base.next_message().await
    }
}

impl<C: ConsumerContext, R: AsyncRuntime> Consumer<C> for StreamConsumer<C, R> {
    fn client(&self) -> &Client<C> {
        self.base.client()
    }

    fn subscribe(&self, topics: &[&str]) -> KafkaResult<()> {
        self.base.subscribe(topics)
    }

    fn unsubscribe(&self) {
        self.base.unsubscribe();
    }

    fn assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        self.base.assign(assignment)
    }

    fn unassign(&self) -> KafkaResult<()> {
        self.base.unassign()
    }

    fn incremental_assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        self.base.incremental_assign(assignment)
    }

    fn incremental_unassign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        self.base.incremental_unassign(assignment)
    }

    fn seek<T: Into<Timeout>>(
        &self,
        topic: &str,
        partition: i32,
        offset: Offset,
        timeout: T,
    ) -> KafkaResult<()> {
        self.base.seek(topic, partition, offset, timeout)
    }

    fn seek_partitions<T: Into<Timeout>>(
        &self,
        topic_partition_list: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList> {
        self.base.seek_partitions(topic_partition_list, timeout)
    }

    fn commit(
        &self,
        topic_partition_list: &TopicPartitionList,
        mode: CommitMode,
    ) -> KafkaResult<()> {
        self.base.commit(topic_partition_list, mode)
    }

    fn commit_consumer_state(&self, mode: CommitMode) -> KafkaResult<()> {
        self.base.commit_consumer_state(mode)
    }

    fn commit_message(&self, message: &BorrowedMessage<'_>, mode: CommitMode) -> KafkaResult<()> {
        self.base.commit_message(message, mode)
    }

    fn subscription(&self) -> KafkaResult<TopicPartitionList> {
        self.base.subscription()
    }

    fn assignment(&self) -> KafkaResult<TopicPartitionList> {
        self.base.assignment()
    }

    fn assignment_lost(&self) -> bool {
        self.base.assignment_lost()
    }

    fn committed<T>(&self, timeout: T) -> KafkaResult<TopicPartitionList>
    where
        T: Into<Timeout>,
        Self: Sized,
    {
        self.base.committed(timeout)
    }

    fn committed_offsets<T>(
        &self,
        tpl: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList>
    where
        T: Into<Timeout>,
    {
        self.base.committed_offsets(tpl, timeout)
    }

    fn position(&self) -> KafkaResult<TopicPartitionList> {
        self.base.position()
    }

    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        self.base.pause(partitions)
    }

    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        self.base.resume(partitions)
    }

    fn rebalance_protocol(&self) -> RebalanceProtocol {
        self.base.rebalance_protocol()
    }
}
