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

//! The consumer API of [rust-rdkafka] 0.38, over [`nisshi_client::Consumer`], with the
//! semantics of Kafka 3.9.1's Java consumer.
//!
//! The crate offers a subset of rust-rdkafka's consumer API, with its names, module paths and
//! signatures, so that a consumer that uses only that subset builds against this crate when
//! its imports name `nisshi_rdkafka` in place of `rdkafka`. Under the names, the consumer is
//! Kafka's Java consumer, not librdkafka: the [Facade](#facade) section lists the consumer
//! items that the crate leaves out, where the two consumers differ, and which side the crate
//! follows. The crate does not offer rust-rdkafka's producer, admin client or mock
//! cluster, and it is not a binary drop-in for librdkafka.
//!
//! The client-diff driver `compat/client-diff/driver-rdkafka/src/scenario.rs` builds against
//! both crates: against this one as its `rdkafka_scenario` example, and against rust-rdkafka
//! 0.38 in the driver's own workspace, which CI builds. So its use of `BaseConsumer`,
//! `ConsumerContext` and the `Consumer` methods compiles against both. The driver uses
//! `BaseConsumer`, so this CI check does not cover `StreamConsumer`.
//!
//! ```no_run
//! use nisshi_rdkafka::{
//!     ClientConfig, Message,
//!     consumer::{CommitMode, Consumer, StreamConsumer},
//!     error::KafkaResult,
//! };
//!
//! # async fn run() -> KafkaResult<()> {
//! let consumer: StreamConsumer = ClientConfig::new()
//!     .set("bootstrap.servers", "localhost:9092")
//!     .set("group.id", "example")
//!     .set("auto.offset.reset", "earliest")
//!     .create()?;
//!
//! consumer.subscribe(&["orders"])?;
//!
//! loop {
//!     let message = consumer.recv().await?;
//!     println!("{}-{}@{}", message.topic(), message.partition(), message.offset());
//!     consumer.commit_message(&message, CommitMode::Async)?;
//! }
//! # }
//! ```
//!
//! # Facade
//!
//! Each item follows Kafka's Java consumer where librdkafka behaves differently. These are
//! the differences that a rust-rdkafka application can observe:
//!
//! | rust-rdkafka | This crate | Why |
//! | --- | --- | --- |
//! | `fetch_metadata`, `fetch_watermarks`, `offsets_for_timestamp`, `offsets_for_times`, `fetch_group_list`, `group_metadata`, `split_partition_queue`, `close_queue`, `closed`, `set_nonempty_callback`. | Left out: these are the first methods that an import swap fails to find. | `nisshi_client::Consumer` offers no metadata, watermark, timestamp or group lookups, transactions or partition queues; `offsetsForTimes` and `listTopics` are outside its scope. |
//! | A poll serves librdkafka's queue of messages and events. | Each poll is a step of Kafka's `poll` with `max.poll.records` 1, so it returns at most one message, and positions, `commit_consumer_state` and auto-commits cover exactly the messages that the application received. Setting `max.poll.records` is refused. | Java semantics, one message per call. |
//! | Rebalances run in librdkafka's rebalance callback. | Rebalances run inside a poll, `unsubscribe` or the drop, on the calling thread, as Kafka's `ConsumerRebalanceListener` runs. A drop on a current-thread Tokio runtime returns at once, and its close runs the callbacks on a thread of its own. `pre_rebalance(Revoke)` runs before the consumer gives up the partitions, so a synchronous commit in it can commit their offsets. The commit fails when the partitions are lost, and can fail for other reasons, such as a timeout or a rebalance that the coordinator started, so check [`Consumer::assignment_lost`][`consumer::Consumer::assignment_lost`] and handle the commit's error, whatever `assignment_lost()` returns. `pre_rebalance(Assign)` runs after the consumer owns the new partitions, because Kafka assigns them before `onPartitionsAssigned`. Lost partitions arrive as `Revoke`, with [`Consumer::assignment_lost`][`consumer::Consumer::assignment_lost`] set. | Java semantics. |
//! | `ConsumerContext::rebalance` can be overridden, with `RDKafkaRespErr` and `incremental_assign`. | Left out. | It exposes librdkafka's assign calls. |
//! | `ConsumerContext::main_queue_min_poll_interval`; `Client::new`, `native_client`, `native_ptr`, `fetch_metadata`, `fetch_watermarks`, `fetch_cluster_id`, `fetch_group_list`, `fatal_error`, `mock_cluster` and `poll`; `ClientConfig::create_native_config`. | Left out. | They reach librdkafka's queues, native handles or lookups, which `nisshi_client::Consumer` does not have. |
//! | `Rebalance::Error` reports a failed rebalance. | Never passed: a poll returns the error. | Java raises rebalance errors from `poll`. |
//! | `enable.auto.offset.store`, `store_offset`, `store_offset_from_message`, `store_offsets`. | Left out; `enable.auto.offset.store=false` is refused. | Kafka's Java consumer has no offset store: it commits positions or explicit offsets. |
//! | `Consumer::position` returns librdkafka's last stored position. | Returns Kafka's position, or [`Offset::Invalid`] when the consumer does not know it yet: the call does not wait for a lookup. | rust-rdkafka's method has no timeout. |
//! | `Consumer::seek` with `Offset::Stored`, `Offset::Invalid` or `Offset::OffsetTail`. | Refused with [`KafkaError::Seek`][`error::KafkaError::Seek`]. An assignment that adds a partition with `Stored` or `Invalid` starts it at the committed offset, and an assignment with `OffsetTail` is refused. | Kafka's Java consumer can't seek to them. |
//! | `assign` restarts a partition that stays assigned, with `Offset::Stored` or `Offset::Invalid`, at its committed offset. | The partition keeps its position. To read it again from offset `n`, assign it with `Offset::Offset(n)`. | Kafka's `assign` keeps the position of each partition that stays assigned. |
//! | `Consumer::seek` waits up to its timeout. | The seek does not wait, and ignores the timeout. | Kafka's `seek` only moves the position. |
//! | A synchronous commit takes no timeout, and librdkafka waits for it without a bound. | Its request retries for at most `default.api.timeout.ms`. Meanwhile the call waits for the commits before it to end, and it returns once both ended and their callbacks and its own ran. | Kafka's `commitSync` without a timeout retries that long, and runs the earlier callbacks before it returns. |
//! | `committed` and `committed_offsets` with `Timeout::Never` wait without a bound. | Only `Timeout::Never` selects `default.api.timeout.ms`; a finite timeout waits that long, also when it is longer. | Kafka's `committed` without a timeout waits `default.api.timeout.ms`. |
//! | A commit list may name a partition twice. | Refused with `InvalidArgument`, without the callback. | Kafka's commits take a map, which names each partition once. |
//! | librdkafka queues asynchronous commits without a bound. | While 1,024 commits wait for their callbacks, an asynchronous commit waits for the commits before it and runs their callbacks, unless a commit callback makes it. | A callback that blocks would let the queue grow without a bound. Kafka has no bound, and neither client returns `QueueFull`, so the commit waits instead. |
//! | `commit_callback` runs for every commit, auto-commits included. | Runs for the commits of `commit`, `commit_consumer_state` and `commit_message`; `commit_consumer_state` passes the assignment, without offsets. | Kafka reports no auto-commit to the application. |
//! | `subscribe` reads a topic that starts with `^` as a pattern. | Refused. | `nisshi_client::Consumer` subscribes only by name. |
//! | `unassign` while subscribed only clears librdkafka's assignment. | Gives up the subscription too, as Kafka's `assign` with an empty set does. | Java semantics. |
//! | `Headers::get` and `get_as` panic out of bounds. | The same. | Same contract. |
//! | `TopicPartitionListElem` from `elements()` can change. | It can't: `set_offset` returns an error and `set_metadata` panics. Change an element through the list. | A safe list can't lend out its elements for change from a shared borrow. |
//! | `Message::payload_mut`. | Left out. | It is an `unsafe fn`, and the workspace forbids unsafe code. |
//! | `ClientConfig::log_level` sets librdkafka's log level. | Has no effect: the consumer logs with `tracing`. | `nisshi-client` logs with `tracing`. |
//! | `ClientContext` has statistics and OAuth callbacks. | Only `log`, which the consumer never calls, and `error`, for a failed `unsubscribe` or close. | `nisshi-client` has neither. |
//! | `StreamConsumer<C, R>` runs on any `AsyncRuntime`. | `R` is bound by [`AsyncRuntime`][`util::AsyncRuntime`], and [`TokioRuntime`][`util::TokioRuntime`] is its only implementation; the awaits use Tokio's timers whatever `R` is. | `nisshi-client` runs on Tokio. |
//! | A `KafkaError` holds only its code. | The same, and the consumer logs the `nisshi_client` error that caused it, at debug level, or as a warning for the code `Fail`. Errors and `Debug` hide each value of a key that may hold a secret. | rust-rdkafka's variants have no room for a cause. |
//! | `ConsumerContext` may borrow data. | It is `'static`. | The consumer runs its driver on a thread of its own. |
//! | `get_rdkafka_version` returns librdkafka's version. | Returns this crate's version, in the same form. | There is no librdkafka. |
//!
//! Every consumer of the process runs its driver, and the calls that it blocks on, on one Tokio
//! runtime with two threads, which the first consumer starts. A blocking call
//! (`BaseConsumer::poll`, a synchronous commit, a lookup, `unsubscribe`, the drop) blocks the
//! calling thread, as rust-rdkafka's does. Inside a task of a multi-thread Tokio runtime it
//! blocks with `block_in_place`. Inside a current-thread runtime it blocks that runtime's only
//! thread: a synchronous commit until its request, which takes at most
//! `default.api.timeout.ms`, and the commits before it ended, and their callbacks and its own
//! ran; a lookup for up to its timeout, or `default.api.timeout.ms` for `Timeout::Never`; a
//! rebalance for as long as its callbacks run. Only the drop avoids it, by closing on a thread
//! of its own.
//!
//! # Configuration
//!
//! [`ClientConfig::create`] passes each key of Kafka's Java consumer to
//! `nisshi_client::Consumer`. For each key that it supports, the consumer checks the value as
//! Kafka's `ConsumerConfig` does. A Java key that it does not support, such as
//! `receive.buffer.bytes`, is logged as a warning and ignored, without a check of its value,
//! so a value that Kafka refuses passes. Values follow Java too: `auto.offset.reset` is `earliest`, `latest` or `none`, without librdkafka's
//! `smallest`, `largest`, `beginning`, `end` or `error`. librdkafka's keys translate as
//! follows:
//!
//! | librdkafka key | Translation |
//! | --- | --- |
//! | `metadata.broker.list` | `bootstrap.servers` |
//! | `fetch.wait.max.ms` | `fetch.max.wait.ms` |
//! | `fetch.message.max.bytes` | `max.partition.fetch.bytes` |
//! | `sasl.mechanisms` | `sasl.mechanism` |
//! | `auto.commit.enable` | `enable.auto.commit` |
//! | `sasl.username` and `sasl.password` | `sasl.jaas.config` with the `PlainLoginModule` or `ScramLoginModule` of `sasl.mechanism`. Each value is quoted, with its backslashes and double quotes escaped, so it reaches the consumer as set. |
//! | `ssl.ca.location` (a file) | `ssl.truststore.location` with `ssl.truststore.type=PEM`. A directory and `probe` are refused: without the key the consumer trusts the system's certificates. |
//! | `ssl.ca.pem` | `ssl.truststore.certificates` with `ssl.truststore.type=PEM` |
//! | `ssl.certificate.location` and `ssl.key.location` | The files' content as `ssl.keystore.certificate.chain` and `ssl.keystore.key`, with `ssl.keystore.type=PEM` |
//! | `ssl.certificate.pem` and `ssl.key.pem` | `ssl.keystore.certificate.chain` and `ssl.keystore.key`, with `ssl.keystore.type=PEM` |
//! | `ssl.endpoint.identification.algorithm=none` | `ssl.endpoint.identification.algorithm=` (empty), which turns off the host name check |
//! | `enable.partition.eof=false`, `enable.auto.offset.store=true`, `enable.ssl.certificate.verification=true` | Dropped: Kafka's Java consumer behaves so. Any other value is refused; for `enable.ssl.certificate.verification=false` the error says that the consumer always checks the certificate chain, and that an empty `ssl.endpoint.identification.algorithm` turns off only the host name check. |
//! | Any other key of librdkafka 2.10.0 that Kafka's Java consumer does not have, such as `debug` or `statistics.interval.ms` | Refused with [`RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN`][`types::RDKafkaConfRes::RD_KAFKA_CONF_UNKNOWN`], without its value, and with the key to use instead where one exists: `request.timeout.ms` for `socket.timeout.ms`, `metadata.max.age.ms` for `topic.metadata.refresh.interval.ms`, `fetch.max.bytes` for `receive.message.max.bytes` |
//!
//! A renamed key set together with its Java key, `max.poll.records`, and a `group.protocol`
//! other than `classic` are refused with
//! [`RDKafkaConfRes::RD_KAFKA_CONF_INVALID`][`types::RDKafkaConfRes::RD_KAFKA_CONF_INVALID`].
//! A key that neither consumer knows is logged and ignored, as Kafka does.
//!
//! # Errors
//!
//! An error of `nisshi_client` becomes the [`KafkaError`][`error::KafkaError`] variant of the
//! operation, as rust-rdkafka reports it: [`KafkaError::MessageConsumption`] from a poll
//! ([`KafkaError::MessageConsumptionFatal`] for the codes `Fatal` and `FencedInstanceId`),
//! [`KafkaError::ConsumerCommit`] from a commit, [`KafkaError::MetadataFetch`] from a lookup,
//! [`KafkaError::Subscription`] from a subscription or an assignment,
//! [`KafkaError::Seek`] from a seek, and [`KafkaError::PauseResume`] from a pause or a resume.
//! The [`RDKafkaErrorCode`][`error::RDKafkaErrorCode`] of an error is:
//!
//! | `nisshi_client` error | Code |
//! | --- | --- |
//! | A Kafka error code in a response | The code of the same number, or `Unknown` for a number that librdkafka does not name |
//! | `TopicAuthorization` | `TopicAuthorizationFailed` |
//! | `InvalidTopics` | `InvalidTopic` |
//! | `NoOffsetForPartition` (Kafka's `NoOffsetForPartitionException`) | `AutoOffsetReset` |
//! | `OffsetOutOfRange` | `OffsetOutOfRange` |
//! | `UnknownTopicOrPartition` | `UnknownTopicOrPartition` |
//! | `CorruptRecord` | `BadMessage` |
//! | `CorruptMessage` | `InvalidMessage` |
//! | `NotSubscribed`, `NotAssigned`, `Closed`, `ConcurrentPoll` (Kafka's `IllegalStateException`) | `State` |
//! | `SubscriptionsMutuallyExclusive` | `Conflict` |
//! | `NoGroupId` (Kafka's `InvalidGroupIdException`) | `UnknownGroup` |
//! | `CommitFailed` (Kafka's `CommitFailedException`) | `IllegalGeneration` |
//! | `RebalanceInProgress` | `RebalanceInProgress` |
//! | `FencedInstanceId` | `FencedInstanceId` |
//! | `RetriableCommitFailed` | The code of its response, or `OperationTimedOut` without one |
//! | `TimedOut` (Kafka's `TimeoutException`), and a timeout of a request | `OperationTimedOut` |
//! | An argument or configuration that Kafka refuses | `InvalidArgument` |
//! | `UnknownProtocol` of the group | `UnknownProtocol` |
//! | A refused SASL login | `Authentication` |
//! | A failed or refused TLS connection | `SSL` |
//! | The consumer's driver stopped | `Fatal` |
//! | A connection failed | `BrokerTransportFailure` |
//! | A broker's name does not resolve | `Resolve` |
//! | A response larger than the client reads | `MessageSizeTooLarge` |
//! | Any other error | `Fail` |
//!
//! [rust-rdkafka]: https://docs.rs/rdkafka/0.38.0/rdkafka/
//! [`KafkaError::MessageConsumption`]: error::KafkaError::MessageConsumption
//! [`KafkaError::MessageConsumptionFatal`]: error::KafkaError::MessageConsumptionFatal
//! [`KafkaError::ConsumerCommit`]: error::KafkaError::ConsumerCommit
//! [`KafkaError::MetadataFetch`]: error::KafkaError::MetadataFetch
//! [`KafkaError::Subscription`]: error::KafkaError::Subscription
//! [`KafkaError::Seek`]: error::KafkaError::Seek
//! [`KafkaError::PauseResume`]: error::KafkaError::PauseResume

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

pub mod client;
pub mod config;
pub mod consumer;
pub mod error;
pub mod message;
pub mod topic_partition_list;
pub mod types;
pub mod util;

pub use crate::{
    client::ClientContext,
    config::ClientConfig,
    message::{Message, Timestamp},
    topic_partition_list::{Offset, TopicPartitionList},
};

// rust-rdkafka's consumers, messages and streams are `Send` and `Sync`, and an application
// shares them across threads and tasks, so this crate's must be too.
const _: () = {
    const fn send_and_sync<T: Send + Sync>() {}
    send_and_sync::<consumer::BaseConsumer>();
    send_and_sync::<consumer::StreamConsumer>();
    send_and_sync::<consumer::MessageStream<'static, consumer::DefaultConsumerContext>>();
    send_and_sync::<message::BorrowedMessage<'static>>();
    send_and_sync::<message::OwnedMessage>();
    send_and_sync::<TopicPartitionList>();
    send_and_sync::<error::KafkaError>();
};
