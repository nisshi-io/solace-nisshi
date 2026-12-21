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

use std::assert_matches;

use super::*;
use crate::{client::ClientContext, message::Message as _};

mod assignment;
mod callbacks;
mod commits;

/// A callback of the context: before or after, assign or revoke, its partitions, and the
/// value of `assignment_lost` during the call.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Callback {
    Pre(&'static str, BTreeSet<Partition>, bool),
    Post(&'static str, BTreeSet<Partition>, bool),
    /// A `commit_callback`: the committed partitions, whether the commit succeeded, and the
    /// thread that ran the callback.
    Commit(BTreeSet<Partition>, bool, thread::ThreadId),
}

#[derive(Debug, Default)]
struct Recorder(Mutex<Vec<Callback>>);

fn describe(rebalance: &Rebalance<'_>) -> (&'static str, BTreeSet<Partition>) {
    match rebalance {
        Rebalance::Assign(list) => ("assign", list.entries().map(|(p, _, _)| p).collect()),
        Rebalance::Revoke(list) => ("revoke", list.entries().map(|(p, _, _)| p).collect()),
        Rebalance::Error(error) => panic!("{error}"),
    }
}

impl ClientContext for Recorder {}

impl ConsumerContext for Recorder {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let (kind, partitions) = describe(rebalance);
        lock(&self.0).push(Callback::Pre(kind, partitions, consumer.assignment_lost()));
    }

    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let (kind, partitions) = describe(rebalance);
        lock(&self.0).push(Callback::Post(kind, partitions, consumer.assignment_lost()));
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        let partitions = offsets.entries().map(|(p, _, _)| p).collect();
        lock(&self.0).push(Callback::Commit(
            partitions,
            result.is_ok(),
            thread::current().id(),
        ));
    }
}

/// A consumer without a group, whose broker does not exist: the listener's callbacks need
/// neither.
fn consumer() -> BaseConsumer<Recorder> {
    ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:1")
        .create_with_context(Recorder::default())
        .unwrap()
}

fn partitions(indexes: &[i32]) -> BTreeSet<Partition> {
    indexes
        .iter()
        .map(|index| Partition::new("orders", *index))
        .collect()
}

/// How long a test waits for a call that would deadlock without its fix.
const DEADLOCK: Duration = Duration::from_secs(5);

/// Adds an asynchronous commit of `partition` to `consumer`, which ends with `outcome` when
/// the returned sender sends.
fn pending_commit<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    partition: i32,
) -> tokio::sync::oneshot::Sender<KafkaResult<()>> {
    let (end, ended) = tokio::sync::oneshot::channel();
    let outcome = consumer
        .inner
        .client
        .spawn(async move { ended.await.unwrap_or(Err(KafkaError::Canceled)) });
    _ = consumer.inner.commits.push(
        outcome,
        TopicPartitionList::of_partitions(&partitions(&[partition])),
        false,
    );
    end
}

/// Adds an asynchronous commit of `offsets` to `consumer` that ended with `outcome`.
fn ended_commit<C: ConsumerContext>(
    consumer: &BaseConsumer<C>,
    offsets: TopicPartitionList,
    outcome: KafkaResult<()>,
) {
    let outcome = consumer.inner.client.spawn(async move { outcome });
    let deadline = Instant::now() + DEADLOCK;
    while !outcome.is_finished() {
        assert!(Instant::now() < deadline, "the commit's task did not end");
        thread::sleep(Duration::from_millis(1));
    }
    _ = consumer.inner.commits.push(outcome, offsets, false);
}

/// Returns a list of `orders` with `partition`, at `offset`.
fn orders(partition: i32, offset: i64) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    list.add_partition_offset("orders", partition, Offset::Offset(offset))
        .unwrap();
    list
}

#[test]
fn listener_runs_post_of_a_revocation_before_the_next_assignment() {
    let consumer = consumer();
    consumer.run_listener_rebalance(
        &partitions(&[0, 1]),
        ListenerRebalance::Revoked { lost: true },
    );
    assert!(consumer.assignment_lost());
    consumer.run_listener_rebalance(&partitions(&[1]), ListenerRebalance::Assigned);

    assert_eq!(
        vec![
            Callback::Pre("revoke", partitions(&[0, 1]), true),
            Callback::Post("revoke", partitions(&[0, 1]), true),
            Callback::Pre("assign", partitions(&[1]), false),
            Callback::Post("assign", partitions(&[1]), false),
        ],
        *lock(&consumer.context().0)
    );
    assert!(!consumer.assignment_lost());
}

#[test]
fn revocation_of_the_listener_waits_for_the_end_of_the_call_for_its_post() {
    let consumer = consumer();
    consumer.run_listener_rebalance(
        &partitions(&[0]),
        ListenerRebalance::Revoked { lost: false },
    );
    assert_eq!(
        vec![Callback::Pre("revoke", partitions(&[0]), false)],
        *lock(&consumer.context().0)
    );

    consumer.finish_revocations();
    assert_eq!(
        Some(&Callback::Post("revoke", partitions(&[0]), false)),
        lock(&consumer.context().0).last()
    );
}

#[test]
fn records_beyond_the_first_of_a_step_are_buffered_for_the_next_steps() {
    let consumer = consumer();
    let record = |offset| ConsumerRecord {
        topic: "orders".into(),
        partition: 0,
        offset,
        timestamp: 0,
        timestamp_type: nisshi_sans_io::TimestampType::CreateTime,
        key: None,
        value: None,
        headers: Vec::new(),
        leader_epoch: None,
    };
    lock(&consumer.inner.buffered).extend([record(4), record(5)]);

    let offsets = (0..2)
        .map(|_| match consumer.step() {
            Ok(Step::Message(message)) => message.offset(),
            _ => panic!("the step returned no buffered record"),
        })
        .collect::<Vec<_>>();
    assert_eq!(vec![4, 5], offsets);
}

#[test]
fn refused_secret_of_the_client_is_hidden() {
    let error = creation_error(nisshi_client::Error::Config(
        nisshi_client::consumer::ConfigError::InvalidValue {
            key: "ssl.keystore.key".into(),
            value: "s3cr3t".into(),
            reason: "not a key".into(),
        },
    ));
    assert!(!error.to_string().contains("s3cr3t"), "{error}");
    assert!(!format!("{error:?}").contains("s3cr3t"), "{error:?}");
}
