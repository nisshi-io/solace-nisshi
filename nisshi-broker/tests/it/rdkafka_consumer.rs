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

//! `nisshi_rdkafka`'s consumers, the rust-rdkafka facade over `nisshi_client::Consumer`,
//! against the broker over TCP, on the memory engine: a `StreamConsumer` in a group that
//! commits each message, the context's rebalance callbacks with two consumers, streams that
//! are dropped while the group rebalances, and a `BaseConsumer` polled from a thread, from
//! `spawn_blocking` and from a task.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread::ThreadId,
    time::{Duration, Instant},
};

use anyhow::{Result, bail, ensure};
use futures::StreamExt as _;
use nisshi_client::consumer::Partition;
use nisshi_rdkafka::{
    ClientConfig, ClientContext, Message as _, Offset, TopicPartitionList,
    consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance, StreamConsumer},
    error::KafkaResult,
};
use tokio::{net::TcpStream, time::timeout};

use crate::{
    client_consumer::{TEST_TIMEOUT, config, create_topic, flatten, partitions, produce_to_each},
    common::{alphanumeric_string, init_tracing, wire::RunningBroker, wire::spawn_broker},
};

/// How long a test awaits one message before it turns to the next consumer.
const RECV: Duration = Duration::from_millis(100);

/// Which way a rebalance callback moves partitions.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Assign,
    Revoke,
}

/// A call of a rebalance callback: before or after the change, which partitions it moves,
/// and how many partitions the consumer owned during the call.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Callback {
    Pre(Kind, BTreeSet<Partition>, usize),
    Post(Kind, BTreeSet<Partition>, usize),
}

/// A context that records each rebalance callback, and the outcome of each commit.
#[derive(Debug, Default)]
struct Recorder {
    callbacks: Mutex<Vec<Callback>>,
    /// The value of `assignment_lost` during each `pre_rebalance`.
    lost: Mutex<Vec<(Kind, bool)>>,
    /// The thread of each revocation callback.
    revocation_threads: Mutex<Vec<ThreadId>>,
    commits: Mutex<Vec<KafkaResult<()>>>,
    /// The offsets of each commit that reached `commit_callback`.
    committed: Mutex<Vec<Vec<(Partition, Offset)>>>,
    /// Whether `pre_rebalance` commits the consumer's positions before a revocation.
    commit_on_revoke: bool,
    /// Whether `pre_rebalance` commits the consumer's positions asynchronously before a
    /// revocation.
    async_commit_on_revoke: bool,
    /// Whether `pre_rebalance` unsubscribes before a revocation.
    unsubscribe_on_revoke: bool,
    /// When set, `pre_rebalance` of a revocation sends on the first channel, and then waits
    /// until the second ends.
    hold_revoke: Option<Mutex<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    /// How long `commit_callback` takes before it records the commit.
    commit_callback_delay: Duration,
}

impl Recorder {
    fn callbacks(&self) -> Vec<Callback> {
        self.callbacks.lock().unwrap().clone()
    }

    fn commits(&self) -> Vec<KafkaResult<()>> {
        self.commits.lock().unwrap().clone()
    }

    fn lost(&self) -> Vec<(Kind, bool)> {
        self.lost.lock().unwrap().clone()
    }
}

/// Returns the partitions of `list`.
fn partitions_of(list: &TopicPartitionList) -> BTreeSet<Partition> {
    list.elements()
        .iter()
        .map(|element| Partition::new(element.topic(), element.partition()))
        .collect()
}

/// Returns a list of `partitions`, without offsets.
fn list_of(partitions: &BTreeSet<Partition>) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    for partition in partitions {
        _ = list.add_partition(&partition.topic, partition.index);
    }
    list
}

fn owned(consumer: &BaseConsumer<Recorder>) -> usize {
    consumer
        .assignment()
        .map_or(0, |assignment| assignment.count())
}

fn kind_of(rebalance: &Rebalance<'_>) -> (Kind, BTreeSet<Partition>) {
    match rebalance {
        Rebalance::Assign(list) => (Kind::Assign, partitions_of(list)),
        Rebalance::Revoke(list) => (Kind::Revoke, partitions_of(list)),
        Rebalance::Error(error) => panic!("unexpected rebalance error: {error}"),
    }
}

impl ClientContext for Recorder {}

impl ConsumerContext for Recorder {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let (kind, partitions) = kind_of(rebalance);
        self.callbacks
            .lock()
            .unwrap()
            .push(Callback::Pre(kind, partitions, owned(consumer)));
        self.lost
            .lock()
            .unwrap()
            .push((kind, consumer.assignment_lost()));
        if kind == Kind::Revoke {
            self.revocation_threads
                .lock()
                .unwrap()
                .push(std::thread::current().id());
        }

        if self.commit_on_revoke && kind == Kind::Revoke {
            let outcome = consumer.commit_consumer_state(CommitMode::Sync);
            self.commits.lock().unwrap().push(outcome);
        }
        if self.async_commit_on_revoke && kind == Kind::Revoke {
            let outcome = consumer.commit_consumer_state(CommitMode::Async);
            self.commits.lock().unwrap().push(outcome);
        }
        if self.unsubscribe_on_revoke && kind == Kind::Revoke {
            consumer.unsubscribe();
        }
        if let Some(hold) = self.hold_revoke.as_ref().filter(|_| kind == Kind::Revoke) {
            let hold = hold.lock().unwrap();
            _ = hold.0.send(());
            _ = hold.1.recv();
        }
    }

    fn post_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        let (kind, partitions) = kind_of(rebalance);
        self.callbacks
            .lock()
            .unwrap()
            .push(Callback::Post(kind, partitions, owned(consumer)));
    }

    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        std::thread::sleep(self.commit_callback_delay);
        self.committed.lock().unwrap().push(
            offsets
                .elements()
                .iter()
                .map(|element| {
                    (
                        Partition::new(element.topic(), element.partition()),
                        element.offset(),
                    )
                })
                .collect(),
        );
        self.commits.lock().unwrap().push(result);
    }
}

/// The facade's configuration of a consumer of `broker`, in `group` when it has one.
fn client_config(broker: &RunningBroker, group: Option<&str>) -> ClientConfig {
    config(broker, group).into_iter().collect()
}

/// A topic of four partitions, with five records in each, and a group to consume it.
struct Topic {
    broker: RunningBroker,
    name: String,
    group: String,
    all: BTreeSet<Partition>,
}

impl Topic {
    async fn new() -> Result<Self> {
        let broker = spawn_broker(None).await?;
        let name = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &name, 4).await?;
        let all = partitions(&name, 4);
        _ = produce_to_each(&broker, &all, 5).await?;

        Ok(Self {
            broker,
            group: alphanumeric_string(15),
            name,
            all: all.into_iter().collect(),
        })
    }

    fn consumer(&self, recorder: Recorder) -> Result<StreamConsumer<Recorder>> {
        let consumer: StreamConsumer<Recorder> =
            client_config(&self.broker, Some(&self.group)).create_with_context(recorder)?;
        consumer.subscribe(&[&self.name])?;
        Ok(consumer)
    }
}

fn owns<C: ConsumerContext>(consumer: &impl Consumer<C>, count: usize) -> bool {
    consumer
        .assignment()
        .is_ok_and(|assignment| assignment.count() == count)
}

/// Awaits a message of `consumer` for at most [`RECV`], and drops it. Returns the error of a
/// receive that fails, and `Ok` when [`RECV`] passes first.
async fn recv_or_idle(consumer: &StreamConsumer<Recorder>) -> Result<()> {
    match timeout(RECV, consumer.recv()).await {
        Ok(received) => received.map(drop).map_err(Into::into),
        Err(_elapsed) => Ok(()),
    }
}

/// Awaits the messages of `consumer` until a receive fails.
async fn recv_forever(consumer: &StreamConsumer<Recorder>) -> Result<()> {
    loop {
        recv_or_idle(consumer).await?;
    }
}

/// Awaits a message of each consumer in turn, for at most [`RECV`] each, until `done` holds.
async fn recv_until(
    consumers: &[&StreamConsumer<Recorder>],
    done: impl Fn() -> bool,
) -> Result<()> {
    timeout(TEST_TIMEOUT, async {
        while !done() {
            for consumer in consumers {
                recv_or_idle(consumer).await?;
            }
        }
        Ok(())
    })
    .await?
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_consumer_commits_each_message_that_it_receives() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 2).await?;
        let all = partitions(&topic, 2);
        let expected = flatten(&produce_to_each(&broker, &all, 5).await?);

        let consumer: StreamConsumer<Recorder> =
            client_config(&broker, Some(&alphanumeric_string(15)))
                .create_with_context(Recorder::default())?;
        let recorder = Arc::clone(consumer.context());
        consumer.subscribe(&[&topic])?;

        let mut consumed = BTreeSet::new();
        let mut messages = consumer.stream();
        while consumed.len() < expected.len() {
            let message = messages.next().await.unwrap()?;
            consumer.commit_message(&message, CommitMode::Sync)?;
            _ = consumed.insert((
                Partition::new(message.topic(), message.partition()),
                message.payload_view::<str>().unwrap()?.to_owned(),
            ));
        }
        drop(messages);
        assert_eq!(expected, consumed);

        let committed = consumer.committed(Duration::from_secs(10))?;
        for element in committed.elements() {
            assert_eq!(Offset::Offset(5), element.offset(), "{element:?}");
        }
        assert_eq!(2, committed.count());

        // The context hears of each synchronous commit.
        assert_eq!(expected.len(), recorder.commits().len());
        assert!(recorder.commits().iter().all(Result::is_ok));
        Ok(())
    })
    .await?
}

/// Kafka's eager protocol revokes every partition before the member rejoins, and then
/// assigns the new ones. `pre_rebalance` of a revocation runs while the consumer still owns
/// the partitions, and `post_rebalance` after it gave them up.
#[tokio::test(flavor = "multi_thread")]
async fn context_sees_pre_then_post_rebalance_in_order_with_two_consumers() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let first = topic.consumer(Recorder::default())?;
    let first_recorder = Arc::clone(first.context());
    recv_until(&[&first], || owns(&first, 4)).await?;

    let second = topic.consumer(Recorder::default())?;
    recv_until(&[&first, &second], || owns(&first, 2) && owns(&second, 2)).await?;

    let mine = partitions_of(&first.assignment()?);
    assert_eq!(
        vec![
            Callback::Pre(Kind::Assign, topic.all.clone(), 4),
            Callback::Post(Kind::Assign, topic.all.clone(), 4),
            Callback::Pre(Kind::Revoke, topic.all.clone(), 4),
            Callback::Post(Kind::Revoke, topic.all.clone(), 0),
            Callback::Pre(Kind::Assign, mine.clone(), 2),
            Callback::Post(Kind::Assign, mine, 2),
        ],
        first_recorder.callbacks()
    );
    Ok(())
}

/// A stream that the application drops while it waits loses nothing: the consumer runs each
/// rebalance whole inside one step, so the group stabilizes, and no callback runs twice.
#[tokio::test(flavor = "multi_thread")]
async fn dropped_streams_do_not_stall_the_group() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let first = topic.consumer(Recorder::default())?;
    let first_recorder = Arc::clone(first.context());
    recv_until(&[&first], || owns(&first, 4)).await?;

    let second = topic.consumer(Recorder::default())?;
    timeout(TEST_TIMEOUT, async {
        while !owns(&first, 2) || !owns(&second, 2) {
            // Each wait drops a new stream of the first consumer after a few milliseconds.
            if let Ok(Some(received)) =
                timeout(Duration::from_millis(5), first.stream().next()).await
            {
                _ = received?;
            }
            recv_or_idle(&second).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    let revocations = first_recorder
        .callbacks()
        .into_iter()
        .filter(|callback| {
            matches!(
                callback,
                Callback::Pre(Kind::Revoke, ..) | Callback::Post(Kind::Revoke, ..)
            )
        })
        .count();
    assert_eq!(2, revocations, "{:?}", first_recorder.callbacks());

    // Dropping the first consumer leaves the group, so the second owns every partition long
    // before the first's session timeout of 10 s.
    drop(first);
    timeout(Duration::from_secs(5), async {
        while !owns(&second, 4) {
            recv_or_idle(&second).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

/// The drop closes the consumer: `pre_rebalance` of the revocation commits while the
/// consumer still owns its partitions, and another consumer of the group sees the commits.
#[tokio::test(flavor = "multi_thread")]
async fn drop_runs_the_revocation_callbacks_and_their_commit_succeeds() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let consumer = topic.consumer(Recorder {
        commit_on_revoke: true,
        ..Recorder::default()
    })?;
    let recorder = Arc::clone(consumer.context());
    let mut received = 0;
    timeout(TEST_TIMEOUT, async {
        while received < 20 {
            _ = consumer.recv().await?;
            received += 1;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    let thread = std::thread::current().id();
    drop(consumer);
    // Kafka runs the listener of `close` on the thread that calls it.
    assert_eq!(vec![thread], *recorder.revocation_threads.lock().unwrap());

    // The commit of `pre_rebalance`, and its `commit_callback`.
    assert_eq!(2, recorder.commits().len(), "{:?}", recorder.commits());
    assert!(recorder.commits().iter().all(Result::is_ok));
    assert_eq!(
        Some(&Callback::Post(Kind::Revoke, topic.all.clone(), 0)),
        recorder.callbacks().last()
    );

    let other: BaseConsumer = client_config(&topic.broker, Some(&topic.group)).create()?;
    let committed = other.committed_offsets(list_of(&topic.all), Duration::from_secs(10))?;
    for element in committed.elements() {
        assert_eq!(Offset::Offset(5), element.offset(), "{element:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unsubscribe_runs_the_revocation_callbacks() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let consumer = topic.consumer(Recorder::default())?;
    let recorder = Arc::clone(consumer.context());
    recv_until(&[&consumer], || owns(&consumer, 4)).await?;

    let thread = std::thread::current().id();
    consumer.unsubscribe();
    assert!(owns(&consumer, 0));
    assert!(!consumer.assignment_lost());
    // Kafka runs the listener of `unsubscribe` on the thread that calls it.
    assert_eq!(vec![thread], *recorder.revocation_threads.lock().unwrap());
    assert_eq!(
        vec![
            Callback::Pre(Kind::Revoke, topic.all.clone(), 4),
            Callback::Post(Kind::Revoke, topic.all.clone(), 0),
        ],
        recorder.callbacks()[2..]
    );
    Ok(())
}

/// Polls `consumer` until it returned `count` messages, and returns their offsets.
fn poll_offsets(consumer: &BaseConsumer, count: usize) -> Result<Vec<i64>> {
    let mut offsets = Vec::new();
    let started = Instant::now();
    while offsets.len() < count {
        ensure!(started.elapsed() < TEST_TIMEOUT, "polled {offsets:?}");
        if let Some(message) = consumer.poll(Duration::from_millis(100)) {
            offsets.push(message?.offset());
        }
    }
    Ok(offsets)
}

fn assignment_of(partition: &Partition, offset: Offset) -> Result<TopicPartitionList> {
    let mut assignment = TopicPartitionList::new();
    assignment.add_partition_offset(&partition.topic, partition.index, offset)?;
    Ok(assignment)
}

/// A thread without a Tokio runtime creates and polls a consumer: the consumer runs its
/// driver on a runtime of its own.
#[tokio::test(flavor = "multi_thread")]
async fn base_consumer_polls_from_a_plain_thread() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let partition = topic.all.first().cloned().unwrap();
    let config = client_config(&topic.broker, None);

    let offsets = tokio::task::spawn_blocking(move || {
        std::thread::spawn(move || -> Result<Vec<i64>> {
            ensure!(tokio::runtime::Handle::try_current().is_err());
            let consumer: BaseConsumer = config.create()?;
            consumer.assign(&assignment_of(&partition, Offset::Offset(2))?)?;
            poll_offsets(&consumer, 3)
        })
        .join()
    })
    .await?
    .map_err(|_| anyhow::anyhow!("the polling thread panicked"))??;

    assert_eq!(vec![2, 3, 4], offsets);
    Ok(())
}

/// What commits the position of a consumer.
#[derive(Clone, Copy, Debug)]
enum Committer {
    /// The application calls `commit_consumer_state`.
    Application,
    /// The close commits, because `enable.auto.commit` is set and its interval does not pass
    /// before the close.
    AutoCommitOfClose,
}

/// A blocking task polls one message of a partition, and `committer` commits the consumer's
/// position. The commit covers only the delivered message, also when the consumer fetched
/// more, so a new consumer of the group resumes at the next message.
async fn poll_one_and_commit_inside_spawn_blocking(committer: Committer) -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let partition = topic.all.first().cloned().unwrap();
    let mut config = client_config(&topic.broker, Some(&topic.group));
    if let Committer::AutoCommitOfClose = committer {
        _ = config
            .set("enable.auto.commit", "true")
            .set("auto.commit.interval.ms", "600000");
    }
    let consumer: BaseConsumer = config.create()?;

    let task_partition = partition.clone();
    let (offsets, position) = tokio::task::spawn_blocking(move || -> Result<_> {
        consumer.assign(&assignment_of(&task_partition, Offset::Beginning)?)?;
        let offsets = poll_offsets(&consumer, 1)?;
        let position = consumer.position()?.elements()[0].offset();
        if let Committer::Application = committer {
            consumer.commit_consumer_state(CommitMode::Sync)?;
            let committed = consumer.committed(Duration::from_secs(10))?;
            ensure!(
                committed.elements()[0].offset() == Offset::Offset(1),
                "{committed:?}"
            );
        }
        drop(consumer);
        Ok((offsets, position))
    })
    .await??;
    assert_eq!(vec![0], offsets);
    assert_eq!(Offset::Offset(1), position);

    let next: BaseConsumer = client_config(&topic.broker, Some(&topic.group)).create()?;
    next.assign(&assignment_of(&partition, Offset::Stored)?)?;
    assert_eq!(
        Offset::Offset(1),
        next.committed(Duration::from_secs(10))?.elements()[0].offset()
    );
    assert_eq!(vec![1], poll_offsets(&next, 1)?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn base_consumer_polls_and_commits_inside_spawn_blocking() -> Result<()> {
    poll_one_and_commit_inside_spawn_blocking(Committer::Application).await
}

#[tokio::test(flavor = "multi_thread")]
async fn base_consumer_polls_and_auto_commits_on_close_inside_spawn_blocking() -> Result<()> {
    poll_one_and_commit_inside_spawn_blocking(Committer::AutoCommitOfClose).await
}

/// A task of a multi-thread runtime polls and commits directly, as rust-rdkafka allows: the
/// consumer blocks with `block_in_place`.
#[tokio::test(flavor = "multi_thread")]
async fn base_consumer_polls_inside_a_task_of_a_multi_thread_runtime() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let partition = topic.all.first().cloned().unwrap();
    let consumer: BaseConsumer = client_config(&topic.broker, Some(&topic.group)).create()?;

    consumer.assign(&assignment_of(&partition, Offset::End)?)?;
    consumer.seek(&partition.topic, partition.index, Offset::Offset(3), None)?;
    assert_eq!(vec![3, 4], poll_offsets(&consumer, 2)?);

    consumer.commit(
        &assignment_of(&partition, Offset::Offset(4))?,
        CommitMode::Sync,
    )?;
    assert_eq!(
        Offset::Offset(4),
        consumer.committed(Duration::from_secs(10))?.elements()[0].offset()
    );

    // A seek to a logical offset that Kafka's Java consumer does not have is refused.
    assert!(
        consumer
            .seek(
                &partition.topic,
                partition.index,
                Offset::OffsetTail(1),
                None
            )
            .is_err()
    );
    Ok(())
}

/// A consumer that does not poll within `max.poll.interval.ms` leaves its group. Its next poll
/// rejoins, and Kafka calls `onPartitionsLost` for the partitions of the generation that it
/// left, which the facade passes as a revocation with `assignment_lost` set. The next
/// assignment clears it.
#[tokio::test(flavor = "multi_thread")]
async fn assignment_lost_is_set_in_pre_rebalance_for_lost_partitions_and_cleared_on_assign()
-> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let consumer: StreamConsumer<Recorder> = client_config(&topic.broker, Some(&topic.group))
        .set("max.poll.interval.ms", "1000")
        .create_with_context(Recorder::default())?;
    consumer.subscribe(&[&topic.name])?;
    let recorder = Arc::clone(consumer.context());
    recv_until(&[&consumer], || owns(&consumer, 4)).await?;
    assert!(!consumer.assignment_lost());

    // The consumer does not poll for longer than its poll interval.
    tokio::time::sleep(Duration::from_secs(3)).await;
    recv_until(&[&consumer], || {
        recorder.lost().len() >= 3 && owns(&consumer, 4)
    })
    .await?;

    assert_eq!(
        vec![
            (Kind::Assign, false),
            (Kind::Revoke, true),
            (Kind::Assign, false),
        ],
        recorder.lost()
    );
    assert!(!consumer.assignment_lost());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn async_commit_calls_commit_callback_with_its_offsets_before_drop_returns() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    // The callback outlasts the close, so the drop returns before it unless the drop waits.
    let consumer = topic.consumer(Recorder {
        commit_callback_delay: Duration::from_secs(1),
        ..Recorder::default()
    })?;
    let recorder = Arc::clone(consumer.context());

    let message = timeout(TEST_TIMEOUT, consumer.recv()).await??;
    let partition = Partition::new(message.topic(), message.partition());
    let next = Offset::Offset(message.offset() + 1);
    consumer.commit_message(&message, CommitMode::Async)?;
    drop(message);
    drop(consumer);

    assert_eq!(
        vec![vec![(partition, next)]],
        *recorder.committed.lock().unwrap()
    );
    assert!(recorder.commits().iter().all(Result::is_ok));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn async_commit_in_the_revocation_of_drop_calls_commit_callback_before_drop_returns()
-> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    // The callback outlasts the close, so the drop returns before it unless the drop waits.
    let consumer = topic.consumer(Recorder {
        async_commit_on_revoke: true,
        commit_callback_delay: Duration::from_secs(1),
        ..Recorder::default()
    })?;
    let recorder = Arc::clone(consumer.context());
    recv_until(&[&consumer], || owns(&consumer, 4)).await?;

    drop(consumer);

    // The commit of `pre_rebalance`, and its `commit_callback`. The close may leave the
    // group before the coordinator answers the commit, so the test checks only that the
    // callback reported it.
    assert_eq!(2, recorder.commits().len(), "{:?}", recorder.commits());
    let committed = recorder.committed.lock().unwrap().clone();
    assert_eq!(1, committed.len(), "{committed:?}");
    assert_eq!(
        topic.all,
        committed[0]
            .iter()
            .map(|(partition, _)| partition.clone())
            .collect()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unsubscribe_while_a_poll_runs_a_revocation_runs_its_callback_once() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let (entered, entering) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let first = Arc::new(topic.consumer(Recorder {
        hold_revoke: Some(Mutex::new((entered, released))),
        ..Recorder::default()
    })?);
    let recorder = Arc::clone(first.context());
    recv_until(&[&first], || owns(&*first, 4)).await?;

    // The second member's join revokes the partitions of the first, whose poll then holds
    // in `pre_rebalance`.
    let second = topic.consumer(Recorder::default())?;
    let polling = {
        let first = Arc::clone(&first);
        tokio::spawn(async move { recv_forever(&first).await })
    };
    timeout(TEST_TIMEOUT, async {
        while entering.try_recv().is_err() {
            recv_or_idle(&second).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    let unsubscribing = {
        let first = Arc::clone(&first);
        tokio::task::spawn_blocking(move || first.unsubscribe())
    };
    // The fix is checked only when the unsubscribe reaches the poll's step before the release;
    // on a slow machine it may not, and the test then passes without checking it.
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(release);
    timeout(TEST_TIMEOUT, unsubscribing).await??;
    polling.abort();

    let revocations = recorder
        .callbacks()
        .into_iter()
        .filter(|callback| *callback == Callback::Pre(Kind::Revoke, topic.all.clone(), 4))
        .count();
    assert_eq!(1, revocations, "{:?}", recorder.callbacks());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn revoke_callback_of_a_poll_that_unsubscribes_runs_once_and_leaves() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let first = topic.consumer(Recorder {
        unsubscribe_on_revoke: true,
        ..Recorder::default()
    })?;
    let recorder = Arc::clone(first.context());
    recv_until(&[&first], || owns(&first, 4)).await?;

    // The second member's join revokes the partitions of the first inside its poll. The
    // poll in which the first leaves fails, as Kafka's poll without a subscription does, so
    // the test stops polling it then.
    let second = topic.consumer(Recorder::default())?;
    timeout(TEST_TIMEOUT, async {
        while !owns(&second, 4) {
            recv_or_idle(&second).await?;
            if first.subscription()?.count() > 0
                && let Err(error) = recv_or_idle(&first).await
                && first.subscription()?.count() > 0
            {
                return Err(error);
            }
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    assert!(owns(&first, 0));
    let revocations = recorder
        .callbacks()
        .into_iter()
        .filter(|callback| *callback == Callback::Pre(Kind::Revoke, topic.all.clone(), 4))
        .count();
    assert_eq!(1, revocations, "{:?}", recorder.callbacks());
    Ok(())
}

/// rust-rdkafka's poll returns `None` after it served a rebalance, also when the timeout has
/// not passed and a message is ready.
#[tokio::test(flavor = "multi_thread")]
async fn base_consumer_poll_returns_none_after_a_rebalance() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let consumer: BaseConsumer<Recorder> =
        client_config(&topic.broker, Some(&topic.group)).create_with_context(Recorder::default())?;
    consumer.subscribe(&[&topic.name])?;

    let started = Instant::now();
    assert!(consumer.poll(TEST_TIMEOUT).is_none());
    assert!(started.elapsed() < TEST_TIMEOUT);
    assert_eq!(
        vec![
            Callback::Pre(Kind::Assign, topic.all.clone(), 4),
            Callback::Post(Kind::Assign, topic.all.clone(), 4),
        ],
        consumer.context().callbacks()
    );

    assert!(
        consumer
            .poll(TEST_TIMEOUT)
            .is_some_and(|message| message.is_ok())
    );
    Ok(())
}

/// The first consumer commits in `pre_rebalance` of the revocation, inside a poll, so the
/// second consumer starts each of its partitions at the offset after the records that the first
/// read.
#[tokio::test(flavor = "multi_thread")]
async fn commit_in_pre_rebalance_succeeds_when_a_second_consumer_joins() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let first = topic.consumer(Recorder {
        commit_on_revoke: true,
        ..Recorder::default()
    })?;
    let recorder = Arc::clone(first.context());
    let mut read = 0;
    timeout(TEST_TIMEOUT, async {
        while read < 20 {
            _ = first.recv().await?;
            read += 1;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    let second = topic.consumer(Recorder::default())?;
    timeout(TEST_TIMEOUT, async {
        while !owns(&first, 2) || !owns(&second, 2) {
            recv_or_idle(&first).await?;
            if let Ok(received) = timeout(RECV, second.recv()).await {
                let message = received?;
                bail!(
                    "the second consumer received {}/{} at {} before the markers",
                    message.topic(),
                    message.partition(),
                    message.offset()
                );
            }
        }
        Ok(())
    })
    .await??;
    assert_eq!(Some(true), recorder.commits().first().map(Result::is_ok));

    let transferred = partitions_of(&second.assignment()?);
    for element in second.committed(Duration::from_secs(10))?.elements() {
        assert_eq!(Offset::Offset(5), element.offset(), "{element:?}");
    }

    // Each transferred partition gets a marker at offset 5. A second consumer that starts at
    // the committed offset receives the markers before any other message.
    let markers = produce_to_each(
        &topic.broker,
        &transferred.iter().cloned().collect::<Vec<_>>(),
        1,
    )
    .await?;
    let mut received = BTreeMap::new();
    timeout(TEST_TIMEOUT, async {
        while received.len() < transferred.len() {
            let message = second.recv().await?;
            let partition = Partition::new(message.topic(), message.partition());
            let payload = message.payload_view::<str>().unwrap()?.to_owned();
            ensure!(
                received
                    .insert(partition.clone(), (message.offset(), payload))
                    .is_none(),
                "{partition:?} delivered twice: {received:?}"
            );
        }
        Ok(())
    })
    .await??;

    let expected = markers
        .into_iter()
        .map(|(partition, mut values)| (partition, (5, values.remove(0))))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(expected, received);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn stream_consumer_shared_by_two_tasks_delivers_each_message_once() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let consumer: Arc<StreamConsumer> = Arc::new(client_config(&topic.broker, None).create()?);
    let mut assignment = list_of(&topic.all);
    assignment.set_all_offsets(Offset::Beginning)?;
    consumer.assign(&assignment)?;

    let received = Arc::new(AtomicUsize::new(0));
    let tasks = (0..2)
        .map(|_| {
            let consumer = Arc::clone(&consumer);
            let received = Arc::clone(&received);
            tokio::spawn(async move {
                let mut offsets = Vec::new();
                while received.load(Ordering::SeqCst) < 20 {
                    if let Ok(message) = timeout(RECV, consumer.recv()).await {
                        let message = message?;
                        offsets.push((
                            Partition::new(message.topic(), message.partition()),
                            message.offset(),
                        ));
                        _ = received.fetch_add(1, Ordering::SeqCst);
                    }
                }
                Ok::<_, anyhow::Error>(offsets)
            })
        })
        .collect::<Vec<_>>();

    let mut all = Vec::new();
    for task in tasks {
        all.extend(timeout(TEST_TIMEOUT, task).await???);
    }
    let unique = all.iter().cloned().collect::<BTreeSet<_>>();
    assert_eq!(20, all.len(), "{all:?}");
    assert_eq!(20, unique.len(), "{all:?}");
    Ok(())
}

/// A current-thread runtime runs the consumer, and the broker runs on a runtime of its own, so
/// that the consumer's blocking calls stop only the consumer's thread.
#[test]
fn stream_consumer_on_a_current_thread_runtime() -> Result<()> {
    let _guard = init_tracing()?;
    let brokers = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let topic = brokers.block_on(Topic::new())?;

    let consumer_runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let recorder = consumer_runtime.block_on(async {
        let consumer = topic.consumer(Recorder::default())?;
        let recorder = Arc::clone(consumer.context());
        let mut read = BTreeSet::new();
        timeout(TEST_TIMEOUT, async {
            while read.len() < 20 {
                let message = consumer.recv().await?;
                consumer.commit_message(&message, CommitMode::Async)?;
                _ = read.insert((message.partition(), message.offset()));
            }
            consumer.commit_consumer_state(CommitMode::Sync)?;
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        drop(consumer);
        Ok::<_, anyhow::Error>(recorder)
    })?;

    ensure!(recorder.commits().iter().all(Result::is_ok));
    let other: BaseConsumer = client_config(&topic.broker, Some(&topic.group)).create()?;
    let committed = other.committed_offsets(list_of(&topic.all), Duration::from_secs(10))?;
    for element in committed.elements() {
        assert_eq!(Offset::Offset(5), element.offset(), "{element:?}");
    }
    drop(other);
    drop(topic);
    Ok(())
}

/// The broker runs on the test's current-thread runtime, so a drop that blocked the thread for
/// its close would stop the broker that the close waits for.
#[tokio::test]
async fn drop_on_a_current_thread_runtime_returns_promptly() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;

    let first = topic.consumer(Recorder::default())?;
    recv_until(&[&first], || owns(&first, 4)).await?;

    let started = Instant::now();
    drop(first);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );

    // The close left the group, so a second consumer owns every partition long before the
    // first's session timeout of 10 s.
    let second = topic.consumer(Recorder::default())?;
    timeout(Duration::from_secs(8), async {
        while !owns(&second, 4) {
            recv_or_idle(&second).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    Ok(())
}

/// A context whose `commit_callback` records the offset of each commit that it reports, and
/// commits `then` asynchronously, on the same partition, when it reports `after`.
#[derive(Debug)]
struct Recommitter {
    consumer: std::sync::OnceLock<std::sync::Weak<BaseConsumer<Recommitter>>>,
    partition: Partition,
    after: i64,
    then: i64,
    reported: Mutex<Vec<i64>>,
}

impl ClientContext for Recommitter {}

impl ConsumerContext for Recommitter {
    fn commit_callback(&self, result: KafkaResult<()>, offsets: &TopicPartitionList) {
        assert!(result.is_ok(), "{result:?}");
        for element in offsets.elements() {
            let Offset::Offset(offset) = element.offset() else {
                continue;
            };
            self.reported.lock().unwrap().push(offset);
            if offset == self.after
                && let Some(consumer) = self.consumer.get().and_then(std::sync::Weak::upgrade)
            {
                consumer
                    .commit(
                        &assignment_of(&self.partition, Offset::Offset(self.then)).unwrap(),
                        CommitMode::Async,
                    )
                    .unwrap();
            }
        }
    }
}

/// A synchronous commit is sent before a commit that the callback of an earlier commit makes
/// while it waits, as its callback runs before that commit's: the callback of 10 commits 30
/// asynchronously while the synchronous commit of 20 waits, and the group keeps 30.
#[tokio::test(flavor = "multi_thread")]
async fn sync_commit_is_sent_before_a_commit_that_an_earlier_callback_makes() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let partition = topic.all.first().cloned().unwrap();
    let config = client_config(&topic.broker, Some(&topic.group));

    let (reported, committed) = tokio::task::spawn_blocking(move || -> Result<_> {
        let consumer: BaseConsumer<Recommitter> = config.create_with_context(Recommitter {
            consumer: std::sync::OnceLock::new(),
            partition: partition.clone(),
            after: 10,
            then: 30,
            reported: Mutex::new(Vec::new()),
        })?;
        let consumer = Arc::new(consumer);
        consumer
            .context()
            .consumer
            .set(Arc::downgrade(&consumer))
            .unwrap();
        consumer.assign(&assignment_of(&partition, Offset::Offset(0))?)?;

        consumer.commit(
            &assignment_of(&partition, Offset::Offset(10))?,
            CommitMode::Async,
        )?;
        consumer.commit(
            &assignment_of(&partition, Offset::Offset(20))?,
            CommitMode::Sync,
        )?;
        let context = Arc::clone(consumer.context());
        // The drop closes the consumer, which runs the callback of the commit of 30.
        drop(Arc::into_inner(consumer).unwrap());
        let reported = context.reported.lock().unwrap().clone();

        let reader: BaseConsumer = config.create()?;
        let committed =
            reader.committed_offsets(assignment_of(&partition, Offset::Invalid)?, TEST_TIMEOUT)?;
        Ok((
            reported,
            committed
                .find_partition(&partition.topic, partition.index)
                .map(|entry| entry.offset()),
        ))
    })
    .await??;

    assert_eq!(vec![10, 20, 30], reported);
    assert_eq!(Some(Offset::Offset(30)), committed);
    Ok(())
}

/// How many times two threads commit at once in
/// `concurrent_commits_report_in_the_order_that_they_are_sent`.
const CONCURRENT_COMMIT_ROUNDS: i64 = 50;

/// Two threads that commit to one partition at once, one synchronously and one
/// asynchronously, see their callbacks report in the order that the client sends the commits:
/// after each round, the group keeps the offset whose callback reported last.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_commits_report_in_the_order_that_they_are_sent() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = Topic::new().await?;
    let partition = topic.all.first().cloned().unwrap();
    let config = client_config(&topic.broker, Some(&topic.group));

    tokio::task::spawn_blocking(move || -> Result<()> {
        let consumer: Arc<BaseConsumer<Recorder>> =
            Arc::new(config.create_with_context(Recorder::default())?);
        consumer.assign(&assignment_of(&partition, Offset::Offset(0))?)?;

        for round in 0..CONCURRENT_COMMIT_ROUNDS {
            // Both threads wait here, so that their commits reach the consumer at once.
            let start = Arc::new(std::sync::Barrier::new(2));
            let committers = [
                (CommitMode::Sync, 2 * round + 1),
                (CommitMode::Async, 2 * round + 2),
            ]
            .map(|(mode, offset)| {
                let consumer = Arc::clone(&consumer);
                let start = Arc::clone(&start);
                let commit = assignment_of(&partition, Offset::Offset(offset));
                std::thread::spawn(move || -> Result<()> {
                    let commit = commit?;
                    _ = start.wait();
                    consumer.commit(&commit, mode)?;
                    Ok(())
                })
            });
            for committer in committers {
                committer.join().unwrap()?;
            }

            // A poll runs the callback of the asynchronous commit once the commit ends.
            let reported = 2 * usize::try_from(round + 1)?;
            let deadline = Instant::now() + TEST_TIMEOUT;
            while consumer.context().committed.lock().unwrap().len() < reported {
                ensure!(
                    Instant::now() < deadline,
                    "round {round}: a callback did not run"
                );
                _ = consumer.poll(RECV);
            }

            let last_reported = consumer.context().committed.lock().unwrap().last().cloned();
            let kept = consumer
                .committed_offsets(assignment_of(&partition, Offset::Invalid)?, TEST_TIMEOUT)?
                .find_partition(&partition.topic, partition.index)
                .map(|entry| (partition.clone(), entry.offset()));
            ensure!(
                last_reported == kept.map(|kept| vec![kept]),
                "round {round}: the group kept a commit that did not report last"
            );
        }
        Ok(())
    })
    .await??;
    Ok(())
}
