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

//! The order of the commit callbacks, and the calls that a commit callback makes.

use std::{
    collections::HashMap,
    sync::{
        OnceLock, Weak,
        atomic::{AtomicUsize, Ordering},
    },
};

use super::*;

/// What the commit callback does when it reports a partition.
#[derive(Debug)]
enum Action {
    /// Commits the partition synchronously.
    CommitSync(i32),
    /// Commits no offsets, asynchronously.
    CommitAsync,
    Sleep(Duration),
    /// Unsubscribes, and sends how many partitions the consumer has then.
    Unsubscribe(mpsc::Sender<usize>),
    /// Unsubscribes, tells the test, and returns when the test sends.
    UnsubscribeAndHold(mpsc::Sender<()>, mpsc::Receiver<()>),
}

/// A context whose commit callback records the partition it reports (-1 for none), and how
/// deep the callbacks nest, and runs the action of the partition once.
#[derive(Debug, Default)]
struct Reentrant {
    consumer: OnceLock<Weak<BaseConsumer<Reentrant>>>,
    reported: Mutex<Vec<i32>>,
    actions: Mutex<HashMap<i32, Action>>,
    depth: AtomicUsize,
    deepest: AtomicUsize,
}

impl Reentrant {
    fn on(&self, partition: i32, action: Action) {
        _ = lock(&self.actions).insert(partition, action);
    }

    fn reported(&self) -> Vec<i32> {
        lock(&self.reported).clone()
    }
}

impl ClientContext for Reentrant {}

impl ConsumerContext for Reentrant {
    fn commit_callback(&self, _result: KafkaResult<()>, offsets: &TopicPartitionList) {
        let _nested = Nested::new(&self.depth, &self.deepest);

        let partition = offsets.entries().next().map_or(-1, |(p, _, _)| p.index);
        lock(&self.reported).push(partition);
        let action = lock(&self.actions).remove(&partition);
        let consumer = self.consumer.get().and_then(Weak::upgrade);
        match (action, consumer) {
            (Some(Action::CommitSync(partition)), Some(consumer)) => {
                _ = consumer.commit(&orders(partition, 1), CommitMode::Sync);
            }
            (Some(Action::CommitAsync), Some(consumer)) => {
                consumer
                    .commit(&TopicPartitionList::new(), CommitMode::Async)
                    .unwrap();
            }
            (Some(Action::Sleep(duration)), _) => thread::sleep(duration),
            (Some(Action::Unsubscribe(assigned)), Some(consumer)) => {
                consumer.unsubscribe();
                _ = assigned.send(consumer.assignment().unwrap().count());
            }
            (Some(Action::UnsubscribeAndHold(deferred, release)), Some(consumer)) => {
                consumer.unsubscribe();
                _ = deferred.send(());
                _ = release.recv();
            }
            _ => {}
        }
    }
}

/// One level of nesting of the commit callbacks, until it drops, also when the callback
/// panics.
struct Nested<'a>(&'a AtomicUsize);

impl<'a> Nested<'a> {
    fn new(depth: &'a AtomicUsize, deepest: &AtomicUsize) -> Self {
        let now = depth.fetch_add(1, Ordering::SeqCst) + 1;
        _ = deepest.fetch_max(now, Ordering::SeqCst);
        Self(depth)
    }
}

impl Drop for Nested<'_> {
    fn drop(&mut self) {
        _ = self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A consumer whose broker does not exist, and whose context can call it. With a group, it
/// sends an asynchronous commit of no offsets, which ends at once, and a commit of offsets,
/// which waits for a coordinator until the request times out, after the test. Without one, it refuses an asynchronous commit, and a synchronous commit fails
/// at once.
fn reentrant(group: bool) -> Arc<BaseConsumer<Reentrant>> {
    let mut config = ClientConfig::new();
    _ = config.set("bootstrap.servers", "127.0.0.1:1");
    if group {
        _ = config.set("group.id", "callbacks");
    }
    let consumer: BaseConsumer<Reentrant> =
        config.create_with_context(Reentrant::default()).unwrap();
    let consumer = Arc::new(consumer);
    consumer
        .context()
        .consumer
        .set(Arc::downgrade(&consumer))
        .unwrap();
    consumer
}

#[test]
fn commit_made_in_a_callback_reports_after_the_synchronous_commit_that_waits() {
    let consumer = reentrant(false);
    consumer.context().on(0, Action::CommitSync(2));
    ended_commit(&consumer, orders(0, 1), Ok(()));

    // Without a group, both synchronous commits fail, and still report.
    assert!(consumer.commit(&orders(1, 1), CommitMode::Sync).is_err());

    assert_eq!(vec![0, 1, 2], consumer.context().reported());
}

#[test]
fn asynchronous_commit_leaves_its_own_callback_to_a_later_call() {
    let consumer = reentrant(true);
    // The commit below, of no offsets, ends while this callback runs.
    consumer
        .context()
        .on(0, Action::Sleep(Duration::from_millis(500)));
    ended_commit(&consumer, orders(0, 1), Ok(()));

    consumer
        .commit(&TopicPartitionList::new(), CommitMode::Async)
        .unwrap();
    assert_eq!(vec![0], consumer.context().reported());

    let deadline = Instant::now() + DEADLOCK;
    while consumer.context().reported().len() < 2 && Instant::now() < deadline {
        _ = consumer.poll(Duration::ZERO);
    }
    assert_eq!(vec![0, -1], consumer.context().reported());
}

#[test]
fn callbacks_that_commit_asynchronously_do_not_nest() {
    let consumer = reentrant(true);
    for partition in 0..12 {
        consumer.context().on(partition, Action::CommitAsync);
        ended_commit(&consumer, orders(partition, 1), Ok(()));
    }

    consumer.serve_commits(Serve::Ended);

    assert_eq!(1, consumer.context().deepest.load(Ordering::SeqCst));
    // The commits that the callbacks made are left to a later call.
    assert_eq!((0..12).collect::<Vec<_>>(), consumer.context().reported());
}

#[test]
fn unsubscribe_in_the_callback_of_a_synchronous_commit_waits_for_the_callback_to_return() {
    let consumer = reentrant(false);
    consumer.assign(&orders(0, 0)).unwrap();
    let (assigned, assigned_in_callback) = mpsc::channel();
    consumer.context().on(1, Action::Unsubscribe(assigned));

    _ = consumer.commit(&orders(1, 1), CommitMode::Sync);

    assert_eq!(Ok(1), assigned_in_callback.try_recv());
    assert_eq!(0, consumer.assignment().unwrap().count());
}

#[test]
fn leaves_that_callbacks_of_two_threads_ask_for_both_run() {
    let consumer = reentrant(false);
    let (deferred, deferred_by_b) = mpsc::channel();
    let (release_b, released) = mpsc::channel();
    consumer
        .context()
        .on(0, Action::UnsubscribeAndHold(deferred, released));
    ended_commit(&consumer, orders(0, 1), Ok(()));

    // Thread A holds the step, as a poll that runs a rebalance does, and its callback
    // unsubscribes.
    let (deferred_a, deferred_by_a) = mpsc::channel();
    let (go_on, going_on) = mpsc::channel::<()>();
    let a = Arc::clone(&consumer);
    let thread_a = thread::spawn(move || {
        let _stepping = a.inner.step.enter();
        a.unsubscribe();
        _ = deferred_a.send(());
        _ = going_on.recv();
        a.take_deferred_leave()
    });
    deferred_by_a.recv_timeout(DEADLOCK).unwrap();

    // Thread B's commit callback unsubscribes while thread A's leave waits.
    let b = Arc::clone(&consumer);
    let thread_b = thread::spawn(move || b.serve_commits(Serve::Ended));
    deferred_by_b.recv_timeout(DEADLOCK).unwrap();

    drop(go_on);
    assert!(
        thread_a.join().unwrap(),
        "thread B's leave replaced thread A's"
    );
    drop(release_b);
    thread_b.join().unwrap();
}

#[test]
fn asynchronous_commit_waits_while_the_queue_is_full() {
    let consumer = reentrant(true);
    let ends = (0..MOST_PENDING_COMMITS)
        .map(|partition| pending_commit(&consumer, i32::try_from(partition).unwrap()))
        .collect::<Vec<_>>();

    let (done, finished) = mpsc::channel();
    let committing = Arc::clone(&consumer);
    drop(thread::spawn(move || {
        _ = done.send(
            committing
                .commit(&TopicPartitionList::new(), CommitMode::Async)
                .is_ok(),
        );
    }));
    assert!(
        finished.recv_timeout(Duration::from_millis(200)).is_err(),
        "the commit did not wait for the commits before it"
    );

    for end in ends {
        end.send(Ok(())).unwrap();
    }
    assert_eq!(Ok(true), finished.recv_timeout(DEADLOCK));
    assert_eq!(MOST_PENDING_COMMITS, consumer.context().reported().len());
}

#[test]
fn commit_that_names_a_partition_twice_is_refused_without_a_callback() {
    let consumer = reentrant(false);
    let mut offsets = orders(0, 4);
    offsets
        .add_partition("orders", 0)
        .set_offset(Offset::Offset(2))
        .unwrap();

    assert_matches!(
        consumer.commit(&offsets, CommitMode::Sync),
        Err(KafkaError::ConsumerCommit(
            RDKafkaErrorCode::InvalidArgument
        ))
    );
    assert!(consumer.context().reported().is_empty());
}

#[test]
fn poll_leaves_the_callback_of_a_synchronous_commit_to_its_caller() {
    let consumer = reentrant(false);
    let outcome = consumer.inner.client.spawn(async { Ok(()) });
    let deadline = Instant::now() + DEADLOCK;
    while !outcome.is_finished() {
        assert!(Instant::now() < deadline, "the commit's task did not end");
        thread::sleep(Duration::from_millis(1));
    }
    let number = consumer.inner.commits.push(outcome, orders(0, 1), true);
    ended_commit(&consumer, orders(1, 1), Ok(()));

    // The synchronous commit ended, but its call has not run its callback yet, so a poll
    // runs neither its callback nor the one behind it.
    _ = consumer.poll(Duration::ZERO);
    assert!(consumer.context().reported().is_empty());

    consumer.serve_commits(Serve::Through(number));
    assert_eq!(vec![0], consumer.context().reported());
    assert_matches!(
        consumer.inner.commits.take_synchronous_outcome(number),
        Some(Ok(()))
    );
}
