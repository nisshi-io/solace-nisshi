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

//! When and where the consumer runs the context's callbacks.

use tokio::sync::oneshot;

use super::*;

/// How long a test waits for a call that would deadlock without its fix.
const DEADLOCK: Duration = Duration::from_secs(5);

/// Adds an asynchronous commit of `partition` to `consumer`, which ends with `outcome` when
/// the returned sender sends.
fn pending_commit(
    consumer: &BaseConsumer<Recorder>,
    partition: i32,
) -> oneshot::Sender<KafkaResult<()>> {
    let (end, ended) = oneshot::channel();
    let outcome = consumer
        .inner
        .client
        .spawn(async move { ended.await.unwrap_or(Err(KafkaError::Canceled)) });
    consumer.inner.commits.push(
        outcome,
        TopicPartitionList::of_partitions(&partitions(&[partition])),
    );
    end
}

#[test]
fn callbacks_of_asynchronous_commits_run_in_order_before_a_synchronous_commit_returns() {
    let consumer = consumer();
    let me = thread::current().id();

    let first = pending_commit(&consumer, 0);
    let second = pending_commit(&consumer, 1);
    second.send(Ok(())).unwrap();
    thread::sleep(Duration::from_millis(50));

    // The second commit ended, but the first did not, so neither callback runs yet.
    consumer.serve_commits(Serve::Ended);
    assert!(lock(&consumer.context().0).is_empty());

    let releasing = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        first.send(Ok(())).unwrap();
    });

    // Without a group, the synchronous commit fails, and its callback runs last.
    let mut offsets = TopicPartitionList::new();
    offsets
        .add_partition_offset("orders", 2, Offset::Offset(5))
        .unwrap();
    assert!(consumer.commit(&offsets, CommitMode::Sync).is_err());
    releasing.join().unwrap();

    assert_eq!(
        vec![
            Callback::Commit(partitions(&[0]), true, me),
            Callback::Commit(partitions(&[1]), true, me),
            Callback::Commit(partitions(&[2]), false, me),
        ],
        *lock(&consumer.context().0)
    );
}

#[test]
fn callback_of_an_asynchronous_commit_runs_in_a_later_poll_of_the_caller() {
    let consumer = consumer();
    let me = thread::current().id();

    pending_commit(&consumer, 0)
        .send(Err(KafkaError::Canceled))
        .unwrap();
    thread::sleep(Duration::from_millis(50));
    assert!(lock(&consumer.context().0).is_empty());

    // The commit's task may end after a poll looks, so the test polls until the callback ran.
    let deadline = Instant::now() + DEADLOCK;
    while lock(&consumer.context().0).is_empty() && Instant::now() < deadline {
        _ = consumer.poll(Duration::ZERO);
    }
    assert_eq!(
        vec![Callback::Commit(partitions(&[0]), false, me)],
        *lock(&consumer.context().0)
    );
}

/// A context whose revoke callback unsubscribes and unassigns, as an application that stops
/// consuming when it loses its partitions may.
#[derive(Debug, Default)]
struct Leaver(Mutex<Vec<KafkaResult<()>>>);

impl ClientContext for Leaver {}

impl ConsumerContext for Leaver {
    fn pre_rebalance(&self, consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Revoke(_) = rebalance {
            consumer.unsubscribe();
            let unassigned = consumer.unassign();
            lock(&self.0).push(unassigned);
        }
    }
}

#[test]
fn revoke_callback_that_unsubscribes_inside_an_unsubscribe_does_not_wait_for_itself() {
    let consumer: BaseConsumer<Leaver> = ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:1")
        .create_with_context(Leaver::default())
        .unwrap();
    let consumer = Arc::new(consumer);

    let (done, finished) = mpsc::channel();
    let caller = Arc::clone(&consumer);
    drop(thread::spawn(move || {
        let view = BaseConsumer::view(Arc::clone(&caller.inner));
        let outcome = caller.run_with_callbacks_here(async move {
            view.run_listener_rebalance(
                &partitions(&[0]),
                ListenerRebalance::Revoked { lost: false },
            );
            Ok(())
        });
        _ = done.send(outcome.is_ok());
    }));

    assert_eq!(
        Ok(true),
        finished.recv_timeout(DEADLOCK),
        "the unsubscribe deadlocked"
    );
    assert_matches!(lock(&consumer.context().0).as_slice(), [Ok(())]);
}

/// A context whose commit callback unsubscribes the consumer, after it tells the test that
/// it runs.
#[derive(Debug, Default)]
struct CommitLeaver {
    consumer: std::sync::OnceLock<std::sync::Weak<BaseConsumer<CommitLeaver>>>,
    running: Mutex<Option<mpsc::Sender<()>>>,
}

impl ClientContext for CommitLeaver {}

impl ConsumerContext for CommitLeaver {
    fn commit_callback(&self, _result: KafkaResult<()>, _offsets: &TopicPartitionList) {
        if let Some(running) = lock(&self.running).take() {
            _ = running.send(());
            // Lets the other thread start to wait for this thread's commit callbacks.
            thread::sleep(Duration::from_millis(100));
        }
        if let Some(consumer) = self.consumer.get().and_then(std::sync::Weak::upgrade) {
            consumer.unsubscribe();
        }
    }
}

#[test]
fn commit_callback_that_unsubscribes_while_a_rebalance_callback_commits_does_not_deadlock() {
    let consumer: BaseConsumer<CommitLeaver> = ClientConfig::new()
        .set("bootstrap.servers", "127.0.0.1:1")
        .create_with_context(CommitLeaver::default())
        .unwrap();
    let consumer = Arc::new(consumer);
    consumer
        .context()
        .consumer
        .set(Arc::downgrade(&consumer))
        .unwrap();
    let (running, callback_runs) = mpsc::channel();
    *lock(&consumer.context().running) = Some(running);

    let (end, ended) = oneshot::channel();
    let outcome = consumer
        .inner
        .client
        .spawn(async move { ended.await.unwrap_or(Err(KafkaError::Canceled)) });
    consumer
        .inner
        .commits
        .push(outcome, TopicPartitionList::new());
    end.send(Ok(())).unwrap();
    thread::sleep(Duration::from_millis(50));

    // This thread holds the step, as a poll that runs a rebalance does, and its callback
    // commits synchronously while the other thread runs the commit callback.
    let (holding, held) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    let rebalancing = Arc::clone(&consumer);
    let rebalanced = done.clone();
    drop(thread::spawn(move || {
        let _stepping = rebalancing.inner.step.enter();
        _ = holding.send(());
        _ = callback_runs.recv();
        let mut offsets = TopicPartitionList::new();
        _ = offsets.add_partition_offset("orders", 0, Offset::Offset(1));
        _ = rebalancing.commit(&offsets, CommitMode::Sync);
        _ = rebalanced.send("rebalance");
    }));
    held.recv_timeout(DEADLOCK).unwrap();

    let serving = Arc::clone(&consumer);
    drop(thread::spawn(move || {
        serving.serve_commits(Serve::Ended);
        _ = done.send("commit callback");
    }));

    let mut ended = (0..2)
        .map(|_| {
            finished
                .recv_timeout(DEADLOCK)
                .expect("the threads deadlocked")
        })
        .collect::<Vec<_>>();
    ended.sort_unstable();
    assert_eq!(vec!["commit callback", "rebalance"], ended);
}
