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

//! A consumer that the application polls, as rust-rdkafka's `BaseConsumer`.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    fmt,
    future::Future,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use nisshi_client::consumer::{
    ConsumerRecord, OffsetAndMetadata, Partition, PollStep, Rebalance as ClientRebalance,
    RebalanceEvent, Wait,
};
use tracing::{debug, error, warn};

use super::{
    CommitMode, Consumer, ConsumerContext, DefaultConsumerContext, Rebalance, RebalanceProtocol,
    commits::{Commits, Serve},
    gate::{Entry, Gate},
    listener::ContextListener,
    settings::ConsumerSettings,
};
use crate::{
    client::{Client, blocking, on_current_thread_runtime},
    config::{ClientConfig, FromClientConfig, FromClientConfigAndContext, is_secret},
    error::{self, KafkaError, KafkaResult, RDKafkaErrorCode},
    message::BorrowedMessage,
    topic_partition_list::{Offset, TopicPartitionList},
    util::Timeout,
};

/// The longest that one wait of a poll lasts before the poll steps again.
const LONGEST_WAIT: Duration = Duration::from_secs(1);

/// How long a poll waits before it steps again, when another call steps the consumer.
const BUSY_RETRY: Duration = Duration::from_millis(10);

/// How long a close waits for the consumer to commit and leave its group, as Kafka's
/// `DEFAULT_CLOSE_TIMEOUT_MS`.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long an unsubscribe waits while another call polls the consumer.
const UNSUBSCRIBE_TIMEOUT: Duration = Duration::from_secs(30);

/// How many commits may wait for their callbacks before an asynchronous commit waits for the
/// commits before it, so that a callback that blocks can't let the queue grow without bound.
const MOST_PENDING_COMMITS: usize = 1024;

/// The reason that a consumer without a group refuses a call of the group, as Kafka's
/// `InvalidGroupIdException` gives it.
const NO_GROUP_ID: &str = "To use the group management or offset commit APIs, you must \
                           provide a valid group.id in the consumer configuration.";

/// A consumer that the application polls with [`BaseConsumer::poll`].
///
/// Each poll returns at most one message. A rebalance runs inside a poll, on the polling
/// thread, with the context's callbacks, and a poll with a finite timeout that ran one returns
/// `None`, as rust-rdkafka's does. The consumer sends heartbeats from a thread of its own, so
/// the application only needs to poll within `max.poll.interval.ms`.
///
/// Dropping the consumer closes it, as Kafka's `close` does: it commits when auto-commit is
/// on, runs the context's callbacks for the partitions that it gives up, leaves the group, and
/// runs the `commit_callback` of each asynchronous commit. On a current-thread Tokio runtime
/// the drop returns at once, and the close runs on a thread of its own.
pub struct BaseConsumer<C = DefaultConsumerContext>
where
    C: ConsumerContext,
{
    inner: Arc<Inner<C>>,
    /// Whether dropping this value closes the consumer. A callback receives a value that does
    /// not own the consumer.
    owner: bool,
}

/// The state of a consumer that every [`BaseConsumer`] of it shares.
pub(super) struct Inner<C: ConsumerContext> {
    consumer: Arc<nisshi_client::Consumer>,
    client: Client<C>,
    settings: ConsumerSettings,
    /// Held while a call runs one step of a poll, or an unsubscribe, so that only one call at
    /// a time handles a rebalance.
    step: Gate,
    /// The records of a step beyond the first, which the next steps return first. The
    /// consumer sets `max.poll.records` to 1, so a step returns one record, and this stays
    /// empty unless `nisshi_client` returns more.
    buffered: Mutex<VecDeque<ConsumerRecord>>,
    /// The revocations of the listener whose `post_rebalance` has not run yet.
    revoked: Mutex<Vec<TopicPartitionList>>,
    assignment_lost: AtomicBool,
    /// Where the listener sends its rebalances while a call of the application waits for an
    /// unsubscribe or a close, so that the callbacks run on that call's thread.
    caller: Mutex<Option<mpsc::SyncSender<CallerEvent>>>,
    /// Held while a call waits for an unsubscribe or a close, so that one call at a time owns
    /// [`Inner::caller`].
    caller_gate: Gate,
    /// The commits whose `commit_callback` has not run yet.
    commits: Commits,
    /// Held from handing a commit to `nisshi_client` until the commit takes its place in
    /// [`Inner::commits`], so that the callbacks report the commits in the order that the
    /// client sends them. No callback runs while a thread holds it.
    submission: Mutex<()>,
    /// The threads whose callbacks asked to leave while the thread held [`Inner::step`] or ran
    /// commit callbacks, so that each leave runs on its thread once that call ends.
    leave_deferred: Mutex<HashSet<thread::ThreadId>>,
}

/// A rebalance that the listener hears of.
#[derive(Clone, Copy, Debug)]
pub(super) enum ListenerRebalance {
    /// The consumer gives up the partitions; `lost` when it left its generation first.
    Revoked { lost: bool },
    /// The consumer received the partitions.
    Assigned,
}

/// A rebalance of the listener, or the end of the call that ran it, for the thread of the call.
pub(super) enum CallerEvent {
    Revoked {
        partitions: BTreeSet<Partition>,
        lost: bool,
        done: mpsc::SyncSender<()>,
    },
    Assigned {
        partitions: BTreeSet<Partition>,
        done: mpsc::SyncSender<()>,
    },
    /// The call ended, or its task panicked.
    Finished(KafkaResult<Result<(), nisshi_client::Error>>),
}

/// Locks `mutex`, also after a panic of a holder: the data that these locks guard stays valid
/// whatever a panic interrupts.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The outcome of one step of a poll.
enum Step<'a> {
    Message(BorrowedMessage<'a>),
    /// The step ran a rebalance with the context's callbacks.
    Rebalanced,
    /// Nothing yet: wait for a change of the consumer, or for `None`, retry soon, because
    /// another call steps it.
    Wait(Option<Wait>),
}

impl FromClientConfig for BaseConsumer {
    fn from_config(config: &ClientConfig) -> KafkaResult<Self> {
        Self::from_config_and_context(config, DefaultConsumerContext)
    }
}

impl<C: ConsumerContext> FromClientConfigAndContext<C> for BaseConsumer<C> {
    fn from_config_and_context(config: &ClientConfig, context: C) -> KafkaResult<Self> {
        let (java, settings) = ConsumerSettings::translate(config.config_map())?;
        let client = Client::new(Arc::new(context))?;

        // The configuration may hold a password, so the consumer keeps only its settings.
        let consumer = {
            let _entered = client.runtime().enter();
            nisshi_client::Consumer::new(java).map_err(creation_error)?
        };

        Ok(Self {
            inner: Arc::new(Inner {
                consumer: Arc::new(consumer),
                client,
                settings,
                step: Gate::default(),
                buffered: Mutex::new(VecDeque::new()),
                revoked: Mutex::new(Vec::new()),
                assignment_lost: AtomicBool::new(false),
                caller: Mutex::new(None),
                caller_gate: Gate::default(),
                commits: Commits::default(),
                submission: Mutex::default(),
                leave_deferred: Mutex::new(HashSet::new()),
            }),
            owner: true,
        })
    }
}

/// Returns the error of a consumer that `nisshi_client` refused to create.
fn creation_error(error: nisshi_client::Error) -> KafkaError {
    use crate::types::RDKafkaConfRes::RD_KAFKA_CONF_INVALID;
    use nisshi_client::{Error, consumer::ConfigError};

    match error {
        Error::Config(ConfigError::InvalidValue { key, value, reason }) => {
            let value = if is_secret(&key) {
                "[hidden]".to_owned()
            } else {
                value
            };
            KafkaError::ClientConfig(RD_KAFKA_CONF_INVALID, reason, key, value)
        }
        Error::Config(ConfigError::Missing(key)) => KafkaError::ClientConfig(
            RD_KAFKA_CONF_INVALID,
            "is required and has no default".to_owned(),
            key.to_owned(),
            String::new(),
        ),
        error => KafkaError::ClientCreation(error.to_string()),
    }
}

impl<C: ConsumerContext> BaseConsumer<C> {
    /// Returns a value that reaches the consumer of `inner` without owning it, for a callback.
    pub(super) fn view(inner: Arc<Inner<C>>) -> Self {
        Self {
            inner,
            owner: false,
        }
    }

    pub(super) fn downgrade(&self) -> std::sync::Weak<Inner<C>> {
        Arc::downgrade(&self.inner)
    }

    /// Returns the next message, waiting at most `timeout` for one. With a finite timeout, it
    /// returns `None` when the timeout passes or after it runs a rebalance. With
    /// [`Timeout::Never`], a rebalance does not end the call, so on an idle topic it waits
    /// until a message arrives, as rust-rdkafka 0.38's does. The call also runs the
    /// `commit_callback` of each asynchronous commit that ended.
    ///
    /// The call blocks the thread. Inside a task of a multi-thread Tokio runtime, it blocks
    /// with [`tokio::task::block_in_place`], so that the runtime's other tasks run on.
    pub fn poll<T: Into<Timeout>>(&self, timeout: T) -> Option<KafkaResult<BorrowedMessage<'_>>> {
        let timeout = timeout.into();
        let deadline = timeout.deadline(Instant::now());

        loop {
            self.serve_commits(Serve::Ended);
            let wait = match self.step() {
                Ok(Step::Message(message)) => return Some(Ok(message)),
                Ok(Step::Rebalanced) if timeout != Timeout::Never => return None,
                Ok(Step::Rebalanced) => continue,
                Ok(Step::Wait(wait)) => wait,
                Err(error) => return Some(Err(error)),
            };

            let longest = deadline.map_or(LONGEST_WAIT, |deadline| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(LONGEST_WAIT)
            });
            if longest.is_zero() {
                return None;
            }

            blocking(|| match wait {
                Some(wait) => self.inner.consumer.wait_blocking(&wait, longest),
                None => thread::sleep(longest.min(BUSY_RETRY)),
            });
        }
    }

    /// Returns an iterator that polls the consumer without a timeout.
    pub fn iter(&self) -> Iter<'_, C> {
        Iter(self)
    }

    /// Returns the next message, and waits in a task for one. A rebalance runs inside the
    /// call, with the context's callbacks, and so does the `commit_callback` of each
    /// asynchronous commit that ended.
    ///
    /// The call is cancel safe: each step and each rebalance runs without an await inside it.
    pub(super) async fn next_message(&self) -> KafkaResult<BorrowedMessage<'_>> {
        loop {
            self.serve_commits(Serve::Ended);
            match self.step()? {
                Step::Message(message) => return Ok(message),
                Step::Rebalanced => {}
                Step::Wait(Some(wait)) => self
                    .inner
                    .consumer
                    .wait(&wait, LONGEST_WAIT)
                    .await
                    .map_err(|error| KafkaError::consumption(&error))?,
                Step::Wait(None) => tokio::time::sleep(BUSY_RETRY).await,
            }
        }
    }

    /// Runs one step of a poll: returns a message, or runs a rebalance, or finds nothing.
    fn step(&self) -> KafkaResult<Step<'_>> {
        // A callback of a rebalance of this thread that polls finds the gate held here: its
        // step would run the same rebalance again, so it waits as for another thread.
        let stepping = match self.inner.step.try_enter() {
            Some(entry @ Entry::Took(_)) => entry,
            Some(Entry::Again) | None => return Ok(Step::Wait(None)),
        };

        if let Some(record) = lock(&self.inner.buffered).pop_front() {
            return Ok(Step::Message(BorrowedMessage::new(record)));
        }

        match self.inner.consumer.try_poll() {
            Ok(PollStep::Records(records)) => {
                let mut records = records.into_iter();
                let first = records.next();
                lock(&self.inner.buffered).extend(records);
                Ok(first.map_or(Step::Wait(None), |record| {
                    Step::Message(BorrowedMessage::new(record))
                }))
            }
            Ok(PollStep::Rebalance(step)) => {
                let forget = ForgetLeaveOnPanic(&self.inner);
                self.rebalance(&step);
                drop(forget);
                // The leave runs before another call can step, so that no rebalance runs
                // between the callback that asked for it and the leave.
                if self.take_deferred_leave()
                    && let Err(error) = self.leave_holding_step()
                {
                    self.context().error(error, "unsubscribe failed");
                }
                drop(stepping);
                Ok(Step::Rebalanced)
            }
            Ok(PollStep::WouldBlock(wait)) => Ok(Step::Wait(Some(wait))),
            Err(nisshi_client::Error::ConcurrentPoll) => Ok(Step::Wait(None)),
            Err(error) => Err(KafkaError::consumption(&error)),
            // `PollStep` is non-exhaustive, so a later `nisshi_client` may add a step that this
            // facade does not know. The poll waits briefly and steps again.
            Ok(step) => {
                warn!(?step, "a poll step that the facade does not know");
                Ok(Step::Wait(None))
            }
        }
    }

    /// Runs `event` with the context's callbacks: `pre_rebalance`, then the change of the
    /// partitions, then `post_rebalance`, as librdkafka's default rebalance does.
    fn rebalance(&self, step: &ClientRebalance) {
        let event = step.event();
        let (partitions, lost) = match event {
            RebalanceEvent::Assigned(partitions) => (partitions, false),
            RebalanceEvent::Revoked(partitions) => (partitions, false),
            RebalanceEvent::Lost(partitions) => (partitions, true),
            _ => {
                _ = self.complete_rebalance(step);
                return;
            }
        };

        let list = TopicPartitionList::of_partitions(partitions);
        // Kafka assigns the partitions before it calls `onPartitionsAssigned`, so the
        // consumer has its new assignment, which is not lost, already in `pre_rebalance`.
        self.inner.assignment_lost.store(lost, Ordering::Release);
        let rebalance = if matches!(event, RebalanceEvent::Assigned(_)) {
            Rebalance::Assign(&list)
        } else {
            Rebalance::Revoke(&list)
        };

        let context = self.context();
        context.pre_rebalance(self, &rebalance);
        if self.complete_rebalance(step) {
            context.post_rebalance(self, &rebalance);
        }
    }

    /// Tells the consumer that the callbacks of its rebalance `step` ran, so that it gives up
    /// the revoked partitions. Returns `false` when another call completed the step, or when
    /// an unsubscribe or a close runs, which then runs the rebalance itself, with the
    /// listener.
    fn complete_rebalance(&self, step: &ClientRebalance) -> bool {
        match self.inner.consumer.complete_rebalance(step) {
            Ok(completed) => completed,
            Err(error) => {
                debug!(%error, "the rebalance is completed by another call");
                false
            }
        }
    }

    /// Runs the callbacks of a rebalance of the listener on the thread of the call that waits
    /// for the unsubscribe or the close, or here, when no call waits. Returns once the
    /// callbacks ran.
    pub(super) fn run_listener_rebalance(
        &self,
        partitions: &BTreeSet<Partition>,
        rebalance: ListenerRebalance,
    ) {
        let caller = lock(&self.inner.caller).clone();
        if let Some(caller) = caller {
            let (done, ran) = mpsc::sync_channel(1);
            let event = match rebalance {
                ListenerRebalance::Revoked { lost } => CallerEvent::Revoked {
                    partitions: partitions.clone(),
                    lost,
                    done,
                },
                ListenerRebalance::Assigned => CallerEvent::Assigned {
                    partitions: partitions.clone(),
                    done,
                },
            };
            if blocking(|| caller.send(event)).is_ok() {
                _ = blocking(|| ran.recv());
                return;
            }
        }

        match rebalance {
            ListenerRebalance::Revoked { lost } => self.listener_revoked(partitions, lost),
            ListenerRebalance::Assigned => self.listener_assigned(partitions),
        }
    }

    /// Runs `pre_rebalance` for a revocation of `partitions` inside a call of the consumer
    /// that runs the listener, and keeps the revocation for its `post_rebalance`, which runs
    /// once the call has given up the partitions.
    fn listener_revoked(&self, partitions: &BTreeSet<Partition>, lost: bool) {
        self.inner.assignment_lost.store(lost, Ordering::Release);
        let list = TopicPartitionList::of_partitions(partitions);
        self.context()
            .pre_rebalance(self, &Rebalance::Revoke(&list));
        self.inner
            .revoked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(list);
    }

    /// Runs both callbacks for an assignment of `partitions` inside a call of the consumer
    /// that runs the listener, which assigned them already.
    fn listener_assigned(&self, partitions: &BTreeSet<Partition>) {
        self.finish_revocations();
        self.inner.assignment_lost.store(false, Ordering::Release);
        let list = TopicPartitionList::of_partitions(partitions);
        let rebalance = Rebalance::Assign(&list);
        let context = self.context();
        context.pre_rebalance(self, &rebalance);
        context.post_rebalance(self, &rebalance);
    }

    /// Runs `post_rebalance` for each revocation of the listener.
    fn finish_revocations(&self) {
        let revoked = std::mem::take(
            &mut *self
                .inner
                .revoked
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        let context = self.context();
        for list in revoked {
            context.post_rebalance(self, &Rebalance::Revoke(&list));
        }
    }

    /// Runs `future` on the clients' runtime, and blocks the thread until it ends.
    fn block_on<T>(&self, future: impl Future<Output = T> + Send + 'static) -> KafkaResult<T>
    where
        T: Send + 'static,
    {
        self.inner.client.block_on(future)
    }

    /// Runs `call`, an unsubscribe or a close, on the clients' runtime, and blocks the thread
    /// until it ends. The context's callbacks of the rebalance that the call runs run on this
    /// thread, as Kafka's listener runs on the thread that calls `unsubscribe` or `close`.
    fn run_with_callbacks_here(
        &self,
        call: impl Future<Output = Result<(), nisshi_client::Error>> + Send + 'static,
    ) -> KafkaResult<Result<(), nisshi_client::Error>> {
        // A callback that this call runs on this thread, and that unsubscribes, finds the gate
        // held here. The consumer leaves already, so that call returns at once, where waiting
        // for this call would wait for itself.
        let _caller = match self.inner.caller_gate.enter() {
            entry @ Entry::Took(_) => entry,
            Entry::Again => return Ok(Ok(())),
        };
        let (sender, receiver) = mpsc::sync_channel(1);
        *lock(&self.inner.caller) = Some(sender.clone());
        // Clears the caller also when a callback panics, so that the listener does not send
        // to a receiver that is gone.
        let _reset = CallerReset(&self.inner);

        let task = self.inner.client.spawn(call);
        drop(self.inner.client.spawn(async move {
            let outcome = task.await.map_err(|error| {
                error!(%error, "the task of an unsubscribe or a close failed");
                KafkaError::Canceled
            });
            _ = blocking(|| sender.send(CallerEvent::Finished(outcome)));
        }));

        let outcome = loop {
            match blocking(|| receiver.recv()) {
                Ok(CallerEvent::Revoked {
                    partitions,
                    lost,
                    done,
                }) => {
                    self.listener_revoked(&partitions, lost);
                    _ = done.send(());
                }
                Ok(CallerEvent::Assigned { partitions, done }) => {
                    self.listener_assigned(&partitions);
                    _ = done.send(());
                }
                Ok(CallerEvent::Finished(outcome)) => break outcome,
                Err(_) => break Err(KafkaError::Canceled),
            }
        };

        drop(_reset);
        self.finish_revocations();
        outcome
    }

    /// Runs the `commit_callback` of the asynchronous commits, in their order, as `serve`
    /// says, and then the leave that one of them asked for.
    fn serve_commits(&self, serve: Serve) {
        self.run_commit_callbacks(serve);
        self.leave_if_deferred();
    }

    /// Runs the `commit_callback` of the asynchronous commits, in their order, as `serve`
    /// says.
    fn run_commit_callbacks(&self, serve: Serve) {
        let context = self.context();
        let forget = ForgetLeaveOnPanic(&self.inner);
        self.inner
            .commits
            .serve(&self.inner.client, serve, |outcome, offsets| {
                context.commit_callback(outcome, offsets);
            });
        drop(forget);
    }

    /// Runs the leave that a callback of this thread asked for, once the call that ran the
    /// callback ended.
    fn leave_if_deferred(&self) {
        if self.take_deferred_leave()
            && let Err(error) = self.leave()
        {
            self.context().error(error, "unsubscribe failed");
        }
    }

    /// Returns whether a callback of this thread asked for a leave, and forgets the request.
    fn take_deferred_leave(&self) -> bool {
        lock(&self.inner.leave_deferred).remove(&thread::current().id())
    }

    /// Gives up the subscription or the assignment, and leaves the group, with the context's
    /// callbacks on this thread.
    ///
    /// It holds [`Inner::step`] throughout, so that it waits for a poll that runs a rebalance
    /// on another thread: the event of that rebalance stays first until the poll completes
    /// it, and the leave would otherwise run its callbacks a second time.
    ///
    /// Inside a callback of a leave or a close of this thread, it returns at once, because
    /// the consumer leaves already. Inside a callback of a rebalance that a poll of this
    /// thread runs, the rebalance's event is still first, and inside a commit callback,
    /// another thread may hold [`Inner::step`] and wait for this thread's commit callbacks:
    /// in both, it returns at once, and the leave runs when that poll or commit ends.
    /// The locks are taken in the order [`Inner::step`], [`Inner::caller_gate`], then the
    /// commit callbacks' gate.
    fn leave(&self) -> KafkaResult<()> {
        if self.inner.caller_gate.held_here() {
            return Ok(());
        }
        if self.inner.step.held_here() || self.inner.commits.serving_here() {
            _ = lock(&self.inner.leave_deferred).insert(thread::current().id());
            return Ok(());
        }
        let _stepping = self.inner.step.enter();
        self.leave_holding_step()
    }

    /// Leaves, as [`BaseConsumer::leave`] does, while this thread holds [`Inner::step`].
    fn leave_holding_step(&self) -> KafkaResult<()> {
        let consumer = Arc::clone(&self.inner.consumer);
        let outcome = self.run_with_callbacks_here(async move {
            let deadline = tokio::time::Instant::now() + UNSUBSCRIBE_TIMEOUT;
            loop {
                match consumer.unsubscribe().await {
                    Err(nisshi_client::Error::ConcurrentPoll)
                        if tokio::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(BUSY_RETRY).await;
                    }
                    outcome => break outcome,
                }
            }
        });

        match outcome {
            Ok(Ok(())) => {
                // The consumer owns no partitions now, so none of them is lost. A leave that
                // failed may still own them, lost or not.
                self.inner.assignment_lost.store(false, Ordering::Release);
                Ok(())
            }
            Ok(Err(error)) => Err(KafkaError::Subscription(error.to_string())),
            Err(error) => Err(error),
        }
    }

    /// Closes the consumer, as Kafka's `close` does, with the context's callbacks on this
    /// thread, and then runs the `commit_callback` of each asynchronous commit.
    ///
    /// The callbacks of the commits that the close's `pre_rebalance` makes run too, before
    /// this returns. Kafka 3.9.1 waits only for the commits made before the close
    /// ([`ConsumerCoordinator::close`]), but librdkafka waits for every commit before it ends
    /// a close, and rust-rdkafka's drop serves their callbacks.
    ///
    /// [`ConsumerCoordinator::close`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L976-L990
    fn close(&self) {
        let consumer = Arc::clone(&self.inner.consumer);
        let outcome = self
            .run_with_callbacks_here(async move { consumer.close(CLOSE_TIMEOUT).await })
            .and_then(|outcome| outcome.map_err(|error| KafkaError::consumption(&error)));
        // A commit that a callback makes during the close also reports before the close
        // returns: the consumer closed, so each such commit ends at once.
        let deadline = Instant::now() + CLOSE_TIMEOUT;
        loop {
            self.run_commit_callbacks(Serve::Through(self.inner.commits.last_number()));
            if self.inner.commits.is_empty() {
                break;
            }
            if Instant::now() >= deadline {
                warn!("the close ends with commits whose callbacks did not run");
                break;
            }
        }
        // The consumer left its group, so a leave that a callback asked for has nothing to do.
        lock(&self.inner.leave_deferred).clear();
        match outcome {
            Ok(()) => debug!("the consumer closed"),
            Err(error) => self.context().error(error, "close failed"),
        }
    }

    /// Commits `offsets`, or the positions for `None`, and calls the context's
    /// `commit_callback` with `committed`.
    fn commit_offsets(
        &self,
        offsets: Option<BTreeMap<Partition, OffsetAndMetadata>>,
        committed: TopicPartitionList,
        mode: CommitMode,
    ) -> KafkaResult<()> {
        match mode {
            CommitMode::Sync => {
                // The client queues the commit here, before any callback runs, so a commit that
                // a callback makes meanwhile is sent after it, as its callback runs after it. A
                // commit that the client refuses still reports, in its place.
                let submission = lock(&self.inner.submission);
                let commit = self.inner.consumer.queue_commit_sync(offsets, None);
                let consumer = Arc::clone(&self.inner.consumer);
                let outcome = self.inner.client.spawn(async move {
                    match commit {
                        Ok(commit) => consumer.sync_commit_outcome(commit).await,
                        Err(error) => Err(error),
                    }
                    .map_err(|error| KafkaError::commit(&error))
                });
                // The commit takes its place behind the commits before it, whose callbacks
                // run before its own, as in Kafka's `commitSync`. A commit that a callback
                // makes meanwhile goes behind it.
                let number = self.inner.commits.push(outcome, committed, true);
                drop(submission);
                self.serve_commits(Serve::Through(number));
                self.inner
                    .commits
                    .take_synchronous_outcome(number)
                    .unwrap_or(Err(KafkaError::Canceled))
            }
            CommitMode::Async => {
                // The callbacks of the commits that ended run first, and this commit's runs at
                // a later call, as in Kafka's `commitAsync`.
                self.serve_commits(Serve::Ended);
                if self.inner.commits.len() >= MOST_PENDING_COMMITS
                    && !self.inner.commits.serving_here()
                {
                    self.serve_commits(Serve::Through(self.inner.commits.last_number()));
                }
                let _submission = lock(&self.inner.submission);
                let commit = self
                    .inner
                    .consumer
                    .commit_async(offsets)
                    .map_err(|error| KafkaError::commit(&error))?;
                let outcome = self
                    .inner
                    .client
                    .spawn(async move { commit.await.map_err(|error| KafkaError::commit(&error)) });
                _ = self.inner.commits.push(outcome, committed, false);
                Ok(())
            }
        }
    }

    /// Moves the position of `partition` to `offset`. `initial` accepts [`Offset::Stored`] and
    /// [`Offset::Invalid`], which keep the position that the consumer looks up.
    fn seek_to(&self, partition: &Partition, offset: Offset, initial: bool) -> KafkaResult<()> {
        self.seek_or_refuse(partition, offset, initial)
            .map_err(|(_, message)| KafkaError::Seek(message))
    }

    /// Moves the position of `partition` to `offset`, or returns the code and the message of
    /// the refusal.
    fn seek_or_refuse(
        &self,
        partition: &Partition,
        offset: Offset,
        initial: bool,
    ) -> Result<(), (RDKafkaErrorCode, String)> {
        let consumer = &self.inner.consumer;
        let outcome = match offset {
            Offset::Offset(offset) => consumer.seek(partition, offset),
            Offset::Beginning => consumer.seek_to_beginning([partition.clone()]),
            Offset::End => consumer.seek_to_end([partition.clone()]),
            Offset::Stored | Offset::Invalid if initial => Ok(()),
            Offset::Stored | Offset::Invalid | Offset::OffsetTail(_) => {
                return Err((
                    RDKafkaErrorCode::InvalidArgument,
                    format!("Kafka's Java consumer can't seek {partition} to {offset:?}"),
                ));
            }
        };
        outcome.map_err(|error| (error::code(&error), error.to_string()))
    }

    /// Assigns `partitions`, and seeks each partition of `offsets` to its offset.
    fn assign_and_seek(
        &self,
        partitions: BTreeSet<Partition>,
        offsets: &TopicPartitionList,
    ) -> KafkaResult<()> {
        if let Some((partition, offset, _)) = offsets
            .entries()
            .find(|(_, offset, _)| matches!(offset, Offset::OffsetTail(_)))
        {
            return Err(KafkaError::Subscription(format!(
                "Kafka's Java consumer can't start {partition} at {offset:?}"
            )));
        }

        // An empty assignment unsubscribes, and runs the rebalance callbacks of a subscription
        // that it ends before it returns, as for an empty subscription.
        if partitions.is_empty() {
            return self.leave();
        }

        // A later call of the callback wins over a leave that it asked for earlier.
        _ = self.take_deferred_leave();
        self.inner
            .consumer
            .assign(partitions)
            .map_err(|error| KafkaError::Subscription(error.to_string()))?;
        self.inner.assignment_lost.store(false, Ordering::Release);

        for (partition, offset, _) in offsets.entries() {
            self.seek_to(&partition, offset, true)?;
        }
        Ok(())
    }

    fn assigned(&self) -> KafkaResult<BTreeSet<Partition>> {
        self.inner
            .consumer
            .assignment()
            .map_err(|error| KafkaError::metadata(&error))
    }
}

impl<C: ConsumerContext> Consumer<C> for BaseConsumer<C> {
    fn client(&self) -> &Client<C> {
        &self.inner.client
    }

    fn subscribe(&self, topics: &[&str]) -> KafkaResult<()> {
        // An empty subscription unsubscribes, and runs the rebalance callbacks before it
        // returns, as librdkafka's does, where `nisshi_client`'s synchronous `subscribe`
        // would leave them to the next poll. Kafka checks the group first
        // ([`ClassicKafkaConsumer::subscribeInternal`]), so a consumer without one keeps its
        // assignment.
        //
        // [`ClassicKafkaConsumer::subscribeInternal`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L454-L462
        if topics.is_empty() {
            if self.inner.settings.group_id.is_none() {
                return Err(KafkaError::Subscription(NO_GROUP_ID.to_owned()));
            }
            return self.leave();
        }

        if let Some(pattern) = topics.iter().find(|topic| topic.starts_with('^')) {
            return Err(KafkaError::Subscription(format!(
                "{pattern} is a pattern, and the consumer subscribes only to topics by name"
            )));
        }

        _ = self.take_deferred_leave();
        self.inner
            .consumer
            .subscribe(
                topics.iter().copied(),
                ContextListener::new(self.downgrade()),
            )
            .map_err(|error| KafkaError::Subscription(error.to_string()))
    }

    fn unsubscribe(&self) {
        if let Err(error) = self.leave() {
            self.context().error(error, "unsubscribe failed");
        }
    }

    fn assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        let partitions = assignment
            .entries()
            .map(|(partition, _, _)| partition)
            .collect();
        self.assign_and_seek(partitions, assignment)
    }

    fn unassign(&self) -> KafkaResult<()> {
        self.assign_and_seek(BTreeSet::new(), &TopicPartitionList::new())
    }

    fn incremental_assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        let mut partitions = self.assigned()?;
        partitions.extend(assignment.entries().map(|(partition, _, _)| partition));
        self.assign_and_seek(partitions, assignment)
    }

    fn incremental_unassign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        let mut partitions = self.assigned()?;
        for (partition, _, _) in assignment.entries() {
            _ = partitions.remove(&partition);
        }
        self.assign_and_seek(partitions, &TopicPartitionList::new())
    }

    fn seek<T: Into<Timeout>>(
        &self,
        topic: &str,
        partition: i32,
        offset: Offset,
        _timeout: T,
    ) -> KafkaResult<()> {
        self.seek_to(&Partition::new(topic, partition), offset, false)
    }

    fn seek_partitions<T: Into<Timeout>>(
        &self,
        mut topic_partition_list: TopicPartitionList,
        _timeout: T,
    ) -> KafkaResult<TopicPartitionList> {
        let entries = topic_partition_list
            .entries()
            .map(|(partition, offset, _)| (partition, offset))
            .collect::<Vec<_>>();

        for (index, (partition, offset)) in entries.into_iter().enumerate() {
            let error = self
                .seek_or_refuse(&partition, offset, false)
                .err()
                .map(|(code, _)| code);
            topic_partition_list.set_error_at(index, error);
        }
        Ok(topic_partition_list)
    }

    fn commit(
        &self,
        topic_partition_list: &TopicPartitionList,
        mode: CommitMode,
    ) -> KafkaResult<()> {
        let offsets = topic_partition_list
            .entries()
            .map(|(partition, offset, metadata)| match offset {
                Offset::Offset(offset) => Ok((
                    partition,
                    OffsetAndMetadata {
                        offset,
                        leader_epoch: None,
                        metadata: metadata.to_owned(),
                    },
                )),
                _ => Err(KafkaError::ConsumerCommit(
                    RDKafkaErrorCode::InvalidArgument,
                )),
            })
            .collect::<KafkaResult<BTreeMap<_, _>>>()?;
        // A partition named twice would commit only its last offset, and the callback would
        // report both.
        if offsets.len() < topic_partition_list.count() {
            return Err(KafkaError::ConsumerCommit(
                RDKafkaErrorCode::InvalidArgument,
            ));
        }

        self.commit_offsets(Some(offsets), topic_partition_list.clone(), mode)
    }

    fn commit_consumer_state(&self, mode: CommitMode) -> KafkaResult<()> {
        let assignment = self.assignment()?;
        self.commit_offsets(None, assignment, mode)
    }

    fn commit_message(&self, message: &BorrowedMessage<'_>, mode: CommitMode) -> KafkaResult<()> {
        let partition = message.topic_partition();
        let next = message.next_offset();

        let mut committed = TopicPartitionList::new();
        committed.add_partition_offset(
            &partition.topic,
            partition.index,
            Offset::Offset(next.offset),
        )?;

        self.commit_offsets(Some(BTreeMap::from([(partition, next)])), committed, mode)
    }

    fn subscription(&self) -> KafkaResult<TopicPartitionList> {
        let topics = self
            .inner
            .consumer
            .subscription()
            .map_err(|error| KafkaError::metadata(&error))?;

        let mut list = TopicPartitionList::with_capacity(topics.len());
        for topic in &topics {
            _ = list.add_topic_unassigned(topic);
        }
        Ok(list)
    }

    fn assignment(&self) -> KafkaResult<TopicPartitionList> {
        self.assigned()
            .map(|partitions| TopicPartitionList::of_partitions(&partitions))
    }

    fn assignment_lost(&self) -> bool {
        self.inner.assignment_lost.load(Ordering::Acquire)
    }

    fn committed<T>(&self, timeout: T) -> KafkaResult<TopicPartitionList>
    where
        T: Into<Timeout>,
        Self: Sized,
    {
        let assignment = self.assignment()?;
        self.committed_offsets(assignment, timeout)
    }

    fn committed_offsets<T>(
        &self,
        mut tpl: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList>
    where
        T: Into<Timeout>,
    {
        let partitions = tpl
            .entries()
            .map(|(partition, _, _)| partition)
            .collect::<Vec<_>>();
        let timeout = timeout.into().duration();
        let consumer = Arc::clone(&self.inner.consumer);

        let committed = self
            .block_on(async move { consumer.committed(partitions, timeout).await })?
            .map_err(|error| KafkaError::metadata(&error))?;

        for (partition, committed) in committed {
            match committed {
                Some(committed) => tpl.set_offset_and_metadata(
                    &partition,
                    Offset::Offset(committed.offset),
                    &committed.metadata,
                ),
                None => tpl.set_offset_and_metadata(&partition, Offset::Invalid, ""),
            }
        }
        Ok(tpl)
    }

    fn position(&self) -> KafkaResult<TopicPartitionList> {
        let assigned = self.assigned()?;
        let consumer = Arc::clone(&self.inner.consumer);

        let positions = self.block_on(async move {
            let mut positions = Vec::with_capacity(assigned.len());
            for partition in assigned {
                let position = consumer.position(&partition, Some(Duration::ZERO)).await;
                positions.push((partition, position));
            }
            positions
        })?;

        let mut list = TopicPartitionList::with_capacity(positions.len());
        for (partition, position) in positions {
            let offset = match position {
                Ok(position) => Offset::Offset(position),
                Err(error) if error::code(&error) == RDKafkaErrorCode::OperationTimedOut => {
                    Offset::Invalid
                }
                Err(error) => return Err(KafkaError::metadata(&error)),
            };
            list.add_partition_offset(&partition.topic, partition.index, offset)?;
        }
        Ok(list)
    }

    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        self.inner
            .consumer
            .pause(partitions.entries().map(|(partition, _, _)| partition))
            .map_err(|error| KafkaError::PauseResume(error.to_string()))
    }

    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        self.inner
            .consumer
            .resume(partitions.entries().map(|(partition, _, _)| partition))
            .map_err(|error| KafkaError::PauseResume(error.to_string()))
    }

    fn rebalance_protocol(&self) -> RebalanceProtocol {
        let subscribed = self
            .inner
            .consumer
            .subscription()
            .is_ok_and(|topics| !topics.is_empty());

        if !subscribed || self.inner.settings.group_id.is_none() {
            RebalanceProtocol::None
        } else if self.inner.settings.cooperative {
            RebalanceProtocol::Cooperative
        } else {
            RebalanceProtocol::Eager
        }
    }
}

impl<C: ConsumerContext> Drop for BaseConsumer<C> {
    fn drop(&mut self) {
        if !self.owner || self.inner.settings.group_id.is_none() {
            return;
        }

        // A blocking close stops a current-thread runtime for up to `CLOSE_TIMEOUT`, and with
        // it every task that the close may wait for. A drop inside a callback of an
        // unsubscribe of this thread would wait for that unsubscribe, which waits for the
        // callback. In both cases the close runs on a thread of its own, which runs its
        // callbacks, and the drop returns at once.
        if on_current_thread_runtime() || self.inner.caller_gate.held_here() {
            let view = Self::view(Arc::clone(&self.inner));
            if let Err(error) = thread::Builder::new()
                .name("nisshi-rdkafka-close".to_owned())
                .spawn(move || view.close())
            {
                self.context().error(
                    KafkaError::ClientCreation(error.to_string()),
                    "close failed: no thread to run it",
                );
            }
            return;
        }

        self.close();
    }
}

/// Forgets a leave that a callback asked for when the callback panics, so that the leave
/// does not run at an unrelated later call.
struct ForgetLeaveOnPanic<'a, C: ConsumerContext>(&'a Inner<C>);

impl<C: ConsumerContext> Drop for ForgetLeaveOnPanic<'_, C> {
    fn drop(&mut self) {
        if thread::panicking() {
            _ = lock(&self.0.leave_deferred).remove(&thread::current().id());
        }
    }
}

/// Clears [`Inner::caller`] when it drops.
struct CallerReset<'a, C: ConsumerContext>(&'a Inner<C>);

impl<C: ConsumerContext> Drop for CallerReset<'_, C> {
    fn drop(&mut self) {
        *lock(&self.0.caller) = None;
    }
}

impl<C: ConsumerContext> fmt::Debug for BaseConsumer<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BaseConsumer")
            .field("consumer", &self.inner.consumer)
            .field("group_id", &self.inner.settings.group_id)
            .finish_non_exhaustive()
    }
}

/// An iterator that polls a [`BaseConsumer`] without a timeout, and never ends.
#[derive(Debug)]
pub struct Iter<'a, C>(&'a BaseConsumer<C>)
where
    C: ConsumerContext;

impl<'a, C: ConsumerContext> Iterator for Iter<'a, C> {
    type Item = KafkaResult<BorrowedMessage<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(item) = self.0.poll(Timeout::Never) {
                return Some(item);
            }
        }
    }
}

impl<'a, C: ConsumerContext> IntoIterator for &'a BaseConsumer<C> {
    type Item = KafkaResult<BorrowedMessage<'a>>;
    type IntoIter = Iter<'a, C>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests;
