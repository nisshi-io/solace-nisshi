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

//! A consumer that behaves as Kafka 3.9.1's Java `KafkaConsumer` with the classic group
//! protocol: [`Consumer`].
//!
//! [`Consumer`] drives a sans-io [`ClassicConsumer`], which holds every rule of Kafka's
//! consumer. A task of its own sends the requests of that consumer and passes their outcomes
//! back, and the application's calls change the consumer under a mutex that the task shares.
//!
//! Kafka's classic consumer does its network work inside the application's calls, and sends
//! heartbeats from a thread of its own. A sans-io consumer has one state for both, so the
//! driver is one task that sends every request, heartbeats included, also between two polls.
//! The alternative, a driver run inside each call, would stop the heartbeats while the
//! application processes records, and the coordinator would then remove the member after its
//! session timeout. The rebalance listener runs inside [`Consumer::poll`], [`Consumer::close`]
//! and [`Consumer::unsubscribe`], on the application's task, as Kafka's runs on the application's
//! thread, so a listener can commit offsets with [`Consumer::commit_sync`] before the consumer
//! gives up its partitions.
//!
//! [`Consumer`] owns its task: dropping the consumer or closing it stops the task. A call after
//! [`Consumer::close`] returns Kafka's `IllegalStateException`, a closed consumer. A call after
//! the task stopped for another reason returns [`Error::ConsumerStopped`], with the task's
//! panic message when it panicked. A call that collects the stopped task keeps the message,
//! so the calls after it get the message too.
//!
//! A caller on a thread of its own, outside a Tokio task, polls with [`Consumer::try_poll`] and
//! [`Consumer::wait_blocking`], and passes each [`PollStep::Rebalance`] to a listener of its
//! own. A task steps the same way with [`Consumer::wait`]. [`Consumer::poll`] is built on the
//! same steps.
//!
//! ```no_run
//! use std::time::Duration;
//!
//! use nisshi_client::{Consumer, Error, consumer::NoRebalanceListener};
//!
//! # #[tokio::main]
//! # async fn main() -> Result<(), Error> {
//! let consumer = Consumer::new([
//!     ("bootstrap.servers", "localhost:9092"),
//!     ("group.id", "example"),
//!     ("auto.offset.reset", "earliest"),
//! ])?;
//!
//! consumer.subscribe(["orders"], NoRebalanceListener)?;
//!
//! for record in consumer.poll(Duration::from_secs(1)).await? {
//!     println!("{}-{}@{}: {:?}", record.topic, record.partition, record.offset, record.value);
//! }
//!
//! consumer.close(Duration::from_secs(30)).await
//! # }
//! ```

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use async_trait::async_trait;
use nisshi_sans_io::consumer::classic::{ClassicConsumer, ConsumerError, ConsumerEvent};
pub use nisshi_sans_io::consumer::{
    classic::{ConsumerRecord, OffsetAndMetadata},
    member::Partition,
};
use tokio::{
    sync::oneshot,
    task::JoinHandle,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument as _, debug, error, info, info_span, warn};

pub use config::ConfigError;
use config::Settings;
use connection::ConnectionSettings;
use driver::{CommittedOffsets, Listener, Queued, Shared, StoppedGuard, later};

use crate::Error;

mod config;
mod connection;
mod driver;

/// The bytes that a response frame may take beyond the larger of `fetch.max.bytes` and
/// `max.partition.fetch.bytes`. A broker returns the first batch of a partition whole, also
/// when it is larger than those limits, up to the topic's `max.message.bytes`.
const RESPONSE_HEADROOM: usize = 100 * 1024 * 1024;

/// Kafka's rebalance listener, `ConsumerRebalanceListener`: the consumer calls it when it gives
/// up or receives partitions.
///
/// The consumer calls it inside [`Consumer::poll`], [`Consumer::unsubscribe`] and
/// [`Consumer::close`], with the consumer itself, so that it can commit offsets, seek or ask
/// for positions. The consumer gives up revoked partitions only after
/// [`RebalanceListener::on_partitions_revoked`] returns.
///
/// When the application drops a [`Consumer::poll`] while the listener runs, the next poll
/// calls the listener again with the same partitions, so that the rebalance does not wait for
/// a callback that never ends.
#[async_trait]
pub trait RebalanceListener: Send + Sync {
    /// The consumer gives up `partitions`. In a rebalance, an unsubscribe or a close, it still
    /// owns them in its generation, so it may commit their offsets, although the commit can
    /// still fail. The default [`RebalanceListener::on_partitions_lost`] also calls this, for
    /// partitions that another consumer may own already, whose commit fails.
    async fn on_partitions_revoked(&self, consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        _ = (consumer, partitions);
    }

    /// The consumer received `partitions`, which it did not own before.
    async fn on_partitions_assigned(&self, consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        _ = (consumer, partitions);
    }

    /// The consumer gave up `partitions` after it left its generation, so another consumer may
    /// own them already, and a commit of their offsets fails. By default this calls
    /// [`RebalanceListener::on_partitions_revoked`], as Kafka's [`onPartitionsLost`] does.
    ///
    /// [`onPartitionsLost`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.java#L197-L199
    async fn on_partitions_lost(&self, consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        self.on_partitions_revoked(consumer, partitions).await;
    }
}

/// A [`RebalanceListener`] that does nothing, for [`Consumer::subscribe`] without a listener.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoRebalanceListener;

impl RebalanceListener for NoRebalanceListener {}

/// A change of the partitions that the consumer owns, which a rebalance listener hears of.
#[derive(Clone, Debug, Eq, PartialEq)]
#[non_exhaustive]
pub enum RebalanceEvent {
    /// [`RebalanceListener::on_partitions_revoked`].
    Revoked(BTreeSet<Partition>),
    /// [`RebalanceListener::on_partitions_assigned`], with the partitions that are new.
    Assigned(BTreeSet<Partition>),
    /// [`RebalanceListener::on_partitions_lost`].
    Lost(BTreeSet<Partition>),
}

impl RebalanceEvent {
    fn of(event: &ConsumerEvent) -> Option<Self> {
        match event {
            ConsumerEvent::PartitionsRevoked(partitions) => Some(Self::Revoked(partitions.clone())),
            ConsumerEvent::PartitionsLost(partitions) => Some(Self::Lost(partitions.clone())),
            ConsumerEvent::PartitionsAssigned { added, .. } => Some(Self::Assigned(added.clone())),
            _ => None,
        }
    }
}

/// A rebalance event that a step of a poll returned, which the caller completes with
/// [`Consumer::complete_rebalance`].
#[derive(Clone, Debug)]
pub struct Rebalance {
    id: u64,
    event: RebalanceEvent,
    listener: Option<Listener>,
}

impl Rebalance {
    /// Returns the change of the partitions.
    pub fn event(&self) -> &RebalanceEvent {
        &self.event
    }

    fn of(queued: &Queued) -> Option<Self> {
        RebalanceEvent::of(&queued.event).map(|event| Self {
            id: queued.id,
            event,
            listener: queued.listener.clone(),
        })
    }
}

/// What one step of a poll, [`Consumer::try_poll`], returns.
#[derive(Debug)]
#[non_exhaustive]
pub enum PollStep {
    /// Records that the consumer fetched, and moved its positions past.
    Records(Vec<ConsumerRecord>),
    /// A change of the partitions, which the caller passes to its rebalance listener before it
    /// calls [`Consumer::complete_rebalance`] with it. Until then, each step returns the same
    /// event.
    Rebalance(Rebalance),
    /// Nothing yet: the caller waits with [`Consumer::wait_blocking`], or polls again.
    WouldBlock(Wait),
}

/// A step that found nothing, and the time at which the next step must run.
#[derive(Clone, Copy, Debug)]
pub struct Wait {
    seen: u64,
    wake_at: Option<std::time::Instant>,
}

impl Wait {
    /// Returns when the next step must run even without a change, for the next auto-commit.
    pub fn wake_at(&self) -> Option<std::time::Instant> {
        self.wake_at
    }
}

/// A consumer that behaves as Kafka 3.9.1's Java `KafkaConsumer` with the classic group
/// protocol. See the [module][self] for how it runs.
///
/// Every method takes `&self`, and any task or thread may call one. As in Kafka, one caller at
/// a time polls: a second [`Consumer::poll`], [`Consumer::try_poll`], [`Consumer::unsubscribe`]
/// or [`Consumer::close`] while one runs fails with [`Error::ConcurrentPoll`], as Kafka throws
/// `ConcurrentModificationException`.
pub struct Consumer {
    shared: Arc<Shared>,
    driver: Mutex<Option<JoinHandle<Result<(), Error>>>>,
    cancel: CancellationToken,
    polling: AtomicBool,
    closed: AtomicBool,
    request_timeout: Duration,
    default_api_timeout: Duration,
}

impl std::fmt::Debug for Consumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(Consumer))
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

/// Marks the consumer as polled until it is dropped.
struct Polling<'a>(&'a AtomicBool);

impl Drop for Polling<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Consumer {
    /// Returns a consumer with the configuration `config`, keyed by Kafka's consumer
    /// configuration keys, such as `bootstrap.servers` and `group.id`. The consumer connects
    /// when it first has a request to send.
    ///
    /// Returns [`Error::Config`] for a value that Kafka's consumer refuses, and logs and ignores
    /// each key that it does not use, as Kafka does.
    ///
    /// With `sasl.mechanism` `PLAIN`, the client sends the password itself, so trust only a
    /// private certificate authority: set `security.protocol` to `SASL_SSL`,
    /// `ssl.truststore.type` to `PEM`, and either `ssl.truststore.location` or
    /// `ssl.truststore.certificates`. With the system's certificates, a broker that a Metadata
    /// response names, and that holds any public certificate for its name, receives the
    /// password. Kafka's client behaves the same. Returns an error outside a Tokio runtime,
    /// because the consumer spawns its driver on the current runtime: a caller without one
    /// runs a runtime of its own and builds the consumer inside it.
    pub fn new<K, V>(config: impl IntoIterator<Item = (K, V)>) -> Result<Self, Error>
    where
        K: Into<String>,
        V: Into<String>,
    {
        let runtime = tokio::runtime::Handle::try_current().map_err(|error| {
            Error::Message(format!("a consumer needs a Tokio runtime: {error}"))
        })?;

        let settings = Settings::parse(
            config
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        )?;

        let span = info_span!(
            "consumer",
            client_id = settings.client_id,
            group_id = settings.consumer.group_id().unwrap_or_default()
        );
        span.in_scope(|| {
            info!(
                bootstrap = ?settings.bootstrap,
                consumer = ?settings.consumer,
                security = ?settings.security,
                "consumer configuration"
            );
        });

        let max_response_bytes = usize::try_from(
            settings
                .consumer
                .fetch_max_bytes
                .max(settings.consumer.max_partition_fetch_bytes),
        )
        .unwrap_or_default()
        .saturating_add(RESPONSE_HEADROOM);

        let request_timeout = settings.consumer.member.request_timeout;
        let default_api_timeout = settings.consumer.default_api_timeout;
        // The sans-io consumer refuses only a combination of values that Kafka's consumer
        // refuses, such as `enable.auto.commit` without a `group.id`.
        // A refusal stays while the consumer still tries its connection: longer than its
        // longest backoff, of a broker or of the coordinator, and its longest setup budget.
        // A connection to the bootstrap brokers tries each of them before it reports, so the
        // setup budget counts once for each.
        let attempts = u32::try_from(settings.bootstrap.len().max(1)).unwrap_or(u32::MAX);
        let refusal_lifetime = settings
            .consumer
            .reconnect_backoff_max
            .max(settings.consumer.member.retry_backoff_max)
            .saturating_add(settings.setup_timeout_max.saturating_mul(attempts))
            .saturating_add(Duration::from_secs(1));
        let consumer = ClassicConsumer::new(settings.consumer).map_err(|error| match error {
            nisshi_sans_io::Error::Consumer(_) | nisshi_sans_io::Error::Member(_) => {
                Error::Config(ConfigError::Invalid(error.to_string()))
            }
            error => error.into(),
        })?;
        let shared = Arc::new(Shared::new(consumer, refusal_lifetime));
        let cancel = CancellationToken::new();

        // The guard is made before the spawn, so that a driver that its runtime drops before
        // it first runs still marks itself stopped, and no call waits for it.
        let driver = runtime.spawn(
            driver::run(
                StoppedGuard(Arc::clone(&shared)),
                ConnectionSettings {
                    bootstrap: settings.bootstrap,
                    client_id: settings.client_id,
                    security: settings.security,
                    max_response_bytes,
                    setup_timeout: settings.setup_timeout,
                    setup_timeout_max: settings.setup_timeout_max,
                },
                cancel.clone(),
            )
            .instrument(span),
        );

        Ok(Self {
            shared,
            driver: Mutex::new(Some(driver)),
            cancel,
            polling: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            request_timeout,
            default_api_timeout,
        })
    }

    /// Subscribes to `topics`, in place of the previous subscription, with `listener` as the
    /// rebalance listener, as Kafka's [`subscribe`] does.
    ///
    /// The consumer joins the group at once, and the group assigns the partitions in a
    /// rebalance. The listener hears of them inside [`Consumer::poll`].
    ///
    /// An empty list unsubscribes. The listener of the subscription that ends, not `listener`,
    /// hears of the partitions that it gives up, as in Kafka. This call does not wait for a
    /// listener, so that listener runs inside the next [`Consumer::poll`],
    /// [`Consumer::unsubscribe`] or [`Consumer::close`]; until then, the member waits to leave
    /// the group, for at most the close timeout, and a later `subscribe` or
    /// [`Consumer::assign`] fails with `MemberError::Leaving`. Call [`Consumer::unsubscribe`]
    /// to run the listener at once.
    ///
    /// [`subscribe`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L454-L488
    pub fn subscribe<T>(
        &self,
        topics: impl IntoIterator<Item = T>,
        listener: impl RebalanceListener + 'static,
    ) -> Result<(), Error>
    where
        T: Into<String>,
    {
        let topics = topics.into_iter().map(Into::into).collect::<Vec<_>>();
        self.ensure_open()?;
        let listener = Listener(Arc::new(listener));

        self.shared.call(|state| {
            let now = Instant::now().into_std();
            if topics.is_empty() {
                // The revocation of the unsubscribe goes to the listener of the subscription
                // that it ends.
                return state
                    .consumer
                    .subscribe(topics, now)
                    .map(|()| state.end_listener());
            }

            let previous = state.listener.replace(listener);
            state
                .consumer
                .subscribe(topics, now)
                .map(|()| state.listener_ends = false)
                .inspect_err(|_| {
                    state.listener = previous;
                })
        })??;
        Ok(())
    }

    /// Assigns `partitions` by hand, as Kafka's [`assign`] does. A manual assignment has no
    /// rebalance listener.
    ///
    /// An empty set unsubscribes. The listener of the subscription that ends hears of the
    /// partitions that it gives up inside the next [`Consumer::poll`],
    /// [`Consumer::unsubscribe`] or [`Consumer::close`], and a later `assign` or `subscribe`
    /// fails until then, as for [`Consumer::subscribe`].
    ///
    /// [`assign`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L559-L586
    pub fn assign(&self, partitions: impl IntoIterator<Item = Partition>) -> Result<(), Error> {
        // The caller's iterator runs before the consumer is locked, so that it may call the
        // consumer.
        let partitions = partitions.into_iter().collect::<Vec<_>>();
        self.ensure_open()?;
        self.shared
            .call(|state| {
                state
                    .consumer
                    .assign(partitions, Instant::now().into_std())
                    .map(|()| state.end_listener())
            })?
            .map_err(Into::into)
    }

    /// Gives up the subscription or the assignment, and leaves the group, as Kafka's
    /// [`unsubscribe`] does. The rebalance listener runs for the partitions that the consumer
    /// gives up, before the call returns. The consumer does not commit offsets first.
    ///
    /// When an auto-commit of a rebalance holds back a revocation, the call waits for the
    /// commit to end, at most the close timeout, for which the member waits for the revocation
    /// before it leaves, and then runs the listener for it.
    ///
    /// [`unsubscribe`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L543-L556
    pub async fn unsubscribe(&self) -> Result<(), Error> {
        let _polling = self.enter()?;
        self.ensure_running().await?;
        self.shared.call(|state| {
            state
                .consumer
                .unsubscribe(Instant::now().into_std())
                .map(|()| state.end_listener())
        })??;

        // The member can stop waiting for the revocation, which ends `is_revoking`, in the same
        // step that releases the held revocation event, so the call also waits for that event.
        // The call reads the change count before it runs the queued events: an event that the
        // driver queues after the queue is found empty then changes the count, and wakes the
        // wait.
        loop {
            let seen = self.shared.changes.seen();
            self.run_rebalances().await?;
            let waits = self.shared.update(|state| {
                state.consumer.is_revoking()
                    || state.rebalance.front().and_then(Rebalance::of).is_some()
            })?;
            if !waits {
                return Ok(());
            }
            self.wait_for_change(seen, later(Instant::now(), Duration::MAX))
                .await?;
        }
    }

    /// Returns the records that the consumer fetched, up to `max.poll.records`, and waits up
    /// to `timeout` for one, as Kafka's [`poll`] does. Returns an empty list after the timeout.
    ///
    /// The rebalance listener runs inside the call, so the call can last longer than
    /// `timeout`. The call is cancel safe: it collects records only where it returns them, and
    /// a listener that it drops runs again in the next poll.
    ///
    /// [`poll`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L602-L649
    pub async fn poll(&self, timeout: Duration) -> Result<Vec<ConsumerRecord>, Error> {
        let _polling = self.enter()?;
        self.ensure_running().await?;
        let deadline = later(Instant::now(), timeout);

        loop {
            match self.step()? {
                PollStep::Records(records) => return Ok(records),
                PollStep::Rebalance(rebalance) => {
                    self.run_listener(&rebalance).await;
                    _ = self.finish_rebalance(rebalance.id)?;
                }
                PollStep::WouldBlock(wait) => {
                    if Instant::now() >= deadline {
                        return Ok(Vec::new());
                    }

                    // Kafka's poll wakes for the next auto-commit, which only a poll sends.
                    let wake_at = wait
                        .wake_at
                        .map(Instant::from_std)
                        .map_or(deadline, |auto_commit| auto_commit.min(deadline));
                    self.wait_for_change(wait.seen, wake_at).await?;
                }
            }
        }
    }

    /// Runs one step of a poll without waiting, for a caller that does not run in a Tokio task
    /// and so can't await [`Consumer::poll`].
    ///
    /// A [`PollStep::Rebalance`] is for the caller's own listener: the consumer does not call
    /// the listener of [`Consumer::subscribe`] here.
    pub fn try_poll(&self) -> Result<PollStep, Error> {
        let _polling = self.enter()?;
        self.step()
    }

    /// Records that the caller passed `rebalance`, which a [`PollStep::Rebalance`] returned, to
    /// its listener, so that the consumer gives up the revoked partitions and the next step goes
    /// on.
    ///
    /// Completes only that event: a call for an event that a caller has completed already
    /// changes nothing, so two callers that each stepped to the same event, and complete it in
    /// turn, can't complete a later one that neither has passed to a listener.
    ///
    /// Returns whether this call completed the event, and `false` when another call had.
    pub fn complete_rebalance(&self, rebalance: &Rebalance) -> Result<bool, Error> {
        let _polling = self.enter()?;
        self.finish_rebalance(rebalance.id)
    }

    /// Blocks the thread until the driver changes the consumer after the step that returned
    /// `wait`, until the time of [`Wait::wake_at`], or for at most `timeout`. A thread of the
    /// Tokio runtime must not call it, because it blocks the thread.
    pub fn wait_blocking(&self, wait: &Wait, timeout: Duration) {
        let timeout = wait.wake_at.map_or(timeout, |wake_at| {
            timeout.min(wake_at.saturating_duration_since(std::time::Instant::now()))
        });
        self.shared.changes.wait_blocking(wait.seen, timeout);
    }

    /// Waits in a task until the driver changes the consumer after the step that returned
    /// `wait`, until the time of [`Wait::wake_at`], or for at most `timeout`: the form of
    /// [`Consumer::wait_blocking`] for a caller that steps with [`Consumer::try_poll`] inside a
    /// task.
    ///
    /// The wait is cancel safe. Returns [`Error::ConsumerStopped`] when the driver stopped.
    pub async fn wait(&self, wait: &Wait, timeout: Duration) -> Result<(), Error> {
        let deadline = later(Instant::now(), timeout);
        let wake_at = wait
            .wake_at
            .map(Instant::from_std)
            .map_or(deadline, |wake_at| wake_at.min(deadline));
        self.wait_for_change(wait.seen, wake_at).await
    }

    /// Commits `offsets`, or the position of each assigned partition for `None`, and retries a
    /// retriable error for at most `timeout`, or `default.api.timeout.ms` for `None`, as
    /// Kafka's [`commitSync`] does.
    ///
    /// [`commitSync`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L703-L732
    pub async fn commit_sync(
        &self,
        offsets: Option<BTreeMap<Partition, OffsetAndMetadata>>,
        timeout: Option<Duration>,
    ) -> Result<(), Error> {
        self.ensure_running().await?;
        let commit = self.queue_commit_sync(offsets, timeout)?;
        self.sync_commit_outcome(commit).await
    }

    /// Queues the commit of [`Consumer::commit_sync`] before it returns, behind each commit
    /// that the consumer queued before it and ahead of each that it queues after, and returns
    /// the commit for [`Consumer::sync_commit_outcome`]. A caller that must place the commit
    /// before what it does next, such as a commit that a callback makes, queues it here and
    /// waits for its outcome later.
    pub fn queue_commit_sync(
        &self,
        offsets: Option<BTreeMap<Partition, OffsetAndMetadata>>,
        timeout: Option<Duration>,
    ) -> Result<SyncCommit, Error> {
        self.ensure_open()?;
        let (sender, receiver) = oneshot::channel();

        self.shared.call(|state| {
            state
                .consumer
                .commit_sync(offsets, timeout, Instant::now().into_std())
                .map(|handle| state.wait_for_commit(handle, sender))
        })??;

        Ok(SyncCommit {
            consumer: Arc::downgrade(&self.shared),
            receiver,
        })
    }

    /// Waits for the outcome of `commit`, which [`Consumer::queue_commit_sync`] queued, as
    /// [`Consumer::commit_sync`] does: the commit retries a retriable error until its timeout,
    /// and fails when the group fails or the driver stops.
    ///
    /// Returns [`Error::ForeignCommit`] for a commit that another consumer queued, because only
    /// the consumer that queued a commit knows its outcome.
    pub async fn sync_commit_outcome(&self, commit: SyncCommit) -> Result<(), Error> {
        if !Weak::ptr_eq(&commit.consumer, &Arc::downgrade(&self.shared)) {
            return Err(Error::ForeignCommit);
        }
        self.outcome(commit.receiver).await?
    }

    /// Commits `offsets`, or the position of each assigned partition for `None`, without
    /// retries, as Kafka's [`commitAsync`] does. The commit is sent whether or not the
    /// application awaits the returned future, which resolves to its outcome.
    ///
    /// The outcomes of commits resolve in the order of the calls. Kafka passes them to a
    /// callback inside a later call of the application instead.
    ///
    /// [`commitAsync`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L735-L755
    pub fn commit_async(
        &self,
        offsets: Option<BTreeMap<Partition, OffsetAndMetadata>>,
    ) -> Result<CommitFuture, Error> {
        self.ensure_open()?;
        let (sender, receiver) = oneshot::channel();

        self.shared.call(|state| {
            state
                .consumer
                .commit_async(offsets, Instant::now().into_std())
                .map(|handle| state.wait_for_commit(handle, sender))
        })??;

        Ok(CommitFuture { receiver })
    }

    /// Moves the position of `partition` to `offset`, as Kafka's [`seek`] does.
    ///
    /// [`seek`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L758-L773
    pub fn seek(&self, partition: &Partition, offset: i64) -> Result<(), Error> {
        self.ensure_open()?;
        self.shared
            .call(|state| state.consumer.seek(partition, offset))?
            .map_err(Into::into)
    }

    /// Moves the position of each of `partitions`, or of every assigned partition for none,
    /// to the first offset of the partition, as Kafka's [`seekToBeginning`] does.
    ///
    /// [`seekToBeginning`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L803-L815
    pub fn seek_to_beginning(
        &self,
        partitions: impl IntoIterator<Item = Partition>,
    ) -> Result<(), Error> {
        let partitions = partitions.into_iter().collect::<Vec<_>>();
        self.ensure_open()?;
        self.shared
            .call(|state| state.consumer.seek_to_beginning(partitions))?
            .map_err(Into::into)
    }

    /// Moves the position of each of `partitions`, or of every assigned partition for none,
    /// to the offset after the last record of the partition, as Kafka's [`seekToEnd`] does.
    ///
    /// [`seekToEnd`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L817-L828
    pub fn seek_to_end(
        &self,
        partitions: impl IntoIterator<Item = Partition>,
    ) -> Result<(), Error> {
        let partitions = partitions.into_iter().collect::<Vec<_>>();
        self.ensure_open()?;
        self.shared
            .call(|state| state.consumer.seek_to_end(partitions))?
            .map_err(Into::into)
    }

    /// Returns the position of `partition`: the offset of the next record that the consumer
    /// returns. Waits up to `timeout`, or `default.api.timeout.ms` for `None`, while the
    /// consumer looks it up, as Kafka's [`position`] does.
    ///
    /// [`position`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L831-L857
    pub async fn position(
        &self,
        partition: &Partition,
        timeout: Option<Duration>,
    ) -> Result<i64, Error> {
        self.ensure_running().await?;
        let deadline = later(Instant::now(), timeout.unwrap_or(self.default_api_timeout));

        loop {
            let seen = self.shared.changes.seen();
            let (position, refusal) = self
                .shared
                .call(|state| (state.consumer.position(partition), state.refusal()))?;

            if let Some(position) = position? {
                return Ok(position);
            }
            if let Some(refusal) = refusal {
                return Err(refusal);
            }

            if Instant::now() >= deadline {
                return Err(nisshi_sans_io::Error::from(ConsumerError::TimedOut {
                    operation: "position",
                    last_error: None,
                })
                .into());
            }

            self.wait_for_change(seen, deadline).await?;
        }
    }

    /// Returns the committed offset of each of `partitions`, assigned or not, or `None` for a
    /// partition without one. Retries a retriable error for at most `timeout`, or
    /// `default.api.timeout.ms` for `None`, as Kafka's [`committed`] does.
    ///
    /// [`committed`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L877-L896
    pub async fn committed(
        &self,
        partitions: impl IntoIterator<Item = Partition>,
        timeout: Option<Duration>,
    ) -> Result<CommittedOffsets, Error> {
        let partitions = partitions.into_iter().collect::<Vec<_>>();
        self.ensure_running().await?;
        let (sender, receiver) = oneshot::channel();

        self.shared.call(|state| {
            state
                .consumer
                .committed(partitions, timeout, Instant::now().into_std())
                .map(|handle| state.wait_for_lookup(handle, sender))
        })??;

        self.outcome(receiver).await?
    }

    /// Stops fetching from `partitions`, as Kafka's [`pause`] does.
    ///
    /// [`pause`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L951-L961
    pub fn pause(&self, partitions: impl IntoIterator<Item = Partition>) -> Result<(), Error> {
        let partitions = partitions.into_iter().collect::<Vec<_>>();
        self.ensure_open()?;
        self.shared
            .call(|state| state.consumer.pause(partitions))?
            .map_err(Into::into)
    }

    /// Fetches from `partitions` again, as Kafka's [`resume`] does.
    ///
    /// [`resume`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L964-L974
    pub fn resume(&self, partitions: impl IntoIterator<Item = Partition>) -> Result<(), Error> {
        let partitions = partitions.into_iter().collect::<Vec<_>>();
        self.ensure_open()?;
        self.shared
            .call(|state| state.consumer.resume(partitions))?
            .map_err(Into::into)
    }

    /// Returns the assigned partitions that the application paused.
    pub fn paused(&self) -> Result<BTreeSet<Partition>, Error> {
        self.ensure_open()?;
        self.shared.update(|state| state.consumer.paused())
    }

    /// Returns the partitions that the consumer owns.
    pub fn assignment(&self) -> Result<BTreeSet<Partition>, Error> {
        self.ensure_open()?;
        self.shared.update(|state| state.consumer.assignment())
    }

    /// Returns the topics of the subscription, and none under a manual assignment.
    pub fn subscription(&self) -> Result<BTreeSet<String>, Error> {
        self.ensure_open()?;
        self.shared.update(|state| state.consumer.subscription())
    }

    /// Asks the group to rebalance, with `reason` as the reason that the consumer sends, as
    /// Kafka's [`enforceRebalance`] does. The consumer rejoins at once, and the listener runs
    /// inside [`Consumer::poll`].
    ///
    /// [`enforceRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1078-L1093
    pub fn enforce_rebalance(&self, reason: Option<String>) -> Result<(), Error> {
        self.ensure_open()?;
        self.shared
            .call(|state| state.consumer.enforce_rebalance(reason))?
            .map_err(Into::into)
    }

    /// Closes the consumer, as Kafka's [`close`] does: it commits what the application
    /// consumed when auto-commit is on, runs the rebalance listener for the partitions that it
    /// gives up, and leaves its group. A listener can still commit, as in Kafka.
    ///
    /// The close waits for its requests at most the shorter of `timeout` and
    /// `request.timeout.ms`, and then stops the driver, whatever is still in flight. The
    /// timeout does not bound the rebalance listener, which runs to its end, as Kafka's does.
    ///
    /// The call holds the consumer as a poll does, so it fails with [`Error::ConcurrentPoll`],
    /// and changes nothing, while another call polls. When the application drops a call before
    /// it ends, the driver keeps running, and the next `close` goes on with the close; other
    /// calls then fail as on a closed consumer, apart from a commit, a seek or a position of
    /// the close's listener. A call after the close has ended does nothing. When the timeout
    /// passes first, the close logs a warning with the requests that are still pending.
    ///
    /// [`close`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L1101-L1171
    pub async fn close(&self, timeout: Duration) -> Result<(), Error> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }

        // Kafka acquires the consumer before it starts the close, so a close that a poll
        // refuses changes nothing.
        let _polling = self.enter()?;
        let started = Instant::now();
        let timeout = timeout.min(self.request_timeout);
        let closing = self.close_within(started, timeout).await;

        // Kafka marks the consumer closed also when its close fails.
        self.closed.store(true, Ordering::Release);
        self.cancel.cancel();

        let driver = self
            .driver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        let stopped = match driver {
            Some(driver) => match driver.await {
                Ok(Ok(())) => Ok(()),
                outcome => Err(self.stop_error(outcome)),
            },
            None => Ok(()),
        };

        closing.and(stopped)
    }

    async fn close_within(&self, started: Instant, timeout: Duration) -> Result<(), Error> {
        let deadline = later(started, timeout);
        self.ensure_running().await?;
        self.shared
            .call(|state| state.consumer.close_within(timeout, started.into_std()))?;

        loop {
            self.run_rebalances().await?;

            let seen = self.shared.changes.seen();
            let closed = self
                .shared
                .update(|state| state.consumer.is_closed() && state.in_flight == 0)?;
            if closed {
                return Ok(());
            }
            if Instant::now() >= deadline {
                // The close runs the listener also when its last commit runs out of time, as
                // Kafka prepares to leave the group with the time that is left, also none. The
                // consumer fails the commit at the deadline, which releases the revocation, so
                // the close does that here, rather than wait for the driver's next step.
                self.shared
                    .call(|state| state.consumer.expire(Instant::now().into_std()))?;
                self.run_rebalances().await?;

                let in_flight = self.shared.update(|state| state.in_flight)?;
                warn!(
                    in_flight,
                    "the close timed out with requests pending, such as the last commit or the \
                     LeaveGroup request; the consumer stops without them"
                );
                return Ok(());
            }

            self.wait_for_change(seen, deadline).await?;
        }
    }

    /// Returns the next step of a poll: an error that the consumer raises, the first rebalance
    /// event that the application has not completed, the records that the consumer fetched,
    /// or nothing yet.
    fn step(&self) -> Result<PollStep, Error> {
        self.ensure_open()?;
        let seen = self.shared.changes.seen();
        let now = Instant::now().into_std();

        // The step polls the consumer before it raises a refused connection, so that the poll
        // still keeps the member in its group, as Kafka's poll heartbeats first, and the
        // records of the partitions on other brokers still come back.
        self.shared.call(|state| {
            if let Some(rebalance) = state.rebalance.front().and_then(Rebalance::of) {
                return Ok(PollStep::Rebalance(rebalance));
            }

            if let Some(deferred) = state.deferred.take() {
                return Err(deferred);
            }

            let records = state.consumer.poll(now)?;
            if !records.is_empty() {
                return Ok(PollStep::Records(records));
            }

            if let Some(refusal) = state.refusal() {
                return Err(refusal);
            }

            Ok(match state.rebalance.front().and_then(Rebalance::of) {
                Some(rebalance) => PollStep::Rebalance(rebalance),
                None => PollStep::WouldBlock(Wait {
                    seen,
                    wake_at: state.consumer.next_auto_commit(),
                }),
            })
        })?
    }

    /// Takes the first rebalance event when it is the event `id`, which the listener has
    /// handled, and tells the consumer when it gave up partitions.
    fn finish_rebalance(&self, id: u64) -> Result<bool, Error> {
        self.shared.call(|state| {
            if state.rebalance.front().is_none_or(|queued| queued.id != id) {
                debug!(
                    id,
                    "ignoring the completion of a rebalance event that has ended"
                );
                return false;
            }

            let revoked = matches!(
                state.rebalance.pop_front().map(|queued| queued.event),
                Some(ConsumerEvent::PartitionsRevoked(_) | ConsumerEvent::PartitionsLost(_))
            );
            if revoked {
                state
                    .consumer
                    .revocation_complete(Instant::now().into_std());
            }
            true
        })
    }

    /// Passes each rebalance event to the listener, in order, and completes it.
    async fn run_rebalances(&self) -> Result<(), Error> {
        while let Some(rebalance) = self
            .shared
            .update(|state| state.rebalance.front().and_then(Rebalance::of))?
        {
            self.run_listener(&rebalance).await;
            _ = self.finish_rebalance(rebalance.id)?;
        }
        Ok(())
    }

    /// Passes `rebalance` to the listener that was installed when the consumer raised it.
    async fn run_listener(&self, rebalance: &Rebalance) {
        let Some(Listener(listener)) = rebalance.listener.clone() else {
            return;
        };

        match &rebalance.event {
            RebalanceEvent::Revoked(partitions) => {
                listener.on_partitions_revoked(self, partitions).await
            }
            RebalanceEvent::Assigned(partitions) => {
                listener.on_partitions_assigned(self, partitions).await
            }
            RebalanceEvent::Lost(partitions) => listener.on_partitions_lost(self, partitions).await,
        }
    }

    /// Marks the consumer as polled, or fails when another call polls it.
    fn enter(&self) -> Result<Polling<'_>, Error> {
        if self.polling.swap(true, Ordering::AcqRel) {
            Err(Error::ConcurrentPoll)
        } else {
            Ok(Polling(&self.polling))
        }
    }

    /// Waits until the driver changes the consumer after the change `seen`, or until
    /// `wake_at`.
    async fn wait_for_change(&self, seen: u64, wake_at: Instant) -> Result<(), Error> {
        // The stop goes first, because the driver counts a change as it stops, and a wait that
        // took that change would return `Ok` from a stopped consumer.
        tokio::select! {
            biased;
            () = self.shared.stopped.cancelled() => self.ensure_running().await,
            () = self.shared.changes.changed_after(seen) => Ok(()),
            () = sleep_until(wake_at) => Ok(()),
        }
    }

    /// Returns the outcome of a commit or a lookup of committed offsets that `receiver` gets,
    /// or an error when the driver stopped first, or when the coordinator's connection, or the
    /// bootstrap brokers that find it, refused the client or support no version of its request.
    async fn outcome<T>(&self, mut receiver: oneshot::Receiver<T>) -> Result<T, Error> {
        loop {
            let seen = self.shared.changes.seen();
            if let Some(failure) = self.shared.update(|state| state.group_failure())? {
                return Err(failure);
            }

            tokio::select! {
                outcome = &mut receiver => {
                    return match outcome {
                        Ok(outcome) => Ok(outcome),
                        Err(_) => Err(self.ensure_running().await.err().unwrap_or_else(|| {
                            Error::ConsumerStopped("the driver stopped".into())
                        })),
                    };
                }
                () = self.shared.changes.changed_after(seen) => {}
            }
        }
    }

    fn ensure_open(&self) -> Result<(), Error> {
        if self.closed.load(Ordering::Acquire) {
            Err(closed())
        } else if self.shared.stopped.is_cancelled() {
            Err(Error::ConsumerStopped(self.stop_reason()))
        } else {
            Ok(())
        }
    }

    fn stop_reason(&self) -> String {
        self.shared
            .update(|state| state.stop_reason.clone())
            .ok()
            .flatten()
            .unwrap_or_else(|| "the driver stopped".into())
    }

    /// Returns `Ok` while the consumer is open and its driver runs, and otherwise why the
    /// driver stopped, with its panic message when it panicked.
    async fn ensure_running(&self) -> Result<(), Error> {
        if self.closed.load(Ordering::Acquire) {
            return Err(closed());
        }

        if !self.shared.stopped.is_cancelled() {
            return Ok(());
        }

        let driver = self
            .driver
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        match driver {
            Some(driver) => Err(self.stop_error(driver.await)),
            None => Err(Error::ConsumerStopped(self.stop_reason())),
        }
    }

    /// Returns the error for a driver that stopped with `outcome`.
    fn stop_error(&self, outcome: Result<Result<(), Error>, tokio::task::JoinError>) -> Error {
        match outcome {
            Ok(Ok(())) => Error::ConsumerStopped(self.stop_reason()),
            Ok(Err(error)) => Error::ConsumerStopped(format!("the driver stopped: {error}")),
            Err(error) if error.is_panic() => {
                let panic = error.into_panic();
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|message| (*message).to_owned())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "a panic without a message".into());
                let reason = format!("the driver panicked: {message}");
                error!(%reason, "the consumer driver stopped");
                // Later calls get the message too, not only this caller.
                _ = self
                    .shared
                    .update(|state| state.stop_reason = Some(reason.clone()));
                Error::ConsumerStopped(reason)
            }
            Err(error) => Error::ConsumerStopped(format!("the driver stopped: {error}")),
        }
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(driver) = self
            .driver
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            driver.abort();
        }
    }
}

/// Returns Kafka's `IllegalStateException` for a call after `close`.
fn closed() -> Error {
    nisshi_sans_io::Error::from(ConsumerError::Closed).into()
}

/// A commit that [`Consumer::queue_commit_sync`] queued, whose outcome
/// [`Consumer::sync_commit_outcome`] waits for.
pub struct SyncCommit {
    /// The state of the consumer that queued the commit. Only that consumer reports the
    /// commit's outcome.
    consumer: Weak<Shared>,
    receiver: oneshot::Receiver<Result<(), Error>>,
}

impl std::fmt::Debug for SyncCommit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(SyncCommit))
            .field("receiver", &self.receiver)
            .finish_non_exhaustive()
    }
}

/// The outcome of a commit of [`Consumer::commit_async`].
#[derive(Debug)]
pub struct CommitFuture {
    receiver: oneshot::Receiver<Result<(), Error>>,
}

impl Future for CommitFuture {
    type Output = Result<(), Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.receiver).poll(cx).map(|outcome| {
            outcome.unwrap_or_else(|_| {
                Err(Error::ConsumerStopped(
                    "the driver stopped before the commit ended".into(),
                ))
            })
        })
    }
}

#[cfg(test)]
mod tests;
