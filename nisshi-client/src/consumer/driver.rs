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

//! The driver of a consumer: the task that sends the requests of its [`ClassicConsumer`] and
//! passes on their outcomes, also while the application does not poll, so that heartbeats keep
//! flowing.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem,
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nisshi_sans_io::{
    ApiKey as _, FindCoordinatorRequest, OffsetCommitRequest, OffsetFetchRequest,
    consumer::{
        classic::{
            ClassicConsumer, CommitHandle, CommittedHandle, ConsumerEvent, OffsetAndMetadata,
        },
        member::Partition,
        request::{OutboundRequest, RequestFailure, RequestId},
    },
};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use super::{
    RebalanceListener,
    connection::{ConnectionKey, ConnectionSettings, IsAbandoned, Job, NodeConnection, Outcome},
};
use crate::Error;

/// The outcomes that wait for the driver. Each connection waits for room before it reports
/// an outcome, and the driver takes every outcome as it comes.
const OUTCOME_CAPACITY: usize = 64;

/// The most connections that a consumer keeps open. A Metadata response can name any number
/// of brokers, so the driver closes the least recently used idle connection to open another,
/// and fails a request when every connection is busy.
const MAX_CONNECTIONS: usize = 128;

/// The most requests that the driver takes from the consumer in one step. With a request
/// timeout and a retry backoff of zero, the consumer can raise requests at one instant without
/// end, so the driver takes a batch, sends it, and then serves cancellation, outcomes and
/// timers before it takes the next.
const MAX_BATCH: usize = 64;

/// The shortest time that the driver sleeps for. A deadline that the consumer reports at or
/// before the time of its last step would otherwise make the driver spin.
const MIN_SLEEP: Duration = Duration::from_millis(1);

/// The most requests that wait in the backlog of one connection. The driver drops a request
/// once its deadline passes or the consumer stops waiting for it, which bounds the backlog by
/// the requests that the consumer still waits for. While the backlog is full, the driver
/// refuses each further request to the connection as a disconnection, rather than take more
/// memory for it, and the consumer handles that as a lost connection: for the coordinator's
/// connection, it forgets the coordinator and fails the requests to it.
const MAX_BACKLOG: usize = 1024;

/// The id of the next rebalance event of any consumer in the process, so that the
/// [`Rebalance`](super::Rebalance) of one consumer never completes an event of another.
static NEXT_REBALANCE: AtomicU64 = AtomicU64::new(0);

/// The committed offsets of each partition, as `committed` returns them.
pub(super) type CommittedOffsets = BTreeMap<Partition, Option<OffsetAndMetadata>>;

/// The state that the driver and the application share.
#[derive(Debug)]
pub(super) struct Shared {
    state: Mutex<State>,
    /// Wakes the driver after the application changed the consumer.
    driver_wake: Notify,
    /// Wakes every waiting call of the application after the driver changed the consumer.
    pub(super) changes: Changes,
    /// Cancelled when the driver stops, for any reason.
    pub(super) stopped: CancellationToken,
}

/// A rebalance event that the application has not completed, with its id and the listener
/// that hears of it.
#[derive(Debug)]
pub(super) struct Queued {
    pub(super) id: u64,
    pub(super) event: ConsumerEvent,
    pub(super) listener: Option<Listener>,
}

/// A rebalance listener, shared between the consumer and its queued events.
#[derive(Clone)]
pub(super) struct Listener(pub(super) Arc<dyn RebalanceListener>);

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Listener")
    }
}

/// The consumer, and the outcomes and events that the application waits for.
#[derive(Debug)]
pub(super) struct State {
    pub(super) consumer: ClassicConsumer,
    commits: BTreeMap<CommitHandle, oneshot::Sender<Result<(), Error>>>,
    lookups: BTreeMap<CommittedHandle, oneshot::Sender<Result<CommittedOffsets, Error>>>,
    /// The rebalance events that the application has not completed yet. The first stays at the
    /// front until the application completes it, so that a listener that the application
    /// drops runs again.
    pub(super) rebalance: VecDeque<Queued>,
    /// The listener of the subscription, which each rebalance event takes when the consumer
    /// raises it, as Kafka calls the listener that is installed when the rebalance happens.
    pub(super) listener: Option<Listener>,
    /// Set when the application ended the subscription while an auto-commit holds back its
    /// revocation event. The listener then stays until the event takes it, so that the
    /// listener of the subscription that ends hears of the partitions that it gives up.
    pub(super) listener_ends: bool,
    /// The requests that the driver queued on a connection, and whose outcome has not come
    /// back. The driver adds each request that it queues, and subtracts each outcome.
    pub(super) in_flight: usize,
    /// The requests that the consumer stopped waiting for, which the driver or a connection
    /// still holds. A connection drops each of them unsent, and the driver forgets each one
    /// when its outcome comes back.
    abandoned: BTreeSet<RequestId>,
    /// The refused TLS handshake or login of each connection, with when it was last refused.
    /// Calls of the application fail with it, as Kafka's `maybeThrowAuthFailure` throws, until
    /// a request on the connection succeeds, or `refusal_lifetime` passes without another
    /// refusal, because the consumer no longer sends to the connection.
    refusals: BTreeMap<ConnectionKey, (Error, Instant)>,
    /// How long a refusal concerns the application without another refusal of its connection:
    /// longer than the consumer waits between two attempts at a connection that it still sends
    /// to, its longest backoff and setup budget, so a refusal of a broker that the consumer
    /// still wants stays, and one of a former partition leader ends.
    refusal_lifetime: Duration,
    /// The failure of the last request for the group's coordinator, or to it, when its broker
    /// supports no version of the request that the client sends, with when it failed. Waiting
    /// commits and lookups fail with it, as Kafka's `ensureCoordinatorReady` throws a
    /// non-retriable failure to the caller, until a request to the coordinator succeeds, or
    /// the refusal lifetime passes without another such failure.
    group_failure: Option<(Error, Instant)>,
    /// A failure that the next poll raises once.
    pub(super) deferred: Option<Error>,
    /// Why the driver stopped, when it stopped on its own.
    pub(super) stop_reason: Option<String>,
}

impl State {
    /// Registers `sender` for the outcome of the commit `handle`.
    pub(super) fn wait_for_commit(
        &mut self,
        handle: CommitHandle,
        sender: oneshot::Sender<Result<(), Error>>,
    ) {
        _ = self.commits.insert(handle, sender);
    }

    /// Registers `sender` for the outcome of the lookup `handle`.
    pub(super) fn wait_for_lookup(
        &mut self,
        handle: CommittedHandle,
        sender: oneshot::Sender<Result<CommittedOffsets, Error>>,
    ) {
        _ = self.lookups.insert(handle, sender);
    }

    /// Returns the refusal of a connection, when one refused its TLS handshake or login within
    /// the refusal lifetime.
    pub(super) fn refusal(&self) -> Option<Error> {
        self.refusal_where(|_| true)
    }

    /// Returns the failure that a commit or a lookup of committed offsets fails with: a
    /// refusal of the coordinator's connection or of the bootstrap brokers, which find the
    /// coordinator, or a coordinator that supports no version of its requests. A refusal of
    /// another broker, such as a former partition leader, does not concern them.
    pub(super) fn group_failure(&self) -> Option<Error> {
        self.refusal_where(|key| {
            matches!(
                key,
                ConnectionKey::Bootstrap | ConnectionKey::Coordinator { .. }
            )
        })
        .or_else(|| {
            let now = Instant::now();
            self.group_failure
                .as_ref()
                .filter(|(_, failed_at)| now.duration_since(*failed_at) < self.refusal_lifetime)
                .map(|(error, _)| error.clone())
        })
    }

    fn refusal_where(&self, concerns: impl Fn(&ConnectionKey) -> bool) -> Option<Error> {
        let now = Instant::now();
        self.refusals
            .iter()
            .find(|(key, (_, refused_at))| {
                concerns(key) && now.duration_since(*refused_at) < self.refusal_lifetime
            })
            .map(|(_, (error, _))| error.clone())
    }

    /// Passes each event of the consumer on: the outcome of a commit or a lookup to whoever
    /// waits for it, and a rebalance event to the queue of the application. Returns whether
    /// the consumer raised an event.
    pub(super) fn route_events(&mut self) -> bool {
        while let Some(id) = self.consumer.next_abandoned() {
            _ = self.abandoned.insert(id);
        }

        let mut routed = false;
        while let Some(event) = self.consumer.next_event() {
            routed = true;
            match event {
                ConsumerEvent::CommitCompleted { handle, result, .. } => {
                    let result = result.map_err(Error::from);
                    match self.commits.remove(&handle) {
                        Some(sender) => {
                            if let Err(Err(error)) = sender.send(result) {
                                warn!(%handle, %error, "commit failed");
                            }
                        }
                        None => {
                            if let Err(error) = result {
                                warn!(%handle, %error, "commit failed");
                            }
                        }
                    }
                }
                ConsumerEvent::Committed { handle, result } => {
                    if let Some(sender) = self.lookups.remove(&handle) {
                        _ = sender.send(result.map_err(Error::from));
                    }
                }
                event => self.queue_rebalance(event),
            }
        }
        routed
    }

    /// Queues the rebalance event `event` for the application, with the listener installed
    /// now, under an id that no other event of the process has.
    fn queue_rebalance(&mut self, event: ConsumerEvent) {
        let revokes = matches!(
            event,
            ConsumerEvent::PartitionsRevoked(_) | ConsumerEvent::PartitionsLost(_)
        );
        self.rebalance.push_back(Queued {
            id: NEXT_REBALANCE.fetch_add(1, Ordering::Relaxed),
            event,
            listener: self.listener.clone(),
        });
        if revokes && self.listener_ends {
            self.listener = None;
            self.listener_ends = false;
        }
    }

    /// Ends the listener of a subscription that the application gave up: at once, or, while an
    /// auto-commit holds back the revocation event, when the event takes the listener.
    pub(super) fn end_listener(&mut self) {
        _ = self.route_events();
        let revocation_queued = self.rebalance.iter().any(|queued| {
            matches!(
                queued.event,
                ConsumerEvent::PartitionsRevoked(_) | ConsumerEvent::PartitionsLost(_)
            )
        });
        if self.consumer.is_revoking() && !revocation_queued {
            self.listener_ends = true;
        } else {
            self.listener = None;
            self.listener_ends = false;
        }
    }

    fn record(
        &mut self,
        key: &ConnectionKey,
        succeeded: bool,
        failure: Option<Error>,
        now: Instant,
    ) {
        match failure {
            Some(error @ Error::UnsupportedVersion { .. })
                if matches!(
                    key,
                    ConnectionKey::Bootstrap | ConnectionKey::Coordinator { .. }
                ) && is_group_request(&error) =>
            {
                self.group_failure = Some((error.clone(), now));
                self.deferred = Some(error);
            }
            Some(error @ (Error::ResponseTooLarge { .. } | Error::UnsupportedVersion { .. })) => {
                self.deferred = Some(error)
            }
            Some(error) => _ = self.refusals.insert(key.clone(), (error, now)),
            None if succeeded => {
                _ = self.refusals.remove(key);
                if matches!(key, ConnectionKey::Coordinator { .. }) {
                    self.group_failure = None;
                }
            }
            None => {}
        }
    }

    /// Returns whether the consumer stopped waiting for the request `id`, so that no connection
    /// sends it.
    fn is_abandoned(&self, id: RequestId) -> bool {
        self.abandoned.contains(&id)
    }

    /// Forgets each refusal older than the refusal lifetime: the consumer no longer sends to
    /// its connection, such as a former partition leader.
    fn retire_refusals(&mut self, now: Instant) {
        let lifetime = self.refusal_lifetime;
        self.refusals.retain(|key, (_, refused_at)| {
            let kept = now.duration_since(*refused_at) < lifetime;
            if !kept {
                debug!(
                    ?key,
                    "forgetting the refusal of a connection that the consumer no longer uses"
                );
            }
            kept
        });
    }
}

/// The changes that the driver makes to the consumer, counted, so that each waiting call of
/// the application wakes for the next one, whether it waits in a task or on a thread.
#[derive(Debug)]
pub(super) struct Changes {
    count: Mutex<u64>,
    changed: Condvar,
    watch: watch::Sender<u64>,
}

impl Changes {
    fn new() -> Self {
        Self {
            count: Mutex::new(0),
            changed: Condvar::new(),
            watch: watch::Sender::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, u64> {
        self.count.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn notify(&self) {
        let mut count = self.lock();
        *count = count.wrapping_add(1);
        _ = self.watch.send_replace(*count);
        self.changed.notify_all();
    }

    /// Returns the count of changes so far. A caller reads it before it reads the state, and
    /// then waits for a count above it.
    pub(super) fn seen(&self) -> u64 {
        *self.lock()
    }

    /// Waits in a task until a change after `seen`.
    pub(super) async fn changed_after(&self, seen: u64) {
        let mut receiver = self.watch.subscribe();
        _ = receiver.wait_for(|count| *count != seen).await;
    }

    /// Blocks the thread until a change after `seen`, or for at most `timeout`.
    pub(super) fn wait_blocking(&self, seen: u64, timeout: Duration) {
        let count = self.lock();
        _ = self
            .changed
            .wait_timeout_while(count, timeout, |count| *count == seen)
            .unwrap_or_else(PoisonError::into_inner);
    }
}

impl Shared {
    pub(super) fn new(consumer: ClassicConsumer, refusal_lifetime: Duration) -> Self {
        Self {
            state: Mutex::new(State {
                consumer,
                commits: BTreeMap::new(),
                lookups: BTreeMap::new(),
                rebalance: VecDeque::new(),
                listener: None,
                listener_ends: false,
                in_flight: 0,
                abandoned: BTreeSet::new(),
                refusals: BTreeMap::new(),
                group_failure: None,
                refusal_lifetime,
                deferred: None,
                stop_reason: None,
            }),
            driver_wake: Notify::new(),
            changes: Changes::new(),
            stopped: CancellationToken::new(),
        }
    }

    /// Runs `f` on the state for the application, passes on the events that it raised, and
    /// wakes the driver, which sends the requests that `f` caused.
    pub(super) fn call<R>(&self, f: impl FnOnce(&mut State) -> R) -> Result<R, Error> {
        let result = self.update(f)?;
        self.driver_wake.notify_one();
        Ok(result)
    }

    /// Runs `f` on the state, and passes on the events that it raised. When `f` raised one,
    /// the calls that wait for the consumer look again, also those on other threads.
    pub(super) fn update<R>(&self, f: impl FnOnce(&mut State) -> R) -> Result<R, Error> {
        let mut state = self.state.lock().map_err(|_| Error::Poison)?;
        let result = f(&mut state);
        let routed = state.route_events();
        drop(state);
        if routed {
            self.changes.notify();
        }
        Ok(result)
    }

    /// Fails each waiting commit and lookup: the driver has stopped, so none of them ends.
    /// Keeps `reason` for the calls that ask why.
    fn abandon_waiters(&self, reason: String) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.commits.clear();
        state.lookups.clear();
        _ = state.stop_reason.get_or_insert(reason);
    }
}

/// Marks the driver as stopped when the driver's task ends, also when it panics or is
/// aborted, or when its runtime drops it before it first runs, so that no caller waits for it.
/// The consumer makes it before it spawns the driver, and moves it into the driver's future.
pub(super) struct StoppedGuard(pub(super) Arc<Shared>);

impl Drop for StoppedGuard {
    fn drop(&mut self) {
        let reason = if std::thread::panicking() {
            "the driver panicked"
        } else {
            "the driver stopped"
        };
        self.0.abandon_waiters(reason.into());
        self.0.stopped.cancel();
        self.0.changes.notify();
    }
}

/// The open connections of a consumer, by the connection that a request goes on.
struct Connections {
    settings: ConnectionSettings,
    outcomes: mpsc::Sender<Outcome<RequestId>>,
    is_abandoned: IsAbandoned<RequestId>,
    open: BTreeMap<ConnectionKey, Entry>,
}

/// The requests that leave the backlogs of the connections without being sent.
#[derive(Debug, Default)]
struct Flushed {
    /// The requests whose connection has stopped.
    stopped: Vec<RequestId>,
    /// The requests whose deadline passed, or that the consumer stopped waiting for, while
    /// they waited in a backlog.
    dropped: Vec<RequestId>,
}

struct Entry {
    connection: NodeConnection<RequestId>,
    /// The requests that the connection's queue had no room for, in order. The driver moves
    /// them to the queue as the connection reports outcomes. The consumer bounds them, because
    /// it has a bounded number of requests that wait for an outcome.
    backlog: VecDeque<Job<RequestId>>,
    in_flight: usize,
    last_used: Instant,
}

impl Entry {
    /// Drops each request of the backlog whose deadline has passed at `now`, or that the
    /// consumer stopped waiting for, and moves the rest to the connection's queue while it has
    /// room.
    fn flush(&mut self, now: Instant, is_abandoned: &IsAbandoned<RequestId>) -> Flushed {
        let mut flushed = Flushed::default();
        self.backlog.retain(|job| {
            let kept = now < job.deadline && !is_abandoned(&job.id);
            if !kept {
                flushed.dropped.push(job.id);
            }
            kept
        });

        while let Some(job) = self.backlog.pop_front() {
            match self.connection.try_send(job).map_err(|error| *error) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(job)) => {
                    self.backlog.push_front(job);
                    break;
                }
                Err(mpsc::error::TrySendError::Closed(job)) => flushed.stopped.push(job.id),
            }
        }
        self.in_flight = self
            .in_flight
            .saturating_sub(flushed.stopped.len() + flushed.dropped.len());
        flushed
    }
}

impl Connections {
    /// Adds `request` to the backlog of its connection, and opens the connection first when it
    /// isn't open. Returns the request's id when no connection can take it, or the backlog of
    /// its connection is full.
    fn dispatch(&mut self, request: OutboundRequest, now: Instant) -> Result<(), RequestId> {
        let id = request.id;
        let Some(key) = ConnectionKey::of(&request.destination) else {
            warn!(?request.destination, "the client can't reach this destination");
            return Err(id);
        };

        if !self.open.contains_key(&key) && !self.make_room() {
            warn!(?key, MAX_CONNECTIONS, "every connection is busy");
            return Err(id);
        }

        let entry = self.open.entry(key.clone()).or_insert_with(|| Entry {
            connection: NodeConnection::spawn(
                key.clone(),
                &self.settings,
                self.outcomes.clone(),
                Arc::clone(&self.is_abandoned),
            ),
            backlog: VecDeque::new(),
            in_flight: 0,
            last_used: now,
        });

        if entry.backlog.len() >= MAX_BACKLOG {
            warn!(?key, MAX_BACKLOG, "the backlog of the connection is full");
            return Err(id);
        }

        let job = Job {
            id,
            body: request.body,
            deadline: later(now, request.timeout),
            max_version: request.max_version,
        };

        // The driver moves the job to the connection's queue when it flushes the backlogs.
        entry.in_flight += 1;
        entry.last_used = now;
        entry.backlog.push_back(job);
        Ok(())
    }

    /// Flushes the backlog of each connection at `now`.
    fn flush(&mut self, now: Instant) -> Flushed {
        let mut flushed = Flushed::default();
        for entry in self.open.values_mut() {
            let Flushed { stopped, dropped } = entry.flush(now, &self.is_abandoned);
            flushed.stopped.extend(stopped);
            flushed.dropped.extend(dropped);
        }
        flushed
    }

    /// Closes the least recently used idle connection when the consumer has the most
    /// connections it keeps. Returns whether a new connection fits.
    fn make_room(&mut self) -> bool {
        if self.open.len() < MAX_CONNECTIONS {
            return true;
        }

        let idle = self
            .open
            .iter()
            .filter(|(_, entry)| entry.in_flight == 0)
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(key, _)| key.clone());

        idle.and_then(|key| self.open.remove(&key)).is_some()
    }

    /// Forgets each connection whose task stopped. The task reported its requests as it
    /// stopped.
    fn reap(&mut self) {
        self.open.retain(|_, entry| !entry.connection.is_finished());
    }

    fn completed(&mut self, key: &ConnectionKey) {
        if let Some(entry) = self.open.get_mut(key) {
            entry.in_flight = entry.in_flight.saturating_sub(1);
        }
    }
}

/// Drives the consumer of `shared` until `cancel` is cancelled: sends each request of the
/// consumer on its connection, passes each outcome back, and wakes the consumer at its next
/// deadline.
///
/// Returns an error when the driver stops before `cancel`, which only a poisoned mutex does:
/// a panic of a call that held it.
pub(super) async fn run(
    stopped_guard: StoppedGuard,
    settings: ConnectionSettings,
    cancel: CancellationToken,
) -> Result<(), Error> {
    let shared = Arc::clone(&stopped_guard.0);
    let _stopped = stopped_guard;
    let (outcome_sender, mut outcomes) = mpsc::channel(OUTCOME_CAPACITY);
    let mut connections = Connections {
        settings,
        outcomes: outcome_sender,
        is_abandoned: is_abandoned(Arc::downgrade(&shared)),
        open: BTreeMap::new(),
    };

    let mut deadline_passed = false;
    let stopped = loop {
        let now = Instant::now();
        connections.reap();

        // The driver counts the requests in flight under the lock that takes them from the
        // consumer, so that `close` never sees a closed consumer with a request that the driver
        // has taken and not yet counted, such as the member's LeaveGroup request.
        let step = shared.update(|state| {
            let requests = take_requests(&mut state.consumer, now.into_std());
            state.in_flight += requests.len();
            (requests, state.consumer.next_deadline())
        });
        let (requests, deadline) = match step {
            Ok(step) => step,
            Err(error) => break Err(error),
        };
        // The update wakes the calls that wait for the consumer when the step raised an event,
        // such as a revocation that an expired commit released. A step at a deadline can also
        // fail a request without an event, so the calls look again after it too. The driver
        // does not wake them after every step, because an idle poll would then wake the driver
        // again at once, and both would spin.
        if mem::take(&mut deadline_passed) {
            shared.changes.notify();
        }
        let full_batch = requests.len() == MAX_BATCH;

        let mut refused = BTreeSet::new();
        for request in requests {
            if let Err(id) = connections.dispatch(request, now) {
                _ = refused.insert(id);
            }
        }
        let Flushed { stopped, dropped } = connections.flush(now);
        refused.extend(stopped);

        if let Err(error) = shared.update(|state| {
            state.in_flight = state
                .in_flight
                .saturating_sub(refused.len() + dropped.len());
            for id in &refused {
                _ = state.abandoned.remove(id);
                state
                    .consumer
                    .on_response(*id, Err(RequestFailure::Disconnected), now.into_std());
            }
            for id in &dropped {
                _ = state.abandoned.remove(id);
                state
                    .consumer
                    .on_response(*id, Err(RequestFailure::TimedOut), now.into_std());
            }
        }) {
            break Err(error);
        }
        if !dropped.is_empty() {
            shared.changes.notify();
        }

        // More requests wait: the driver takes the next batch at once, after it serves
        // cancellation and the outcomes that have arrived. A refusal changed the consumer,
        // which then backs off, so the driver waits for its next deadline instead.
        let deadline = if refused.is_empty() {
            deadline
        } else {
            shared.changes.notify();
            match shared.update(|state| state.consumer.next_deadline()) {
                Ok(deadline) => deadline,
                Err(error) => break Err(error),
            }
        };

        if full_batch {
            shared.changes.notify();
            tokio::task::yield_now().await;
            if cancel.is_cancelled() {
                break Ok(());
            }
            let mut failed = None;
            while let Ok(outcome) = outcomes.try_recv() {
                if let Err(error) = apply(&shared, &mut connections, outcome) {
                    failed = Some(error);
                    break;
                }
            }
            match failed {
                Some(error) => break Err(error),
                None => continue,
            }
        }

        let wake_at = deadline
            .map(Instant::from_std)
            .map(|deadline| deadline.max(now + MIN_SLEEP));

        tokio::select! {
            biased;

            () = cancel.cancelled() => break Ok(()),

            Some(outcome) = outcomes.recv() => {
                if let Err(error) = apply(&shared, &mut connections, outcome) {
                    break Err(error);
                }
            }

            () = shared.driver_wake.notified() => {}

            () = sleep_or_wait(wake_at) => deadline_passed = true,
        }
    };

    match stopped {
        Ok(()) => {
            debug!("consumer driver stopped");
            Ok(())
        }
        Err(error) => {
            error!(%error, "consumer driver stopped: a call panicked while it held the consumer");
            shared.abandon_waiters(format!("the driver stopped: {error}"));
            Err(error)
        }
    }
}

/// Returns the requests that `consumer` has to send at `now`, at most [`MAX_BATCH`].
fn take_requests(consumer: &mut ClassicConsumer, now: std::time::Instant) -> Vec<OutboundRequest> {
    std::iter::from_fn(|| consumer.next_request(now))
        .take(MAX_BATCH)
        .collect()
}

/// Returns whether the consumer of `shared` stopped waiting for a request. A connection asks
/// while it runs, so the check holds the shared state only weakly, and treats a request of a
/// consumer that is gone, or whose mutex is poisoned, as abandoned.
fn is_abandoned(shared: Weak<Shared>) -> IsAbandoned<RequestId> {
    Arc::new(move |id| {
        shared.upgrade().is_none_or(|shared| {
            shared
                .state
                .lock()
                .map_or(true, |state| state.is_abandoned(*id))
        })
    })
}

/// Passes `outcome` back to the consumer, and wakes the waiting calls of the application.
fn apply(
    shared: &Shared,
    connections: &mut Connections,
    outcome: Outcome<RequestId>,
) -> Result<(), Error> {
    let now = Instant::now();
    connections.completed(&outcome.key);
    let succeeded = outcome.response.is_ok();

    shared.update(|state| {
        state.in_flight = state.in_flight.saturating_sub(1);
        _ = state.abandoned.remove(&outcome.id);
        state.record(&outcome.key, succeeded, outcome.failure, now);
        state.retire_refusals(now);
        state
            .consumer
            .on_response(outcome.id, outcome.response, now.into_std());
    })?;
    shared.changes.notify();
    Ok(())
}

/// Returns whether `error` refuses a request that a commit or a lookup of committed offsets
/// needs: the lookup of the coordinator, or the request to it.
fn is_group_request(error: &Error) -> bool {
    matches!(
        error,
        Error::UnsupportedVersion { api_key, .. }
            if [
                FindCoordinatorRequest::KEY,
                OffsetCommitRequest::KEY,
                OffsetFetchRequest::KEY,
            ]
            .contains(api_key)
    )
}

/// Returns `duration` after `now`, or a year after `now` when that is later than an `Instant`
/// holds.
pub(super) fn later(now: Instant, duration: Duration) -> Instant {
    now.checked_add(duration)
        .unwrap_or_else(|| now + Duration::from_secs(365 * 24 * 60 * 60))
}

/// Sleeps until `wake_at`, or forever for `None`.
async fn sleep_or_wait(wake_at: Option<Instant>) {
    match wake_at {
        Some(wake_at) => sleep_until(wake_at).await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod tests;
