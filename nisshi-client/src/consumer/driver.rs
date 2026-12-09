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
    sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use nisshi_sans_io::consumer::{
    classic::{ClassicConsumer, CommitHandle, CommittedHandle, ConsumerEvent, OffsetAndMetadata},
    member::Partition,
    request::{OutboundRequest, RequestFailure, RequestId},
};
use tokio::{
    sync::{Notify, mpsc, oneshot, watch},
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use super::connection::{ConnectionKey, ConnectionSettings, Job, NodeConnection, Outcome};
use crate::Error;

/// The outcomes that wait for the driver. Each connection waits for room before it reports
/// an outcome, and the driver takes every outcome as it comes.
const OUTCOME_CAPACITY: usize = 64;

/// The most connections that a consumer keeps open. A Metadata response can name any number
/// of brokers, so the driver closes the least recently used idle connection to open another,
/// and fails a request when every connection is busy.
const MAX_CONNECTIONS: usize = 128;

/// The shortest time that the driver sleeps for. A deadline that the consumer reports at or
/// before the time of its last step would otherwise make the driver spin.
const MIN_SLEEP: Duration = Duration::from_millis(1);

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

/// The consumer, and the outcomes and events that the application waits for.
#[derive(Debug)]
pub(super) struct State {
    pub(super) consumer: ClassicConsumer,
    commits: BTreeMap<CommitHandle, oneshot::Sender<Result<(), Error>>>,
    lookups: BTreeMap<CommittedHandle, oneshot::Sender<Result<CommittedOffsets, Error>>>,
    /// The rebalance events that the application has not completed yet. The first stays at the
    /// front until the application completes it, so that a listener that the application
    /// drops runs again.
    pub(super) rebalance: VecDeque<ConsumerEvent>,
    /// The requests that the driver queued on a connection, and whose outcome has not come
    /// back. The driver adds each request that it queues, and subtracts each outcome.
    pub(super) in_flight: usize,
    /// The refused TLS handshake or login of each connection, until a request on the
    /// connection succeeds. Calls of the application fail with it, as Kafka's
    /// `maybeThrowAuthFailure` throws.
    refusals: BTreeMap<ConnectionKey, Error>,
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

    /// Returns the refusal of a connection, when one refused its TLS handshake or login.
    pub(super) fn refusal(&self) -> Option<Error> {
        self.refusals.values().next().cloned()
    }

    /// Passes each event of the consumer on: the outcome of a commit or a lookup to whoever
    /// waits for it, and a rebalance event to the queue of the application.
    fn route_events(&mut self) {
        while let Some(event) = self.consumer.next_event() {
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
                event => self.rebalance.push_back(event),
            }
        }
    }

    fn record(&mut self, key: &ConnectionKey, succeeded: bool, failure: Option<Error>) {
        match failure {
            Some(error @ Error::ResponseTooLarge { .. }) => self.deferred = Some(error),
            Some(error) => _ = self.refusals.insert(key.clone(), error),
            None if succeeded => _ = self.refusals.remove(key),
            None => {}
        }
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
    pub(super) fn new(consumer: ClassicConsumer) -> Self {
        Self {
            state: Mutex::new(State {
                consumer,
                commits: BTreeMap::new(),
                lookups: BTreeMap::new(),
                rebalance: VecDeque::new(),
                in_flight: 0,
                refusals: BTreeMap::new(),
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

    /// Runs `f` on the state, and passes on the events that it raised.
    pub(super) fn update<R>(&self, f: impl FnOnce(&mut State) -> R) -> Result<R, Error> {
        let mut state = self.state.lock().map_err(|_| Error::Poison)?;
        let result = f(&mut state);
        state.route_events();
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
/// aborted, so that no caller waits for it.
struct StoppedGuard(Arc<Shared>);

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
    open: BTreeMap<ConnectionKey, Entry>,
}

struct Entry {
    connection: NodeConnection<RequestId>,
    in_flight: usize,
    last_used: Instant,
}

impl Connections {
    /// Queues `request` on its connection, and opens the connection first when it isn't open.
    /// Returns the request's id when no connection can take it.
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
            connection: NodeConnection::spawn(key, &self.settings, self.outcomes.clone()),
            in_flight: 0,
            last_used: now,
        });

        let job = Job {
            id,
            body: request.body,
            deadline: later(now, request.timeout),
            max_version: request.max_version,
        };

        entry.connection.try_send(job).map(|()| {
            entry.in_flight += 1;
            entry.last_used = now;
        })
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
    shared: Arc<Shared>,
    settings: ConnectionSettings,
    cancel: CancellationToken,
) -> Result<(), Error> {
    let _stopped = StoppedGuard(Arc::clone(&shared));
    let (outcome_sender, mut outcomes) = mpsc::channel(OUTCOME_CAPACITY);
    let mut connections = Connections {
        settings,
        outcomes: outcome_sender,
        open: BTreeMap::new(),
    };

    let stopped = loop {
        let now = Instant::now();
        connections.reap();

        let step = shared.update(|state| {
            let requests = std::iter::from_fn(|| state.consumer.next_request(now.into_std()))
                .collect::<Vec<_>>();
            (requests, state.consumer.next_deadline())
        });
        let (requests, deadline) = match step {
            Ok(step) => step,
            Err(error) => break Err(error),
        };

        let mut dispatched = 0;
        let mut refused = BTreeSet::new();
        for request in requests {
            match connections.dispatch(request, now) {
                Ok(()) => dispatched += 1,
                Err(id) => _ = refused.insert(id),
            }
        }

        if let Err(error) = shared.update(|state| {
            state.in_flight += dispatched;
            for id in &refused {
                state
                    .consumer
                    .on_response(*id, Err(RequestFailure::Disconnected), now.into_std());
            }
        }) {
            break Err(error);
        }

        if !refused.is_empty() {
            shared.changes.notify();
            continue;
        }

        let wake_at = deadline
            .map(Instant::from_std)
            .map(|deadline| deadline.max(now + MIN_SLEEP));

        tokio::select! {
            biased;

            () = cancel.cancelled() => break Ok(()),

            Some(outcome) = outcomes.recv() => {
                connections.completed(&outcome.key);
                let applied = shared.update(|state| {
                    state.in_flight = state.in_flight.saturating_sub(1);
                    state.record(&outcome.key, outcome.response.is_ok(), outcome.failure);
                    state
                        .consumer
                        .on_response(outcome.id, outcome.response, Instant::now().into_std());
                });
                if let Err(error) = applied {
                    break Err(error);
                }
                shared.changes.notify();
            }

            () = shared.driver_wake.notified() => {}

            () = sleep_or_wait(wake_at) => shared.changes.notify(),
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
