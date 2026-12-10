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

//! The connection of a consumer to one broker: a task that sends the requests to that broker in
//! order, one at a time, on one connection, and reports each outcome.
//!
//! The task sends the next request after the response to the last one, where Kafka's client
//! sends up to five before the first response. Both brokers read the next request on a
//! connection only after they answered the last one ([`SocketServer`] mutes the channel), so a
//! request behind a JoinGroup that the coordinator holds waits as long either way.
//!
//! [`SocketServer`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/network/SocketServer.scala#L1164-L1165

use std::{collections::BTreeMap, fmt, ops::RangeInclusive, sync::Arc, time::Duration};

use bytes::Bytes;

use deadpool::managed::Manager as _;
use nisshi_sans_io::{
    ApiKey as _, ApiVersionsRequest, ApiVersionsResponse, Body, ErrorCode, Frame, Header,
    RootMessageMeta,
    consumer::request::{Destination, RequestFailure},
};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, timeout, timeout_at},
};
use tracing::{Instrument as _, debug, error, warn};
use url::Url;

use crate::{
    BytesConnectionService, Connection, ConnectionManager, Error, FailureKind,
    PRE_AUTHENTICATION_RESPONSE_BYTES, Security,
};

/// The requests that wait in the queue of one connection. The driver keeps any more in a
/// backlog of the connection, and moves them to the queue as it empties, so a burst of
/// requests, such as asynchronous commits released together, waits rather than fails.
const JOB_CAPACITY: usize = 32;

/// The connection that a request goes on: Kafka's client keeps the connection to a group's
/// coordinator apart from the connection to the same broker as a partition leader, so that a
/// long fetch does not hold back a heartbeat.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(super) enum ConnectionKey {
    /// A bootstrap broker, for a request that any broker answers.
    Bootstrap,
    Coordinator {
        node_id: i32,
        host: String,
        port: u16,
    },
    Broker {
        node_id: i32,
        host: String,
        port: u16,
    },
}

impl ConnectionKey {
    /// Returns the connection of a request to `destination`, or `None` for a destination that
    /// the client can't reach, such as a coordinator whose port is not a TCP port.
    pub(super) fn of(destination: &Destination) -> Option<Self> {
        match destination {
            Destination::AnyBroker => Some(Self::Bootstrap),
            Destination::Coordinator(coordinator) => {
                u16::try_from(coordinator.port)
                    .ok()
                    .map(|port| Self::Coordinator {
                        node_id: coordinator.node_id,
                        host: coordinator.host.clone(),
                        port,
                    })
            }
            Destination::Broker {
                node_id,
                host,
                port,
            } => Some(Self::Broker {
                node_id: *node_id,
                host: host.clone(),
                port: *port,
            }),
            _ => None,
        }
    }

    /// Returns the addresses that the connection tries in turn: the bootstrap brokers, or the
    /// one broker that a response named.
    fn targets(&self, bootstrap: &[Url]) -> Vec<Url> {
        match self {
            Self::Bootstrap => bootstrap.to_vec(),
            Self::Coordinator { host, port, .. } | Self::Broker { host, port, .. } => {
                // A URL writes an IPv6 address in brackets.
                let host = if host.contains(':') && !host.starts_with('[') {
                    format!("[{host}]")
                } else {
                    host.clone()
                };

                Url::parse(&format!("tcp://{host}:{port}"))
                    .inspect_err(|error| warn!(host, port, %error, "broker address is not a URL"))
                    .into_iter()
                    .collect()
            }
        }
    }
}

/// What every connection of a consumer shares.
#[derive(Clone, Debug)]
pub(super) struct ConnectionSettings {
    pub(super) bootstrap: Vec<Url>,
    pub(super) client_id: String,
    /// The security of every connection, also of a connection to a broker that a response
    /// named, as Kafka's client uses one channel builder for every broker.
    pub(super) security: Security,
    /// The largest response frame that the consumer reads after a connection has logged in,
    /// in bytes.
    pub(super) max_response_bytes: usize,
    /// `socket.connection.setup.timeout.ms`: how long the first attempt to open a connection,
    /// log in and ask for the API versions may take.
    pub(super) setup_timeout: Duration,
    /// `socket.connection.setup.timeout.max.ms`: the longest that an attempt may take, after
    /// the budget doubles with each failed attempt.
    pub(super) setup_timeout_max: Duration,
}

/// A request for a connection to send, with the id `id` that its outcome carries.
#[derive(Debug)]
pub(super) struct Job<I> {
    pub(super) id: I,
    pub(super) body: Body,
    pub(super) deadline: Instant,
    pub(super) max_version: Option<i16>,
}

/// The outcome of the request `id` on the connection `key`.
#[derive(Debug)]
pub(super) struct Outcome<I> {
    pub(super) key: ConnectionKey,
    pub(super) id: I,
    pub(super) response: Result<Body, RequestFailure>,
    /// The failure behind a failed request that the application must hear of, as Kafka's
    /// consumer throws it: a refused TLS handshake or login, or a response that the consumer
    /// does not read.
    pub(super) failure: Option<Error>,
}

/// Returns whether the consumer has stopped waiting for a request, so that the connection
/// drops it unsent.
pub(super) type IsAbandoned<I> = Arc<dyn Fn(&I) -> bool + Send + Sync>;

/// The task of one connection, and the queue of its requests. Dropping it stops the task.
#[derive(Debug)]
pub(super) struct NodeConnection<I> {
    jobs: mpsc::Sender<Job<I>>,
    task: JoinHandle<()>,
}

impl<I> NodeConnection<I>
where
    I: fmt::Display + Send + Sync + 'static,
{
    pub(super) fn spawn(
        key: ConnectionKey,
        settings: &ConnectionSettings,
        outcomes: mpsc::Sender<Outcome<I>>,
        is_abandoned: IsAbandoned<I>,
    ) -> Self {
        let (jobs, receiver) = mpsc::channel(JOB_CAPACITY);
        let worker = Worker {
            targets: key.targets(&settings.bootstrap),
            client_id: settings.client_id.clone(),
            security: settings.security.clone(),
            max_response_bytes: settings.max_response_bytes,
            setup_timeout: settings.setup_timeout,
            setup_timeout_max: settings.setup_timeout_max,
            setup_failures: 0,
            session: None,
            next_target: 0,
            refused: None,
        };
        let queue = Queue {
            key,
            jobs: receiver,
            outcomes,
            current: None,
            is_abandoned,
        };
        let task = tokio::spawn(worker.run(queue).in_current_span());
        Self { jobs, task }
    }

    /// Queues `job`, or returns it when the queue is full or the task has stopped.
    pub(super) fn try_send(
        &self,
        job: Job<I>,
    ) -> Result<(), Box<mpsc::error::TrySendError<Job<I>>>> {
        self.jobs.try_send(job).map_err(Box::new)
    }

    pub(super) fn is_finished(&self) -> bool {
        self.task.is_finished()
    }
}

impl<I> Drop for NodeConnection<I> {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// The requests of a connection: those that wait, and the one that the worker sends.
///
/// Dropping the queue, also when the task panics or is aborted, reports each of its requests
/// as [`RequestFailure::Disconnected`], so that the driver does not count them in flight until
/// their timeout.
struct Queue<I> {
    key: ConnectionKey,
    jobs: mpsc::Receiver<Job<I>>,
    outcomes: mpsc::Sender<Outcome<I>>,
    current: Option<I>,
    is_abandoned: IsAbandoned<I>,
}

impl<I> Queue<I> {
    fn disconnected(&self, id: I) -> Outcome<I> {
        Outcome {
            key: self.key.clone(),
            id,
            response: Err(RequestFailure::Disconnected),
            failure: None,
        }
    }
}

impl<I> Drop for Queue<I> {
    fn drop(&mut self) {
        self.jobs.close();
        let current = self.current.take();
        let queued = std::iter::from_fn(|| self.jobs.try_recv().ok().map(|job| job.id));

        for id in current.into_iter().chain(queued).collect::<Vec<_>>() {
            // A full channel loses the outcome, and the consumer then fails the request after
            // its timeout.
            _ = self.outcomes.try_send(self.disconnected(id));
        }
    }
}

/// An open connection to `broker`, and the version range of each API that its broker
/// supports.
struct Session {
    broker: Url,
    /// The index of `broker` among the targets of the connection.
    target: usize,
    connection: Connection,
    versions: BTreeMap<i16, RangeInclusive<i16>>,
}

/// Why a request failed without a response from its broker.
#[derive(Debug, thiserror::Error)]
enum ExchangeError {
    /// No target accepted a connection. Each failed attempt is logged already.
    #[error(transparent)]
    Connect(Error),
    /// The connection to `broker` failed, and the worker drops it.
    #[error("{broker}: {error}")]
    Connection { broker: Box<Url>, error: Error },
    /// The request's deadline passed, or the consumer stopped waiting for the request, before
    /// the worker sent it. The connection stays open, because nothing was sent on it.
    #[error("the request was dropped before it was sent")]
    Unwanted,
    /// The broker, the client and the request's `max_version` allow no common version of the
    /// request's API.
    #[error("no version of API {api_key} that both sides support, at most {max_version:?}")]
    UnsupportedVersion {
        api_key: i16,
        max_version: Option<i16>,
    },
}

struct Worker {
    targets: Vec<Url>,
    client_id: String,
    security: Security,
    max_response_bytes: usize,
    setup_timeout: Duration,
    setup_timeout_max: Duration,
    /// The attempts to open a connection that failed in a row.
    setup_failures: u32,
    session: Option<Session>,
    /// The target that the next connection tries first: the one after the target that the
    /// last attempt tried, so that a target that failed, or hangs, is tried last.
    next_target: usize,
    /// The first refused TLS handshake or login of the current attempt to open a connection.
    /// The worker keeps it outside the attempt, so that a request whose deadline cancels the
    /// attempt, while a later target hangs, still reports the refusal.
    refused: Option<Error>,
}

impl Worker {
    async fn run<I>(mut self, mut queue: Queue<I>)
    where
        I: fmt::Display,
    {
        while let Some(job) = queue.jobs.recv().await {
            let Job {
                id,
                body,
                deadline,
                max_version,
            } = job;
            let drop_unsent = Instant::now() >= deadline || (queue.is_abandoned)(&id);
            queue.current = Some(id);

            // A request fails without being sent when its deadline passed while it waited in the
            // queue, or when the consumer stopped waiting for it, so that a commit that the
            // application has seen fail never reaches the broker. The connection stays open,
            // because nothing was sent on it.
            if drop_unsent {
                debug!(?queue.key, "request dropped before it was sent");
                let Some(id) = queue.current.take() else {
                    break;
                };
                let outcome = Outcome {
                    key: queue.key.clone(),
                    id,
                    response: Err(RequestFailure::TimedOut),
                    failure: None,
                };
                if queue.outcomes.send(outcome).await.is_err() {
                    break;
                }
                continue;
            }

            let is_abandoned = Arc::clone(&queue.is_abandoned);
            let current = &queue.current;
            let still_wanted = || {
                Instant::now() < deadline && current.as_ref().is_some_and(|id| !is_abandoned(id))
            };

            // Kafka's client closes a connection whose request timed out, because a late
            // response would otherwise be read as the answer to the next request.
            let (response, failure) =
                match timeout_at(deadline, self.exchange(body, max_version, still_wanted)).await {
                    Ok(Ok(body)) => (Ok(body), None),
                    Ok(Err(ExchangeError::Unwanted)) => {
                        debug!(?queue.key, "request dropped after the connection was set up");
                        (Err(RequestFailure::TimedOut), None)
                    }
                    Ok(Err(ExchangeError::UnsupportedVersion {
                        api_key,
                        max_version,
                    })) => {
                        // The connection stays open, because nothing was sent on it, and the
                        // application hears of the failure, as Kafka raises
                        // `UnsupportedVersionException` to the caller.
                        warn!(?queue.key, api_key, ?max_version, "no common API version");
                        (
                            Err(RequestFailure::Disconnected),
                            Some(Error::UnsupportedVersion {
                                api_key,
                                max_version,
                            }),
                        )
                    }
                    Ok(Err(ExchangeError::Connect(error))) => {
                        (Err(RequestFailure::Disconnected), surfaced(error))
                    }
                    Ok(Err(ExchangeError::Connection { broker, error })) => {
                        self.session = None;
                        log_failure(&broker, &error);
                        (Err(RequestFailure::Disconnected), surfaced(error))
                    }
                    Err(_elapsed) => {
                        debug!(?queue.key, "request timed out");
                        self.session = None;
                        (Err(RequestFailure::TimedOut), self.refused.take())
                    }
                };

            let Some(id) = queue.current.take() else {
                break;
            };
            let outcome = Outcome {
                key: queue.key.clone(),
                id,
                response,
                failure,
            };
            if queue.outcomes.send(outcome).await.is_err() {
                break;
            }
        }
    }

    /// Sends `body` on the open connection, after it opens one when it has none, and returns
    /// the response. Fails with [`ExchangeError::Unwanted`], without sending anything, when
    /// `still_wanted` no longer holds once the connection is open.
    async fn exchange(
        &mut self,
        body: Body,
        max_version: Option<i16>,
        still_wanted: impl Fn() -> bool,
    ) -> Result<Body, ExchangeError> {
        // A broker closes a connection whose SASL session expired before it reads the next
        // request, so the worker opens a new connection, which logs in, as the pool does.
        if self
            .session
            .as_ref()
            .is_some_and(|session| session.connection.session_expiring())
        {
            debug!("the SASL session of the connection ends, so the worker reconnects");
            self.session = None;
        }

        let session = match &mut self.session {
            Some(session) => session,
            None => {
                let session = self.open().await.map_err(ExchangeError::Connect)?;
                self.session.insert(session)
            }
        };

        // The setup of a connection can outlast the request's deadline or the consumer's wait for
        // it, so the worker checks both again before the write, and a commit that the
        // application has seen fail never reaches the broker.
        if !still_wanted() {
            return Err(ExchangeError::Unwanted);
        }

        let api_key = body.api_key();
        let api_version = request_version(api_key, session.versions.get(&api_key), max_version)
            .ok_or(ExchangeError::UnsupportedVersion {
                api_key,
                max_version,
            })?;

        let response = exchange(
            &mut session.connection,
            &self.client_id,
            api_key,
            api_version,
            body,
            self.max_response_bytes,
        )
        .await
        .map_err(|error| ExchangeError::Connection {
            broker: Box::new(session.broker.clone()),
            error,
        })?;

        // The connection stays with this target once a request on it succeeded. Until then,
        // the next connection tries the next target, so that a broker that answers ApiVersions
        // and then fails every request does not keep the connection.
        self.next_target = session.target;
        Ok(response)
    }

    /// Opens a connection to the first target that accepts one, logged in when the security
    /// asks for it, and asks its broker for the versions of its APIs.
    ///
    /// Each attempt has the setup budget of Kafka's [`ClusterConnectionStates`]: it doubles
    /// with each failed attempt, up to `socket.connection.setup.timeout.max.ms`, without
    /// Kafka's jitter.
    ///
    /// [`ClusterConnectionStates`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/ClusterConnectionStates.java#L377-L380
    ///
    /// When every target fails, returns the first refused TLS handshake or login, which the
    /// application must hear of, rather than a later failure of another kind.
    async fn open(&mut self) -> Result<Session, Error> {
        let mut last_error = Error::Message("no broker address to connect to".into());
        self.refused = None;

        let first = self.next_target;
        for attempt in 0..self.targets.len() {
            let index = first.wrapping_add(attempt) % self.targets.len();
            let Some(broker) = self.targets.get(index).cloned() else {
                continue;
            };

            // The next connection starts after this target, also when this attempt hangs
            // until the request's deadline drops it.
            self.next_target = index.wrapping_add(1);

            let budget = self.setup_budget();
            let attempt = timeout(budget, self.connect(broker.clone(), index, budget))
                .await
                .unwrap_or(Err(Error::Timeout(budget)));

            match attempt {
                Ok(session) => {
                    self.setup_failures = 0;
                    self.refused = None;
                    return Ok(session);
                }
                Err(error) => {
                    self.setup_failures = self.setup_failures.saturating_add(1);
                    log_failure(&broker, &error);
                    if self.refused.is_none() && error.failure_kind() == FailureKind::Refused {
                        self.refused = Some(error.clone());
                    }
                    last_error = error;
                }
            }
        }

        Err(self.refused.take().unwrap_or(last_error))
    }

    /// Returns the budget of the next attempt: `socket.connection.setup.timeout.ms`, doubled
    /// with each failed attempt, and at most `socket.connection.setup.timeout.max.ms`, also
    /// when that is below the initial budget, as Kafka's `ExponentialBackoff` caps it.
    fn setup_budget(&self) -> Duration {
        self.setup_timeout
            .checked_mul(2u32.saturating_pow(self.setup_failures))
            .unwrap_or(Duration::MAX)
            .min(self.setup_timeout_max)
    }

    /// Opens a connection to `broker`, the target `target`, whose TCP connect may take the
    /// whole `budget`.
    async fn connect(
        &self,
        broker: Url,
        target: usize,
        budget: Duration,
    ) -> Result<Session, Error> {
        let manager = ConnectionManager {
            broker: broker.clone(),
            client_id: Some(self.client_id.clone()),
            security: self.security.clone(),
            versions: BTreeMap::new(),
            // One attempt, as Kafka's client makes: the consumer backs off from a broker
            // after a failure, and tries again after reconnect.backoff.ms.
            connect_timeout: Duration::ZERO,
            attempt_timeout: budget,
            max_idle: Duration::MAX,
            request_timeout: Duration::MAX,
            max_request_wait: Duration::MAX,
        };

        let mut connection = manager.create().await?;
        let versions = api_versions(&mut connection, &self.client_id).await?;
        Ok(Session {
            broker,
            target,
            connection,
            versions,
        })
    }
}

/// Logs a failed connection to `broker`: a refused TLS handshake or login as an error, because
/// it fails every later attempt the same way, and any other failure as a warning.
fn log_failure(broker: &Url, error: &Error) {
    match error {
        Error::ResponseTooLarge { size, max } if *max == PRE_AUTHENTICATION_RESPONSE_BYTES => {
            warn!(
                %broker,
                size,
                max,
                "refused a response to the login or to ApiVersions larger than the client reads \
                 before a connection is set up"
            )
        }
        Error::ResponseTooLarge { size, max } => warn!(
            %broker,
            size,
            max,
            "refused a response larger than fetch.max.bytes or max.partition.fetch.bytes \
             allow, with their headroom; raise them to read it"
        ),
        error if error.failure_kind() == FailureKind::Refused => {
            error!(%broker, %error, "the broker refused the connection")
        }
        error => warn!(%broker, %error, "the connection to the broker failed"),
    }
}

/// Returns `error` when the application must hear of it: a refused TLS handshake or login,
/// which Kafka's consumer throws from its next call, or a response that the consumer does not
/// read, which would otherwise fail every fetch in silence.
fn surfaced(error: Error) -> Option<Error> {
    (error.failure_kind() == FailureKind::Refused
        || matches!(error, Error::ResponseTooLarge { .. }))
    .then_some(error)
}

/// Returns the version to send a request of `api_key` at: the highest that the broker
/// (`broker`), this client and `max_version` all allow, or `None` when they have none in
/// common.
fn request_version(
    api_key: i16,
    broker: Option<&RangeInclusive<i16>>,
    max_version: Option<i16>,
) -> Option<i16> {
    let broker = broker?;
    let ours = RootMessageMeta::messages().requests().get(&api_key)?;

    let highest = (*broker.end())
        .min(ours.version.valid.end)
        .min(max_version.unwrap_or(i16::MAX));
    let lowest = (*broker.start()).max(ours.version.valid.start);

    (highest >= lowest).then_some(highest)
}

/// Asks the broker of `connection` for the versions of its APIs, as Kafka's
/// [`NetworkClient`] does: with the newest version of ApiVersions that the client knows, and
/// again with the broker's newest version when the broker answers `UNSUPPORTED_VERSION`.
///
/// [`NetworkClient`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L974-L996
async fn api_versions(
    connection: &mut Connection,
    client_id: &str,
) -> Result<BTreeMap<i16, RangeInclusive<i16>>, Error> {
    let newest = RootMessageMeta::messages()
        .requests()
        .get(&ApiVersionsRequest::KEY)
        .map_or(0, |meta| meta.version.valid.end);

    let mut response = api_versions_at(connection, client_id, newest).await?;

    if response.error_code == i16::from(ErrorCode::UnsupportedVersion) {
        let broker_newest = response
            .api_keys
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|api| api.api_key == ApiVersionsRequest::KEY)
            .map_or(0, |api| api.max_version)
            .clamp(0, newest);
        response = api_versions_at(connection, client_id, broker_newest).await?;
    }

    // Kafka's client closes a connection whose ApiVersions response carries an error, and
    // tries again, so the worker fails the attempt, and tries the next target.
    if response.error_code != i16::from(ErrorCode::None) {
        let error = ErrorCode::try_from(response.error_code).map_or_else(
            |_| format!("error code {}", response.error_code),
            |error| format!("{error:?}"),
        );
        return Err(Error::Message(format!(
            "the broker refused the ApiVersions request with {error}"
        )));
    }

    Ok(response
        .api_keys
        .unwrap_or_default()
        .into_iter()
        .map(|api| (api.api_key, api.min_version..=api.max_version))
        .collect())
}

/// Sends ApiVersions at `api_version`, with the client's software name and version, and returns
/// the response.
///
/// A broker answers a version that it does not support with a response of version 0, so a
/// response that does not decode at `api_version` is read at version 0, as Kafka's
/// [`ApiVersionsResponse.parse`] does.
///
/// [`ApiVersionsResponse.parse`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/ApiVersionsResponse.java#L156-L172
async fn api_versions_at(
    connection: &mut Connection,
    client_id: &str,
    api_version: i16,
) -> Result<ApiVersionsResponse, Error> {
    let request = ApiVersionsRequest::default()
        .client_software_name(Some(env!("CARGO_PKG_NAME").into()))
        .client_software_version(Some(env!("CARGO_PKG_VERSION").into()));

    let (correlation_id, response) = send_and_read(
        connection,
        client_id,
        ApiVersionsRequest::KEY,
        api_version,
        request.into(),
        PRE_AUTHENTICATION_RESPONSE_BYTES,
    )
    .await?;

    let frame = Frame::response_from_bytes(response.clone(), ApiVersionsRequest::KEY, api_version)
        .or_else(|_| Frame::response_from_bytes(response, ApiVersionsRequest::KEY, 0))?;
    ApiVersionsResponse::try_from(body_of(frame, correlation_id)?).map_err(Into::into)
}

/// Sends `body` at `api_version` on `connection`, and returns the body of its response, which
/// must not be larger than `max_response_bytes`.
async fn exchange(
    connection: &mut Connection,
    client_id: &str,
    api_key: i16,
    api_version: i16,
    body: Body,
    max_response_bytes: usize,
) -> Result<Body, Error> {
    let (correlation_id, response) = send_and_read(
        connection,
        client_id,
        api_key,
        api_version,
        body,
        max_response_bytes,
    )
    .await?;
    body_of(
        Frame::response_from_bytes(response, api_key, api_version)?,
        correlation_id,
    )
}

/// Sends `body` at `api_version` on `connection`, and returns the request's correlation id and
/// the bytes of the response frame, which must not be larger than `max_response_bytes`.
async fn send_and_read(
    connection: &mut Connection,
    client_id: &str,
    api_key: i16,
    api_version: i16,
    body: Body,
    max_response_bytes: usize,
) -> Result<(i32, Bytes), Error> {
    let correlation_id = connection.correlation_id;
    connection.correlation_id = correlation_id.wrapping_add(1);

    let request = Frame::request(
        Header::Request {
            api_key,
            api_version,
            correlation_id,
            client_id: Some(client_id.into()),
        },
        body,
    )?;

    BytesConnectionService
        .write(&mut connection.stream, request, &[])
        .await?;

    let response = BytesConnectionService
        .read(&mut connection.stream, max_response_bytes, &[])
        .await?;
    Ok((correlation_id, response))
}

/// Returns the body of `frame`, the response to the request of `correlation_id`.
fn body_of(frame: Frame, correlation_id: i32) -> Result<Body, Error> {
    match frame.header {
        Header::Response {
            correlation_id: received,
        } if received == correlation_id => Ok(frame.body),
        header => Err(Error::Message(format!(
            "expected the response to correlation id {correlation_id}, received {header:?}"
        ))),
    }
}

#[cfg(test)]
mod tests;
