// Copyright (c) Solace Corporation
//
// Contributors outside Solace:
//   Or Hayat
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

mod connection_drain;
pub mod group;
mod maintenance;
mod storage_stopper;
mod sweep_failures;

pub use self::connection_drain::ConnectionDrain;
use self::{storage_stopper::StorageStopper, sweep_failures::SweepFailures};
use crate::{
    CancelKind, Error, Result,
    coordinator::group::{
        Coordinator,
        administrator::{Controller, GroupCoordinatorConfig},
    },
    otel,
    service::{TcpRouteFrame, extend_routes::ExtendRoutes, services},
};
use console::Term;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use nisshi_sans_io::{ErrorCode, RootMessageMeta};
use nisshi_schema::{
    Registry,
    lake::{House, LakeHouseType},
    redact_url,
};
use nisshi_service::{PeerAddressExtension, ProgressBarExtension, ShutdownExtension};
use nisshi_storage::{
    ArcDynStorage, ArcDynStorageFactory, AutoCreateRefusals, BrokerRegistrationRequest,
    KnownTopics, Storage, StorageContainer, TopicCreationConfig, wait_for_detached_writes,
};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use rama::{Service, ServiceInput, extensions::Extensions, tcp::TcpStream};
use rsasl::config::SASLConfig;
use rustls::ServerConfig;
use socket2::{Domain, Protocol, Socket, Type};
use std::{
    fmt,
    future::Future,
    io::{self, ErrorKind},
    marker::PhantomData,
    mem,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdTcpListener},
    result,
    sync::Arc,
    time::{Duration, SystemTime},
};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};
use tokio::{
    net::{TcpListener, lookup_host},
    task::{AbortHandle, JoinError, JoinSet},
    time::{self, Instant, sleep, timeout},
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Level, debug, error, info, span, warn};
use url::Url;
use uuid::Uuid;

/// How long a client has to complete the TLS handshake once its TCP
/// connection is accepted. Bounds the rustls state held for a peer that
/// connects and never speaks, much like Kafka's `connections.max.idle.ms`.
pub const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The shutdown grace that a broker uses unless [`Builder::shutdown_grace`] or
/// [`Broker::with_shutdown_grace`] sets another value.
pub const DEFAULT_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);

/// How long a broker waits for its serve task to end after the shutdown grace, before it aborts
/// that task.
const SHUTDOWN_ABORT_TIMEOUT: Duration = Duration::from_secs(1);

/// Report a failed TLS handshake at a level that matches its cause.
///
/// A peer that connects and hangs up (health checks, port scanners) is
/// routine and logged at debug, mirroring how the plaintext path swallows
/// EOF and reset. Anything else is a client that spoke but could not
/// negotiate: almost always a plaintext client or one that does not trust
/// the broker certificate, so the warning says so.
fn handshake_failed(addr: SocketAddr, err: &io::Error) {
    match err.kind() {
        ErrorKind::UnexpectedEof | ErrorKind::BrokenPipe | ErrorKind::ConnectionReset => {
            debug!(%addr, ?err, "peer closed during tls handshake");
        }

        _ => {
            warn!(
                %addr,
                ?err,
                "tls handshake failed: the client is either plaintext (set security.protocol=SSL) or does not trust the broker certificate"
            );
        }
    }
}

/// Pending-connection backlog passed to `listen(2)`.
///
/// `mio`, which `tokio::net::TcpListener::bind` uses, listens with a backlog of 128. This
/// socket uses a larger queue. The kernel caps the value at `somaxconn`.
const LISTEN_BACKLOG: i32 = 1024;

/// Builds, binds and arms a listening socket for `addr`, ready for
/// [`TcpListener::from_std`](tokio::net::TcpListener::from_std).
fn configure_listener(addr: SocketAddr) -> io::Result<Socket> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    arm(socket, addr)
}

/// Binds `socket` to `addr`, listens, and makes it non-blocking.
///
/// macOS and Linux both default a new IPv6 socket to dual-stack (it also accepts
/// IPv4-mapped connections), but that default is a tunable OS setting
/// (`net.inet6.ip6.v6only` on macOS, `bindv6only` on Linux) a host can override. Clearing
/// `IPV6_V6ONLY` here removes the dependency on that tuning, so an IPv6 `addr` always
/// binds dual-stack. Setting `IPV6_V6ONLY` on an IPv4 socket fails, so this is skipped for
/// an IPv4 `addr`.
fn arm(socket: Socket, addr: SocketAddr) -> io::Result<Socket> {
    if addr.is_ipv6() {
        socket.set_only_v6(false)?;
    }

    // `TcpListener::bind` sets this on Unix by default; a bare `socket2::Socket` does not,
    // so a restart while a prior connection is in `TIME_WAIT` would otherwise fail with
    // `EADDRINUSE`.
    socket.set_reuse_address(true)?;
    socket.bind(&addr.into())?;
    socket.listen(LISTEN_BACKLOG)?;

    // `tokio::net::TcpListener::from_std` requires a non-blocking, already-listening
    // socket.
    socket.set_nonblocking(true)?;

    Ok(socket)
}

/// Returns `true` when `err` means the host does not support the address family of the
/// socket, for example IPv6 on a kernel booted with `ipv6.disable=1`.
fn is_address_family_unsupported(err: &io::Error) -> bool {
    err.raw_os_error() == Some(address_family_unsupported_os_error())
}

/// The OS error code for "address family not supported", as `raw_os_error()` reports it
/// on this platform.
///
/// Unix reports it as the C runtime errno `EAFNOSUPPORT`. Windows reports socket errors
/// through `WSAGetLastError`, so `raw_os_error()` there is `WSAEAFNOSUPPORT` (10047), a
/// different number from the C runtime errno that `libc::EAFNOSUPPORT` holds on Windows.
#[cfg(unix)]
fn address_family_unsupported_os_error() -> i32 {
    libc::EAFNOSUPPORT
}

#[cfg(windows)]
fn address_family_unsupported_os_error() -> i32 {
    /// <https://learn.microsoft.com/windows/win32/winsock/windows-sockets-error-codes-2>
    const WSAEAFNOSUPPORT: i32 = 10047;

    WSAEAFNOSUPPORT
}

/// Returns the IPv4 address to bind after binding `addr` failed with `err`, or `None` when
/// the failure stands.
///
/// Only the IPv6 unspecified address falls back, to `0.0.0.0` on the same port, and only
/// when the host does not support IPv6. Apache Kafka's listener with a blank host does the
/// same, because the JDK binds it to `0.0.0.0` on such a host. An explicit IPv6 address
/// does not fall back, because the operator asked for that address.
fn ipv4_fallback(addr: SocketAddr, err: &io::Error) -> Option<SocketAddr> {
    (addr.ip() == IpAddr::V6(Ipv6Addr::UNSPECIFIED) && is_address_family_unsupported(err))
        .then(|| SocketAddr::from((Ipv4Addr::UNSPECIFIED, addr.port())))
}

/// Binds a listening, non-blocking, standard-library socket for `addr`, falling back to
/// IPv4 as [`ipv4_fallback`] decides.
fn bind_listener(addr: SocketAddr) -> io::Result<StdTcpListener> {
    configure_listener(addr)
        .or_else(|err| match ipv4_fallback(addr, &err) {
            Some(fallback) => {
                warn!(%addr, %fallback, ?err, "IPv6 is unavailable on this host, listening on IPv4 only");
                configure_listener(fallback)
            }
            None => Err(err),
        })
        .map(StdTcpListener::from)
}

/// Binds the broker's listener to `addr`, as [`bind_listener`] does.
///
/// # Errors
///
/// Returns [`Error::ListenerInUse`] when another socket already listens on `addr`.
fn bind(addr: SocketAddr) -> Result<TcpListener> {
    bind_listener(addr)
        .and_then(TcpListener::from_std)
        .map_err(|err| {
            if err.kind() == ErrorKind::AddrInUse {
                Error::ListenerInUse { addr }
            } else {
                err.into()
            }
        })
}

/// Returns the address that the broker's listener binds for the `listener` URL.
///
/// A URL without a host listens on `[::]`, and the port defaults to 9092. An IP literal is
/// used as it is: under a non-special scheme such as `tcp`, the `url` crate parses an IPv4
/// literal as a domain, so a domain is parsed as an IP address before it is looked up. Any
/// other host name is resolved, as Apache Kafka resolves the host of a listener, and the
/// listener binds the address that [`preferred_listener_addr`] picks.
///
/// # Errors
///
/// Returns [`Error::ListenerHostUnresolved`] when the host name resolves to no address.
async fn listener_addr(listener: &Url) -> Result<SocketAddr> {
    let port = listener.port().unwrap_or(9092);

    match listener.host() {
        None => Ok(SocketAddr::from((Ipv6Addr::UNSPECIFIED, port))),
        Some(url::Host::Ipv4(ip)) => Ok(SocketAddr::from((ip, port))),
        Some(url::Host::Ipv6(ip)) => Ok(SocketAddr::from((ip, port))),
        Some(url::Host::Domain(domain)) => {
            if let Ok(ip) = domain.parse::<IpAddr>() {
                return Ok(SocketAddr::from((ip, port)));
            }

            let unresolved = |source| Error::ListenerHostUnresolved {
                host: domain.to_owned(),
                port,
                source: Arc::new(source),
            };

            let resolved = lookup_host((domain, port))
                .await
                .map_err(unresolved)?
                .collect::<Vec<_>>();
            debug!(domain, ?resolved);

            preferred_listener_addr(resolved)
                .inspect(|addr| info!(host = domain, %addr, "listener host resolved"))
                .ok_or_else(|| {
                    unresolved(io::Error::new(
                        ErrorKind::NotFound,
                        "the name resolved to no address",
                    ))
                })
        }
    }
}

/// Picks the address that the listener binds from the addresses that its host name resolved
/// to: the first IPv4 address, or the first address when there is none.
///
/// The JDK does the same by default (`java.net.preferIPv6Addresses=false`), so a name such as
/// `localhost`, which macOS resolves to `::1` first, binds `127.0.0.1` as Apache Kafka would.
fn preferred_listener_addr(resolved: impl IntoIterator<Item = SocketAddr>) -> Option<SocketAddr> {
    let mut first = None;

    for addr in resolved {
        if addr.is_ipv4() {
            return Some(addr);
        }

        _ = first.get_or_insert(addr);
    }

    first
}

#[derive(Clone, Debug)]
pub struct Broker<G, S> {
    node_id: i32,
    cluster_id: String,
    incarnation_id: Uuid,
    listener: Url,
    advertised_listener: Url,
    storage: S,
    groups: G,
    schemas: Option<Registry>,
    topic_creation: TopicCreationConfig,
    auto_create_refusals: AutoCreateRefusals,
    known_topics: KnownTopics,
    extend_routes: Option<ExtendRoutes<G, S>>,

    sasl_config: Option<Arc<SASLConfig>>,
    tls_server_config: Option<Arc<ServerConfig>>,
    silent: bool,
    banner: Option<String>,
    maintenance_interval: Option<Duration>,
    transaction_maintenance_interval: Option<Duration>,

    /// The scheme of the storage URL, which names the engine in a maintenance failure.
    storage_engine: String,

    cancellation: CancellationToken,
    connection_drain: ConnectionDrain,
    shutdown_grace: Duration,

    /// Cancelled when the shutdown grace ends, which aborts the connections and sweeps that are
    /// still running.
    shutdown_deadline: CancellationToken,

    /// The stopper of the storage container that [`Builder::build`] made. A run stops the storage
    /// after the connections have drained and the produce writes that ran on after their request
    /// have ended. The stopper is `None` for a broker from [`Broker::new`], because that broker's
    /// caller built the storage and stops it.
    ///
    /// The stopper's token differs from `cancellation`, because an engine that stops on its token
    /// would fail the requests that the connections answer while they drain, and those writes.
    storage_stopper: Option<StorageStopper>,

    /// Present when OTLP metrics are enabled; flushed and shut down when
    /// `main` returns so the last export interval is not lost on exit.
    meter_provider: Option<SdkMeterProvider>,
}

impl<G, S> Broker<G, S>
where
    G: Coordinator,
    S: Storage + Clone + 'static,
{
    /// Returns a broker that serves `storage`, and does not validate the records of a Produce
    /// against a schema. The storage engine does not validate them either, so call
    /// [`Broker::schemas`] to validate them against a registry.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: i32,
        cluster_id: &str,
        listener: Url,
        advertised_listener: Url,
        storage: S,
        groups: G,
        incarnation_id: Uuid,
    ) -> Self {
        Self {
            node_id,
            cluster_id: cluster_id.to_owned(),
            incarnation_id,
            listener,
            advertised_listener,
            storage,
            groups,
            schemas: None,
            topic_creation: TopicCreationConfig::default(),
            auto_create_refusals: AutoCreateRefusals::default(),
            known_topics: KnownTopics::default(),
            extend_routes: None,

            sasl_config: None,
            tls_server_config: None,

            silent: false,
            banner: None,

            maintenance_interval: None,
            transaction_maintenance_interval: None,
            storage_engine: String::from("unknown"),

            cancellation: CancellationToken::new(),
            connection_drain: ConnectionDrain::new(),
            shutdown_grace: DEFAULT_SHUTDOWN_GRACE,
            shutdown_deadline: CancellationToken::new(),
            storage_stopper: None,

            meter_provider: None,
        }
    }

    /// Returns this broker with `schemas` as the registry that it validates the records of each
    /// Produce against. A topic that has no schema in the registry has nothing to validate
    /// against, and a topic with `nisshi.schema.validation` set to `false` is not validated unless
    /// it has a lake sink.
    pub fn schemas(self, schemas: Option<Registry>) -> Self {
        Self { schemas, ..self }
    }

    /// Returns a [`Builder`] whose broker has a [`Controller`] as its group coordinator, whatever
    /// the coordinator type that the call names. [`Broker::builder_with_coordinator`] starts a
    /// builder with another coordinator.
    pub fn builder() -> PhantomBuilder {
        Builder::default()
    }

    /// Returns this broker with the given [`ExtendRoutes`], which changes the routes of the
    /// service that the broker builds for each connection.
    pub fn extend_routes(self, extend_routes: ExtendRoutes<G, S>) -> Self {
        Self {
            extend_routes: Some(extend_routes),
            ..self
        }
    }

    /// Builds the service for one connection from the broker's routes.
    fn connection_service(&self) -> Result<TcpRouteFrame> {
        services(
            self.cluster_id.as_str(),
            self.groups.clone(),
            self.storage.clone(),
            self.schemas.clone(),
            self.topic_creation,
            self.auto_create_refusals.clone(),
            self.known_topics.clone(),
            self.extend_routes.as_ref(),
            self.sasl_config.clone(),
        )
    }

    /// Returns the broker with the given cancellation token, as [`Builder::cancellation`]
    /// describes. The token replaces the one that the broker had.
    ///
    /// A broker from [`Broker::new`] never stops its storage, because the caller created that
    /// storage. The caller stops it.
    pub fn with_cancellation(self, cancellation: CancellationToken) -> Self {
        Self {
            cancellation,
            ..self
        }
    }

    /// Returns the connection drain of this broker: the handle that drains the client connections
    /// that the broker has open, while the broker keeps running.
    ///
    /// Take the handle before [`Self::run`] or [`Self::main`], because each consumes the broker.
    pub fn connection_drain(&self) -> ConnectionDrain {
        self.connection_drain.clone()
    }

    /// Returns the broker with the given shutdown grace, as [`Builder::shutdown_grace`]
    /// describes.
    pub fn with_shutdown_grace(self, shutdown_grace: Duration) -> Self {
        Self {
            shutdown_grace,
            ..self
        }
    }

    /// Runs the broker until a terminate or an interrupt signal arrives, or until its
    /// cancellation token is cancelled, and then shuts it down.
    ///
    /// A terminate signal or the token gives the connections the shutdown grace. An interrupt
    /// signal aborts them at once.
    pub async fn main(self, started: Instant) -> Result<ErrorCode> {
        #[cfg(unix)]
        let mut interrupt_signal = signal(SignalKind::interrupt())?;
        #[cfg(windows)]
        let mut interrupt_signal = tokio::signal::windows::ctrl_c()?;
        debug!(?interrupt_signal);

        #[cfg(unix)]
        let mut terminate_signal = signal(SignalKind::terminate())?;
        // Windows has no SIGTERM for a console program, so this listens for the nearest event: the
        // user closing the console window, or ending the task in Task Manager. A service manager's
        // stop request doesn't send it. Windows ends the process 5 seconds after the event by
        // default, whether or not shutdown has finished.
        #[cfg(windows)]
        let mut terminate_signal = tokio::signal::windows::ctrl_close()?;
        debug!(?terminate_signal);

        let token = self.cancellation.clone();
        let shutdown_grace = self.shutdown_grace;

        let shutdown = async move {
            let kind = tokio::select! {
                interrupt = interrupt_signal.recv() => {
                    debug!(?interrupt);
                    CancelKind::Interrupt
                }

                terminate = terminate_signal.recv() => {
                    debug!(?terminate);
                    CancelKind::Terminate
                }

                () = token.cancelled() => CancelKind::Terminate,
            };

            match kind {
                CancelKind::Interrupt => Duration::ZERO,
                CancelKind::Terminate => shutdown_grace,
            }
        };

        self.run_until(started, shutdown).await
    }

    /// Runs the broker until its cancellation token is cancelled, and then shuts it down within
    /// its shutdown grace.
    ///
    /// Unlike [`Self::main`], this does not listen for signals, so a program that embeds the
    /// broker decides when it stops.
    pub async fn run(self, started: Instant) -> Result<ErrorCode> {
        let token = self.cancellation.clone();
        let shutdown_grace = self.shutdown_grace;

        self.run_until(started, async move {
            token.cancelled().await;
            shutdown_grace
        })
        .await
    }

    /// Serves until `shutdown` returns the grace to give the connections, and then cancels the
    /// broker's token and waits for the connections for that long.
    async fn run_until(
        mut self,
        started: Instant,
        shutdown: impl Future<Output = Duration>,
    ) -> Result<ErrorCode> {
        {
            let root_meta = RootMessageMeta::messages();
            debug!(
                messages = root_meta
                    .requests()
                    .values()
                    .map(|meta| meta.name)
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }

        let mut set = JoinSet::new();

        let silent = self.silent;

        let cancellation = self.cancellation.clone();
        let shutdown_deadline = self.shutdown_deadline.clone();
        // The run holds the stopper itself instead of leaving it in the broker that the serve task
        // owns. Dropping the run then drops this copy at once, while the runtime drops an aborted
        // task's future only later.
        let storage_stopper = self.storage_stopper.take();

        let meter_provider = self.meter_provider.take();

        _ = set.spawn(async move { self.serve(started).await });

        let failure = tokio::select! {
            // A cancelled token also makes the serve task end, once its listener has drained, so
            // both branches can be ready at the next poll. The shutdown branch goes first, so that
            // a run whose token was cancelled always waits for the detached produce writes within
            // the grace before it stops the storage.
            biased;

            shutdown_grace = shutdown => {
                info!(?shutdown_grace, "shutting down");
                let shutdown_started = Instant::now();
                cancellation.cancel();

                let served = match timeout(shutdown_grace, set.join_next()).await {
                    Ok(served) => served,

                    Err(elapsed) => {
                        debug!(%elapsed);
                        shutdown_deadline.cancel();

                        // The serve task aborts what it still runs when the deadline fires. This
                        // aborts the serve task itself if it does not end soon after, so that an
                        // await that ignores the deadline cannot hold the shutdown.
                        match timeout(SHUTDOWN_ABORT_TIMEOUT, set.join_next()).await {
                            Ok(served) => served,

                            Err(elapsed) => {
                                warn!(
                                    %elapsed,
                                    "the broker did not stop at its shutdown deadline, aborting it"
                                );
                                set.abort_all();
                                set.join_next().await
                            }
                        }
                    }
                };

                // The writes get only what the connections left of the grace, so that a
                // shutdown takes at most the grace and the abort timeout.
                let remaining_grace = shutdown_grace.saturating_sub(shutdown_started.elapsed());
                let still_running = wait_for_detached_writes(remaining_grace).await;

                if still_running.writes > 0 {
                    // `writes` counts every running write. `detached_partitions` names only the
                    // partitions of writes whose request already answered at its deadline. Every
                    // connection has drained or been aborted by now, so a write outside the list
                    // is one whose request the shutdown aborted, or one that started during the
                    // wait. The common shutdown case is a count with an empty list.
                    warn!(
                        writes = still_running.writes,
                        detached_partitions = ?still_running.detached_partitions,
                        "the shutdown grace ended with produce writes still running; detached_partitions lists only writes whose request already answered"
                    );
                }

                if !silent {
                    let stdout = Term::stdout();

                    if stdout.is_term() {
                        _ = stdout.clear_screen().ok();
                    }
                }

                serve_failure(served)
            }

            // A serve task that ends on its own is a failed (or lost) broker: the
            // process must exit non-zero so a supervisor restarts it.
            served = set.join_next() => serve_failure(served),
        };

        if let Some(storage_stopper) = &storage_stopper {
            storage_stopper.stop();
        }

        // A failed final export should not turn a clean shutdown into an
        // error exit; it is reported and the broker still exits cleanly.
        if let Some(meter_provider) = meter_provider {
            if let Err(err) = meter_provider.force_flush() {
                warn!(?err, "OTLP metrics could not be flushed on shutdown");
            }

            if let Err(err) = meter_provider.shutdown() {
                warn!(?err, "OTLP metrics provider could not be shut down");
            }
        }

        failure.map_or(Ok(ErrorCode::None), Err)
    }

    pub async fn serve(&mut self, started: Instant) -> Result<()> {
        // A route table that cannot build fails here, before the broker registers itself in
        // storage, and not on the first connection.
        drop(self.connection_service()?);

        let cancellation = self.cancellation.clone();

        tokio::select! {
            registered = self.register() => registered?,
            () = cancellation.cancelled() => return Ok(()),
        }

        self.listen(started).await
    }

    pub async fn register(&mut self) -> Result<()> {
        self.storage
            .register_broker(BrokerRegistrationRequest {
                broker_id: self.node_id,
                cluster_id: self.cluster_id.clone(),
                incarnation_id: self.incarnation_id,
                rack: None,
            })
            .await
            .map_err(Into::into)
    }

    pub async fn listen(&self, started: Instant) -> Result<()> {
        debug!(%self.listener, %self.advertised_listener);

        let addr = listener_addr(&self.listener).await?;

        let listener = bind(addr)
            .inspect(|listener| debug!(listener = ?listener.local_addr().ok()))
            .inspect_err(|err| match err {
                Error::Io(err) if is_address_family_unsupported(err) => {
                    error!(
                        ?err,
                        %addr,
                        "this host does not support the address family of \
                         --kafka-listener-url (LISTENER_URL), set it to an address this host \
                         supports, such as tcp://0.0.0.0:9092"
                    );
                }
                Error::ListenerInUse { .. } => {}
                _ => {
                    error!(?err, %addr, %self.advertised_listener, "failed to bind the listener");
                }
            })?;

        let mut interval =
            time::interval(self.maintenance_interval.unwrap_or(Duration::from_mins(10)));

        let mut txn_interval = time::interval(
            self.transaction_maintenance_interval
                .unwrap_or(Duration::from_secs(10)),
        );

        // Periodic sweeps: skip missed ticks rather than firing them in a burst.
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        txn_interval.set_missed_tick_behavior(time::MissedTickBehavior::Skip);

        // Track the in-flight sweep per interval so a sweep slower than its
        // interval can't overlap itself or pile up: skip the tick while the
        // previous sweep is still running.
        let mut maintenance_sweep: Option<AbortHandle> = None;
        let mut txn_sweep: Option<AbortHandle> = None;

        let engine = &self.storage_engine;
        let maintenance_failures = Arc::new(SweepFailures::maintain(engine));
        let txn_failures = Arc::new(SweepFailures::maintain_transactions(engine));

        let mut set = JoinSet::new();

        let m = MultiProgress::new();

        let spinner_style = ProgressStyle::with_template("{prefix:.bold.dim} {spinner} {msg}")?
            .tick_chars("⠁⠂⠄⡀⢀⠠⠐");

        let ls = if self.silent {
            None
        } else {
            if let Some(banner) = &self.banner {
                print!("{banner}");
            }

            println!("ready in {}ms", started.elapsed().as_millis(),);

            let ls = m.add(ProgressBar::new_spinner());
            ls.set_style(spinner_style.clone());

            if let Ok(local_addr) = listener.local_addr() {
                ls.set_prefix(format!("[{local_addr:?}]"));
            }

            ls.set_message("listening for connection...");

            Some(ls)
        };

        // When a TLS configuration is present every accepted connection must
        // complete a TLS handshake before any Kafka frame is read: the listener
        // is TLS only. Without one the listener stays plain TCP.
        let acceptor = self.tls_server_config.clone().map(TlsAcceptor::from);

        if acceptor.is_some() {
            info!(%self.listener, "listener is tls only");
        }

        let mut connections = 0;

        // Backs off after a run of consecutive accept()-arm errors that look like
        // resource exhaustion (e.g. EMFILE/ENFILE), so a persistent failure doesn't
        // spin the loop at 100% CPU. A routine, expected per-connection error
        // (ConnectionAborted: a peer reset before we could accept it) never backs off.
        // The sleep runs inside the select! arm, blocking the whole select! call, so it
        // is kept short and capped.
        let mut consecutive_accept_errors: u32 = 0;

        let mut drain_requests = self.connection_drain.requests();

        // The token that the connections accepted since the last drain hold. A drain cancels it
        // and puts a new token in its place, so the connections accepted later stay open. Each
        // token is a child of the broker's token, so a shutdown drains every connection.
        let mut connections_drain = self.cancellation.child_token();

        loop {
            connections += 1;

            if let Some(ref ls) = ls {
                ls.tick();
            }

            tokio::select! {
                result = listener.accept() => {
                    let (stream, addr) = match result {
                        Ok(accepted) => {
                            consecutive_accept_errors = 0;
                            accepted
                        }

                        Err(err) => {
                            error!(?err, "accept() failed; continuing to listen");

                            if err.kind() != ErrorKind::ConnectionAborted {
                                let backoff = Duration::from_millis(5)
                                    .saturating_mul(1u32 << consecutive_accept_errors.min(6))
                                    .min(Duration::from_millis(200));

                                consecutive_accept_errors = consecutive_accept_errors.saturating_add(1);

                                sleep(backoff).await;
                            } else {
                                consecutive_accept_errors = 0;
                            }

                            continue;
                        }
                    };

                    if let Err(err) = stream.set_nodelay(true) {
                        error!(?err, %addr, "set_nodelay failed; dropping connection");
                        continue;
                    }

                    let service = match self.connection_service() {
                        Ok(service) => service,
                        Err(err) => {
                            error!(?err, %addr, "failed to build the connection service; dropping connection");
                            continue;
                        }
                    };

                    let extensions = Extensions::default();
                    _ = extensions.insert(PeerAddressExtension::new(addr));
                    _ = extensions.insert(ShutdownExtension::new(connections_drain.clone()));

                    let pb = if self.silent {
                        None
                    } else {
                        let pb = m.add(ProgressBar::new_spinner());
                        pb.set_style(spinner_style.clone());
                        pb.set_prefix(format!("[{connections}/{:?}]", addr));
                        pb.set_message("connected");
                        pb.tick();

                        _ = extensions.insert(ProgressBarExtension::new(pb.clone()));
                        Some(pb)
                    };

                    let acceptor = acceptor.clone();

                    let handle = set.spawn(async move {
                        // The handshake runs inside the connection task, bounded by
                        // TLS_HANDSHAKE_TIMEOUT, so a slow or hostile client can
                        // neither stall the accept loop nor pin rustls state forever.
                        let result = match acceptor {
                            Some(acceptor) => {
                                match timeout(TLS_HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                                    Ok(Ok(tls)) => {
                                        service.serve(ServiceInput { input: tls, extensions }).await
                                    }
                                    Ok(Err(err)) => {
                                        handshake_failed(addr, &err);
                                        Ok(())
                                    }
                                    Err(elapsed) => {
                                        debug!(%addr, %elapsed, "tls handshake timed out");
                                        Ok(())
                                    }
                                }
                            }
                            None => {
                                service
                                    .serve(TcpStream::from_tokio_tcp_stream(stream, extensions))
                                    .await
                            }
                        };

                        match result {
                            Err(Error::Io(ref io))
                                if io.kind() == ErrorKind::UnexpectedEof
                                    || io.kind() == ErrorKind::BrokenPipe
                                    || io.kind() == ErrorKind::ConnectionReset
                                    // A quiet connection closed by its idle timeout is
                                    // routine (e.g. a consumer polling infrequently),
                                    // not an anomaly worth an `error!` on every occurrence.
                                    || io.kind() == ErrorKind::TimedOut => {}

                            // The broker closes the connection of a client that sends a
                            // request other than ApiVersions or SASL before it
                            // authenticates. This line names the peer at ERROR, the level
                            // of the default filter, because that filter disables the
                            // INFO `peer` span that carries the address.
                            Err(Error::KafkaProtocol(nisshi_sans_io::Error::NotAuthenticated)) => {
                                error!(
                                    %addr,
                                    "closed connection: client sent a request before it authenticated"
                                );
                            }

                            // An acks=0 Produce that fails closes the connection. This arm
                            // logs that close at `info`, as Kafka does ("Closing connection
                            // due to error during produce request"), because the cause is
                            // usually the client's input. `TcpBytesService` has already
                            // logged the same error at `error`; this arm sets the level of
                            // the broker's connection-level line only.
                            Err(Error::Storage(nisshi_storage::Error::AcksZeroProduceFailed {
                                ref topic,
                                partition,
                                error_code,
                            })) => {
                                info!(
                                    topic,
                                    partition,
                                    ?error_code,
                                    "closing connection: acks=0 produce failed"
                                );
                            }

                            Err(error) => {
                                error!(?error);
                            },

                            Ok(response) => {
                                debug!(?response)
                            }
                        }

                        if let Some(ref pb) = pb {
                            pb.finish_and_clear();
                        }
                    }.instrument(span!(Level::INFO, "peer", %addr)));


                    debug!(?handle);

                    continue;
                }

                _ = interval.tick() => {
                    if maintenance_sweep.as_ref().is_some_and(|handle| !handle.is_finished()) {
                        maintenance_failures.overdue(std::time::Instant::now());
                    } else {
                        let storage = self.storage.clone();
                        let failures = maintenance_failures.clone();

                        let handle = set.spawn(async move {
                            let span = span!(Level::DEBUG, "maintenance");

                            failures
                                .run(
                                    async move { storage.maintain(SystemTime::now()).await }
                                        .instrument(span),
                                )
                                .await
                        });

                        debug!(?handle);
                        maintenance_sweep = Some(handle);
                    }
                }

                _ = txn_interval.tick() => {
                    if txn_sweep.as_ref().is_some_and(|handle| !handle.is_finished()) {
                        txn_failures.overdue(std::time::Instant::now());
                    } else {
                        let storage = self.storage.clone();
                        let failures = txn_failures.clone();

                        let handle = set.spawn(async move {
                            let span = span!(Level::DEBUG, "maintain_transactions");

                            failures
                                .run(
                                    async move {
                                        storage.maintain_transactions(SystemTime::now()).await
                                    }
                                    .instrument(span),
                                )
                                .await
                        });

                        debug!(?handle);
                        txn_sweep = Some(handle);
                    }
                }

                v = set.join_next(), if !set.is_empty() => {
                    debug!(?v);
                }

                Ok(()) = drain_requests.changed() => {
                    info!(
                        tasks = set.len(),
                        "draining the open connections, the listener stays open"
                    );

                    mem::replace(&mut connections_drain, self.cancellation.child_token()).cancel();
                }

                message = self.cancellation.cancelled() => {
                    debug!(?message);
                    break;
                }
            }
        }

        // The listener closes before the connections drain, so that a client that connects
        // now is refused at once. An open listener would complete the handshake into its
        // backlog, and the client would wait for a response until its request timeout.
        drop(listener);

        info!(
            tasks = set.len(),
            "listener closed, draining the connections"
        );

        let drained = async { while set.join_next().await.is_some() {} };

        tokio::select! {
            biased;

            () = drained => {
                info!("the connections have drained");
            }

            () = self.shutdown_deadline.cancelled() => {
                warn!(
                    tasks = set.len(),
                    "the shutdown grace ended, aborting the connections and sweeps still running"
                );

                set.abort_all();

                while set.join_next().await.is_some() {}
            }
        }

        Ok(())
    }
}

impl<G> Broker<G, ArcDynStorage>
where
    G: Coordinator,
{
    /// Returns a [`Builder`] whose broker has the group coordinator that `coordinator` makes.
    ///
    /// [`Builder::build`] calls `coordinator` once, with the storage that it has just built, the
    /// storage that the broker serves. The storage is an [`ArcDynStorage`], which does not give
    /// back the engine's own type, so a coordinator that needs more than the [`Storage`] trait
    /// gives takes it from the closure: the closure captures the handles that the program holds.
    ///
    /// The coordinator is set before any other setting, so that each setting whose type names the
    /// coordinator, such as [`Builder::extend_routes`], is typed for it.
    ///
    /// [`Builder::group_coordinator`] configures only the [`Controller`] that [`Broker::builder`]
    /// makes. A `Controller` that `coordinator` makes, as in the example below, takes its
    /// configuration in the closure, and `group_coordinator` has no effect on it.
    ///
    /// ```
    /// use nisshi_broker::{
    ///     NODE_ID,
    ///     broker::Broker,
    ///     coordinator::group::administrator::{Controller, GroupCoordinatorConfig},
    /// };
    /// use url::Url;
    /// use uuid::Uuid;
    ///
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let listener = Url::parse("tcp://127.0.0.1:9092")?;
    ///
    /// // A value that the program holds, which the closure captures. This example makes a
    /// // `Controller` in place of a coordinator of the program's own.
    /// let config = GroupCoordinatorConfig::default();
    ///
    /// let broker = Broker::builder_with_coordinator(move |storage| Controller::new(storage, config))
    ///     .node_id(NODE_ID)
    ///     .cluster_id("embedded")
    ///     .incarnation_id(Uuid::now_v7())
    ///     .advertised_listener(listener.clone())
    ///     .storage(Url::parse("null://")?)
    ///     .listener(listener)
    ///     .silent(true)
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder_with_coordinator<F>(coordinator: F) -> PhantomBuilder<G>
    where
        F: Fn(ArcDynStorage) -> G + Send + Sync + 'static,
    {
        Builder {
            node_id: PhantomData,
            cluster_id: PhantomData,
            incarnation_id: PhantomData,
            advertised_listener: PhantomData,
            storage: PhantomData,
            listener: PhantomData,
            settings: Settings::default(),
            coordinator: CoordinatorFactory(Arc::new(move |storage, _| coordinator(storage))),
            extend_routes: None,
        }
    }
}

/// Builds a [`Broker`] from its settings.
///
/// [`Broker::builder`] starts a builder whose broker has a [`Controller`] as its group
/// coordinator. [`Broker::builder_with_coordinator`] starts one with a coordinator that the caller
/// makes from the broker's storage.
///
/// The broker builds its storage engine with the first factory whose scheme matches the scheme
/// of the storage URL, from [`builtin_storage_factories`] or from the list that
/// [`Builder::storage_factories`] gives in its place. [`Builder::build`] fails if no factory
/// matches.
///
/// A program that embeds the broker with a storage engine of its own gives the engine's factory,
/// and names the factory's scheme in the storage URL. The broker then builds only that engine. To
/// offer Nisshi's engines as well, the program adds [`builtin_storage_factories`] to the list:
///
/// ```
/// use std::{fmt, sync::Arc};
///
/// use async_trait::async_trait;
/// use nisshi_broker::{NODE_ID, broker::Broker, coordinator::group::administrator::Controller};
/// use nisshi_storage::{
///     ArcDynStorage, Result, StorageCapabilities, StorageFactory, StorageFactoryConfiguration,
/// };
/// use regex::Regex;
/// use url::Url;
/// use uuid::Uuid;
///
/// /// The storage factory of the program's own engine, for `embedded://`.
/// #[derive(Debug)]
/// struct EmbeddedFactory;
///
/// impl fmt::Display for EmbeddedFactory {
///     fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
///         f.write_str("embedded (embedded://)")
///     }
/// }
///
/// #[async_trait]
/// impl StorageFactory for EmbeddedFactory {
///     fn scheme(&self) -> Result<Regex> {
///         Regex::new("^embedded$").map_err(Into::into)
///     }
///
///     fn capabilities(&self) -> StorageCapabilities {
///         StorageCapabilities::default()
///     }
///
///     async fn build(&self, configuration: StorageFactoryConfiguration) -> Result<ArcDynStorage> {
///         // This example builds the null engine in place of a custom engine.
///         nisshi_storage_null::EngineFactory.build(configuration).await
///     }
/// }
///
/// # #[tokio::main]
/// # async fn main() -> anyhow::Result<()> {
/// let listener = Url::parse("tcp://127.0.0.1:9092")?;
///
/// let broker = Broker::<Controller<ArcDynStorage>, ArcDynStorage>::builder()
///     .storage_factories(vec![Arc::new(EmbeddedFactory)])
///     .node_id(NODE_ID)
///     .cluster_id("embedded")
///     .incarnation_id(Uuid::now_v7())
///     .advertised_listener(listener.clone())
///     .storage(Url::parse("embedded://")?)
///     .listener(listener)
///     .silent(true)
///     .build()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct Builder<N, C, I, A, S, L, G = Controller<ArcDynStorage>> {
    node_id: N,
    cluster_id: C,
    incarnation_id: I,
    advertised_listener: A,
    storage: S,
    listener: L,
    settings: Settings,
    coordinator: CoordinatorFactory<G>,
    extend_routes: Option<ExtendRoutes<G, ArcDynStorage>>,
}

impl<N, C, I, A, S, L> Default for Builder<N, C, I, A, S, L>
where
    N: Default,
    C: Default,
    I: Default,
    A: Default,
    S: Default,
    L: Default,
{
    fn default() -> Self {
        Self {
            node_id: N::default(),
            cluster_id: C::default(),
            incarnation_id: I::default(),
            advertised_listener: A::default(),
            storage: S::default(),
            listener: L::default(),
            settings: Settings::default(),
            coordinator: CoordinatorFactory(Arc::new(Controller::new)),
            extend_routes: None,
        }
    }
}

/// Makes the group coordinator of the broker from the storage that [`Builder::build`] makes.
///
/// The configuration from [`Builder::group_coordinator`] reaches only the default factory, which
/// makes a [`Controller`]. A factory from [`Broker::builder_with_coordinator`] ignores it, also
/// when that factory makes a `Controller`.
struct CoordinatorFactory<G>(Arc<dyn Fn(ArcDynStorage, GroupCoordinatorConfig) -> G + Send + Sync>);

impl<G> Clone for CoordinatorFactory<G> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<G> fmt::Debug for CoordinatorFactory<G> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoordinatorFactory").finish_non_exhaustive()
    }
}

/// The settings of a [`Builder`] whose types do not change with the builder's type. A setter
/// that changes the builder's type carries them over as one value.
#[derive(Clone, Debug, Default)]
struct Settings {
    otlp_endpoint_url: Option<Url>,
    schema_registry: Option<Registry>,
    lake_house: Option<House>,
    authentication: bool,
    tls_server_config: Option<ServerConfig>,
    silent: bool,
    banner: Option<String>,
    group_coordinator: GroupCoordinatorConfig,
    topic_creation: TopicCreationConfig,
    storage_factories: Option<Vec<ArcDynStorageFactory>>,
    cancellation: CancellationToken,
    shutdown_grace: Option<Duration>,
}

type PhantomBuilder<G = Controller<ArcDynStorage>> = Builder<
    PhantomData<i32>,
    PhantomData<String>,
    PhantomData<Uuid>,
    PhantomData<Url>,
    PhantomData<Url>,
    PhantomData<Url>,
    G,
>;

impl<N, C, I, A, S, L, G> Builder<N, C, I, A, S, L, G> {
    pub fn node_id(self, node_id: i32) -> Builder<i32, C, I, A, S, L, G> {
        Builder {
            node_id,
            cluster_id: self.cluster_id,
            incarnation_id: self.incarnation_id,
            advertised_listener: self.advertised_listener,
            storage: self.storage,
            listener: self.listener,
            settings: self.settings,
            coordinator: self.coordinator,
            extend_routes: self.extend_routes,
        }
    }

    pub fn cluster_id(self, cluster_id: impl Into<String>) -> Builder<N, String, I, A, S, L, G> {
        Builder {
            node_id: self.node_id,
            cluster_id: cluster_id.into(),
            incarnation_id: self.incarnation_id,
            advertised_listener: self.advertised_listener,
            storage: self.storage,
            listener: self.listener,
            settings: self.settings,
            coordinator: self.coordinator,
            extend_routes: self.extend_routes,
        }
    }

    pub fn incarnation_id(
        self,
        incarnation_id: impl Into<Uuid>,
    ) -> Builder<N, C, Uuid, A, S, L, G> {
        Builder {
            node_id: self.node_id,
            cluster_id: self.cluster_id,
            incarnation_id: incarnation_id.into(),
            advertised_listener: self.advertised_listener,
            storage: self.storage,
            listener: self.listener,
            settings: self.settings,
            coordinator: self.coordinator,
            extend_routes: self.extend_routes,
        }
    }

    pub fn advertised_listener(
        self,
        advertised_listener: impl Into<Url>,
    ) -> Builder<N, C, I, Url, S, L, G> {
        Builder {
            node_id: self.node_id,
            cluster_id: self.cluster_id,
            incarnation_id: self.incarnation_id,
            advertised_listener: advertised_listener.into(),
            storage: self.storage,
            listener: self.listener,
            settings: self.settings,
            coordinator: self.coordinator,
            extend_routes: self.extend_routes,
        }
    }

    pub fn storage(self, storage: Url) -> Builder<N, C, I, A, Url, L, G> {
        debug!(storage = %redact_url(&storage));

        Builder {
            node_id: self.node_id,
            cluster_id: self.cluster_id,
            incarnation_id: self.incarnation_id,
            advertised_listener: self.advertised_listener,
            storage,
            listener: self.listener,
            settings: self.settings,
            coordinator: self.coordinator,
            extend_routes: self.extend_routes,
        }
    }

    pub fn listener(self, listener: Url) -> Builder<N, C, I, A, S, Url, G> {
        debug!(%listener);

        Builder {
            node_id: self.node_id,
            cluster_id: self.cluster_id,
            incarnation_id: self.incarnation_id,
            advertised_listener: self.advertised_listener,
            storage: self.storage,
            listener,
            settings: self.settings,
            coordinator: self.coordinator,
            extend_routes: self.extend_routes,
        }
    }

    pub fn schema_registry(mut self, schema_registry: Option<Registry>) -> Self {
        self.settings.schema_registry = schema_registry;
        self
    }

    pub fn lake_house(mut self, lake_house: Option<House>) -> Self {
        _ = lake_house.as_ref().inspect(|lake_house| {
            debug!(lake_house = ?LakeHouseType::from(*lake_house));
        });

        self.settings.lake_house = lake_house;
        self
    }

    pub fn otlp_endpoint_url(mut self, otlp_endpoint_url: Option<Url>) -> Self {
        self.settings.otlp_endpoint_url = otlp_endpoint_url;
        self
    }

    pub fn authentication(mut self, authentication: bool) -> Self {
        self.settings.authentication = authentication;
        self
    }

    pub fn tls_server_config(mut self, tls_server_config: Option<ServerConfig>) -> Self {
        self.settings.tls_server_config = tls_server_config;
        self
    }
    pub fn silent(mut self, silent: bool) -> Self {
        self.settings.silent = silent;
        self
    }

    /// Text that the broker prints to stdout once its listener is bound, before `ready in`,
    /// unless it is silent. A broker that fails to start prints none of it.
    pub fn banner(mut self, banner: Option<String>) -> Self {
        self.settings.banner = banner;
        self
    }

    pub fn topic_creation(mut self, topic_creation: TopicCreationConfig) -> Self {
        self.settings.topic_creation = topic_creation;
        self
    }

    /// Returns this builder with the given [`ExtendRoutes`], which changes the routes of the
    /// service that the broker builds for each connection.
    pub fn extend_routes(mut self, extend_routes: ExtendRoutes<G, ArcDynStorage>) -> Self {
        self.extend_routes = Some(extend_routes);
        self
    }

    /// Returns this builder with `storage_factories` as the factories of the engines that the
    /// broker can build, in place of [`builtin_storage_factories`].
    ///
    /// The first factory in the list whose scheme matches the storage URL builds the engine, so
    /// the list's order decides between two factories that match one scheme. [`Builder::build`]
    /// fails if it reaches a factory whose scheme does not compile.
    pub fn storage_factories(mut self, storage_factories: Vec<ArcDynStorageFactory>) -> Self {
        self.settings.storage_factories = Some(storage_factories);
        self
    }

    /// Returns this builder with the given cancellation token: cancelling it starts the shutdown
    /// of the broker that the builder builds.
    ///
    /// [`Broker::run`] and [`Broker::main`] stop the broker's storage when they return, so that the
    /// storage keeps serving the connections while they drain. A return stops the storage even
    /// while another copy of the broker remains. If the run is dropped before it returns, or the
    /// broker never runs, the storage stops once the last copy of the broker and of its run is
    /// dropped.
    ///
    /// Stopping the storage cancels the token that the storage container gave its engine. The
    /// engine's background work ends when it next sees the cancelled token, which can be after the
    /// return or the drop.
    pub fn cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.settings.cancellation = cancellation;
        self
    }

    /// Returns this builder with the given shutdown grace: how long the broker waits for its work
    /// in progress to finish once it starts to shut down.
    ///
    /// The broker first waits for its connections to answer the requests that they hold. When the
    /// grace ends, it aborts each connection that is still open. It then waits for the produce
    /// writes that run in tasks of their own, for whatever remains of the same grace. Such a write
    /// keeps running after its request has answered or its connection has closed. The process
    /// tracks these writes, so the wait covers the writes of every broker in it. When the grace
    /// ends, the broker stops waiting and leaves any unfinished write running.
    ///
    /// The default is [`DEFAULT_SHUTDOWN_GRACE`]. An interrupt signal to [`Broker::main`] ends the
    /// grace at once.
    pub fn shutdown_grace(mut self, shutdown_grace: Duration) -> Self {
        self.settings.shutdown_grace = Some(shutdown_grace);
        self
    }
}

impl<N, C, I, A, S, L> Builder<N, C, I, A, S, L> {
    pub fn group_coordinator(mut self, group_coordinator: GroupCoordinatorConfig) -> Self {
        self.settings.group_coordinator = group_coordinator;
        self
    }
}

impl<G> Builder<i32, String, Uuid, Url, Url, Url, G>
where
    G: Coordinator,
{
    pub async fn build(self) -> Result<Broker<G, ArcDynStorage>> {
        let meter_provider = self
            .settings
            .otlp_endpoint_url
            .clone()
            .inspect(|otlp_endpoint_url| debug!(%otlp_endpoint_url))
            .map(otel::metric_exporter)
            .transpose()?;

        let (storage, intervals) = maintenance::take_intervals(self.storage.clone())?;
        debug!(?intervals);

        let builder = {
            let mut builder = StorageContainer::builder();

            for factory in self
                .settings
                .storage_factories
                .unwrap_or_else(builtin_storage_factories)
            {
                builder.with_factory(factory);
            }

            builder
        };

        // The stopper exists before the storage starts, so a build that fails after the storage has
        // started drops the stopper, and the storage stops.
        let storage_cancellation = CancellationToken::new();
        let storage_stopper = StorageStopper::new(storage_cancellation.clone());

        let storage = builder
            .cluster_id(self.cluster_id.clone())
            .node_id(self.node_id)
            .advertised_listener(self.advertised_listener.clone())
            .schema_registry(self.settings.schema_registry.clone())
            .lake_house(self.settings.lake_house.clone())
            .storage(storage)
            .cancellation(storage_cancellation.clone())
            .silent(self.settings.silent)
            .user_credentials_required(self.settings.authentication)
            .build()
            .await
            .map(|storage| Arc::new(storage) as ArcDynStorage)?;

        let groups = (self.coordinator.0)(storage.clone(), self.settings.group_coordinator);

        let sasl_config = if self.settings.authentication {
            nisshi_auth::configuration(storage.clone()).map(Some)?
        } else {
            None
        };

        let storage_engine = engine_label(self.storage.scheme()).to_owned();

        Ok(Broker {
            node_id: self.node_id,
            cluster_id: self.cluster_id.clone(),
            incarnation_id: self.incarnation_id,
            listener: self.listener,
            advertised_listener: self.advertised_listener,
            storage,
            groups,
            schemas: self.settings.schema_registry,
            topic_creation: self.settings.topic_creation,
            auto_create_refusals: AutoCreateRefusals::default(),
            known_topics: KnownTopics::default(),
            extend_routes: self.extend_routes,
            sasl_config,
            tls_server_config: self.settings.tls_server_config.map(Arc::new),

            silent: self.settings.silent,
            banner: self.settings.banner,
            maintenance_interval: intervals.maintenance,
            transaction_maintenance_interval: intervals.transaction_maintenance,
            storage_engine,
            cancellation: self.settings.cancellation,
            connection_drain: ConnectionDrain::new(),
            shutdown_grace: self
                .settings
                .shutdown_grace
                .unwrap_or(DEFAULT_SHUTDOWN_GRACE),
            shutdown_deadline: CancellationToken::new(),
            storage_stopper: Some(storage_stopper),
            meter_provider,
        })
    }
}

/// Returns the storage factories of the engines that this build of Nisshi includes: the null
/// engine always, and each other engine whose Cargo feature is on.
pub fn builtin_storage_factories() -> Vec<ArcDynStorageFactory> {
    vec![
        Arc::new(nisshi_storage_null::EngineFactory),
        #[cfg(feature = "dynostore")]
        Arc::new(nisshi_storage_dynostore::MemoryEngineFactory),
        #[cfg(feature = "dynostore")]
        Arc::new(nisshi_storage_dynostore::S3OptimisticConcurrencyEngineFactory),
        #[cfg(feature = "dynostore")]
        Arc::new(nisshi_storage_dynostore::GoogleCloudStorageEngineFactory),
        #[cfg(feature = "libsql")]
        Arc::new(nisshi_storage_sql::LiteEngineFactory),
        #[cfg(feature = "postgres")]
        Arc::new(nisshi_storage_sql::PostgresEngineFactory),
        #[cfg(feature = "slatedb")]
        Arc::new(nisshi_storage_slatedb::EngineFactory),
        #[cfg(feature = "turso")]
        Arc::new(nisshi_storage_sql::LimboEngineFactory),
    ]
}

/// Returns the error that ends the broker with a failure, from the result of its serve task.
fn serve_failure(served: Option<result::Result<Result<()>, JoinError>>) -> Option<Error> {
    debug!(?served);

    match served {
        // The caller reports these errors with the fix, so they are logged
        // here only at debug, to avoid printing them twice.
        Some(Ok(Err(
            err @ (Error::ListenerInUse { .. } | Error::ListenerHostUnresolved { .. }),
        ))) => {
            debug!(?err);
            Some(err)
        }
        Some(Ok(Err(err))) => {
            error!(?err);
            Some(err)
        }
        // A serve task that the shutdown aborted has not failed.
        Some(Err(err)) if err.is_cancelled() => None,
        Some(Err(err)) => {
            error!(?err);
            Some(Error::from(err))
        }
        Some(Ok(Ok(()))) | None => None,
    }
}

/// Returns the engine label that the sweep log and metric carry for a storage URL scheme.
///
/// An alert matches this label, so one engine has one label: `postgresql://` is the same engine as
/// `postgres://`. The storage factory owns the list of aliases, and this function copies the one
/// alias that a factory accepts under two schemes.
fn engine_label(scheme: &str) -> &str {
    match scheme {
        "postgresql" => "postgres",
        scheme => scheme,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Broker, address_family_unsupported_os_error, arm, bind, configure_listener, engine_label,
        ipv4_fallback, listener_addr, preferred_listener_addr,
    };
    use crate::{
        Error,
        coordinator::group::administrator::{Controller, GroupCoordinatorConfig},
    };
    use nisshi_storage::ArcDynStorage;
    use socket2::{Domain, Protocol, Socket, Type};
    use std::time::Duration;
    use std::{
        assert_matches, io,
        net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    };
    use tokio::net::{TcpListener, TcpStream};
    use url::Url;
    use uuid::Uuid;

    #[tokio::test]
    async fn group_coordinator_configures_the_controller_that_the_builder_makes()
    -> anyhow::Result<()> {
        let config = GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::from_millis(1_234),
            poll_interval: Duration::from_millis(567),
        };
        assert_ne!(GroupCoordinatorConfig::default(), config);

        let listener = Url::parse("tcp://127.0.0.1:9092")?;

        let broker = Broker::<Controller<ArcDynStorage>, ArcDynStorage>::builder()
            .node_id(crate::NODE_ID)
            .cluster_id("group-coordinator-config")
            .incarnation_id(Uuid::now_v7())
            .advertised_listener(listener.clone())
            .storage(Url::parse("null://")?)
            .listener(listener)
            .silent(true)
            .group_coordinator(config)
            .build()
            .await?;

        assert_eq!(config, broker.groups.config());

        Ok(())
    }

    #[test]
    fn engine_label_reports_one_label_per_engine() {
        assert_eq!("postgres", engine_label("postgres"));
        assert_eq!("postgres", engine_label("postgresql"));

        for scheme in ["sqlite", "memory", "s3", "gs", "null", "slatedb"] {
            assert_eq!(scheme, engine_label(scheme));
        }
    }

    async fn listener_addr_of(listener: &str) -> crate::Result<SocketAddr> {
        listener_addr(&Url::parse(listener).expect("listener URL")).await
    }

    /// The `url` crate parses an IPv4 literal under a non-special scheme such as `tcp` as
    /// `Host::Domain`, so this covers the literal path of the domain arm.
    #[tokio::test]
    async fn ipv4_literal_under_tcp_scheme_keeps_its_address() {
        for (listener, expected) in [
            (
                "tcp://127.0.0.1:9092",
                SocketAddr::from((Ipv4Addr::LOCALHOST, 9092)),
            ),
            (
                "tcp://0.0.0.0:9092",
                SocketAddr::from((Ipv4Addr::UNSPECIFIED, 9092)),
            ),
        ] {
            assert_matches!(listener_addr_of(listener).await, Ok(addr) if addr == expected);
        }
    }

    #[tokio::test]
    async fn ipv6_literal_and_missing_host_keep_their_address() {
        assert_matches!(
            listener_addr_of("tcp://[::1]:9092").await,
            Ok(addr) if addr == SocketAddr::from((Ipv6Addr::LOCALHOST, 9092))
        );
        assert_matches!(
            listener_addr_of("tcp:///").await,
            Ok(addr) if addr == SocketAddr::from((Ipv6Addr::UNSPECIFIED, 9092))
        );
    }

    /// `localhost` resolves to `::1` before `127.0.0.1` on macOS. The listener takes the IPv4
    /// address, as the JDK does by default, so it accepts clients of the default advertised
    /// listener, `tcp://127.0.0.1:9092`.
    #[tokio::test]
    async fn host_name_resolves_instead_of_binding_unspecified() {
        assert_matches!(
            listener_addr_of("tcp://localhost:9092").await,
            Ok(addr) if addr == SocketAddr::from((Ipv4Addr::LOCALHOST, 9092))
        );
    }

    /// RFC 6761 reserves `.invalid`, so the lookup goes through the system resolver and
    /// never succeeds. The trailing dot makes the name fully qualified, so the resolver
    /// does not append a search domain, which a wildcard record could resolve.
    #[tokio::test]
    async fn unresolvable_host_fails_naming_the_host_and_port() {
        assert_matches!(
            listener_addr_of("tcp://nisshi-listener.invalid.:9093").await,
            Err(Error::ListenerHostUnresolved { host, port: 9093, .. })
                if host == "nisshi-listener.invalid."
        );
    }

    #[test]
    fn preferred_listener_addr_takes_the_first_ipv4_address() {
        let v6 = SocketAddr::from((Ipv6Addr::LOCALHOST, 9092));
        let v4 = SocketAddr::from((Ipv4Addr::LOCALHOST, 9092));
        let other_v4 = SocketAddr::from((Ipv4Addr::new(10, 0, 0, 1), 9092));

        assert_eq!(Some(v4), preferred_listener_addr([v6, v4, other_v4]));
        assert_eq!(Some(v6), preferred_listener_addr([v6]));
        assert_eq!(None, preferred_listener_addr([]));
    }

    #[tokio::test]
    async fn binding_an_address_in_use_names_the_address() {
        let first = bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind a free port");
        let addr = first.local_addr().expect("local_addr");

        assert_matches!(bind(addr), Err(Error::ListenerInUse { addr: in_use }) if in_use == addr);
    }

    /// The socket starts out IPv6-only, as on a host that defaults new IPv6 sockets to
    /// v6-only, so this test fails on any host if [`arm`] stops clearing `IPV6_V6ONLY`.
    #[tokio::test]
    async fn dual_stack_listener_accepts_v4_and_v6_clients() {
        let unspecified = SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0));

        let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))
            .expect("create IPv6 socket");
        socket.set_only_v6(true).expect("start out IPv6-only");

        let socket = arm(socket, unspecified).expect("arm dual-stack listener");
        assert_eq!(
            Some(false),
            socket.only_v6().ok(),
            "IPV6_V6ONLY must be cleared on the dual-stack listener"
        );

        let port = socket
            .local_addr()
            .expect("local_addr")
            .as_socket()
            .expect("socket address")
            .port();

        let listener =
            TcpListener::from_std(socket.into()).expect("hand the bound socket to tokio");

        _ = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("a dual-stack listener must accept an IPv4 client");

        _ = TcpStream::connect(("::1", port))
            .await
            .expect("a dual-stack listener must accept an IPv6 client");

        drop(listener);
    }

    /// Guards the `if addr.is_ipv6()` gate in [`arm`]: setting `IPV6_V6ONLY` on an IPv4
    /// socket fails (`EINVAL` on macOS, `ENOPROTOOPT` on Linux), so an IPv4-literal bind
    /// must skip that call.
    #[tokio::test]
    async fn ipv4_literal_listener_accepts_v4_clients() {
        let loopback = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));

        let socket = configure_listener(loopback).expect("configure IPv4-literal listener");

        let port = socket
            .local_addr()
            .expect("local_addr")
            .as_socket()
            .expect("socket address")
            .port();

        let listener =
            TcpListener::from_std(socket.into()).expect("hand the bound socket to tokio");

        _ = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("an IPv4-literal listener must accept an IPv4 client");

        drop(listener);
    }

    fn os_error(code: i32) -> io::Error {
        io::Error::from_raw_os_error(code)
    }

    #[test]
    fn ipv6_unspecified_falls_back_to_ipv4_without_ipv6_support() {
        let addr = SocketAddr::from((Ipv6Addr::UNSPECIFIED, 9092));

        assert_eq!(
            Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 9092))),
            ipv4_fallback(addr, &os_error(address_family_unsupported_os_error())),
        );
    }

    #[test]
    fn explicit_ipv6_address_does_not_fall_back() {
        let addr = SocketAddr::from((Ipv6Addr::LOCALHOST, 9092));

        assert_eq!(
            None,
            ipv4_fallback(addr, &os_error(address_family_unsupported_os_error()))
        );
    }

    #[test]
    fn other_bind_errors_do_not_fall_back() {
        let addr = SocketAddr::from((Ipv6Addr::UNSPECIFIED, 9092));

        assert_eq!(None, ipv4_fallback(addr, &os_error(libc::EADDRINUSE)));
    }

    #[test]
    fn ipv4_address_does_not_fall_back() {
        let addr = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 9092));

        assert_eq!(
            None,
            ipv4_fallback(addr, &os_error(address_family_unsupported_os_error()))
        );
    }
}
