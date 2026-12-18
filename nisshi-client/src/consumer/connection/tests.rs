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

use super::*;
use std::{
    assert_matches,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use nisshi_sans_io::{
    ErrorCode, MetadataRequest, MetadataResponse, api_versions_response::ApiVersion,
    consumer::request::Destination,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    time::timeout,
};

use crate::{Tls, TlsOptions};

/// The highest version of Metadata that the fake broker supports.
const BROKER_METADATA_MAX: i16 = 9;

/// What the fake broker does with each request after ApiVersions.
#[derive(Clone, Copy, Debug)]
enum Behaviour {
    /// Answers with an empty response.
    Answer,
    /// Reads the request and never answers.
    Silent,
    /// Closes the connection.
    Close,
    /// Sends the size prefix of a frame larger than the client reads, and nothing more.
    Oversize,
    /// Closes the first connection at its first request, and answers on every later one.
    CloseFirst,
    /// Accepts a connection, and never answers ApiVersions.
    Hang,
    /// Answers whatever arrives first with bytes that are not TLS, and closes the connection.
    NotTls,
    /// Answers every ApiVersions request with `UNSUPPORTED_VERSION`, in a response of version
    /// 0 that leaves ApiVersions out of its list.
    ApiVersionsError,
    /// Answers ApiVersions after [`SLOW_API_VERSIONS`], and then answers as [`Behaviour::Answer`].
    SlowApiVersions,
    /// Supports ApiVersions up to `max`, as a broker older than Kafka 2.4 does, and answers
    /// every other request as `Answer` does. It answers a newer ApiVersions request with
    /// `UNSUPPORTED_VERSION`, in a response of version 0 that names `max` if `advertised`.
    OldApiVersions { max: i16, advertised: bool },
}

/// How long a broker with [`Behaviour::SlowApiVersions`] waits before it answers ApiVersions.
const SLOW_API_VERSIONS: Duration = Duration::from_millis(200);

/// A broker on a local port that answers ApiVersions, and then behaves as its [`Behaviour`].
struct FakeBroker {
    port: u16,
    /// The version of each request after ApiVersions.
    versions: mpsc::UnboundedReceiver<i16>,
    /// The version and the client software name of each ApiVersions request.
    api_versions: mpsc::UnboundedReceiver<(i16, Option<String>)>,
    /// The connections that the broker accepted.
    connections: Arc<AtomicUsize>,
    /// The connections whose task panicked, such as on a response that does not encode.
    panics: Arc<AtomicUsize>,
}

impl Drop for FakeBroker {
    /// Fails the test if a connection of the broker panicked: the client then sees only a
    /// closed connection, which a test of a failure can mistake for the failure it expects.
    fn drop(&mut self) {
        if !std::thread::panicking() {
            assert_eq!(
                0,
                self.panics.load(Ordering::SeqCst),
                "the fake broker panicked"
            );
        }
    }
}

async fn fake_broker(behaviour: Behaviour) -> FakeBroker {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (versions, received) = mpsc::unbounded_channel();
    let (api_versions, api_versions_received) = mpsc::unbounded_channel();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&connections);
    let panics = Arc::new(AtomicUsize::new(0));
    let panicked = Arc::clone(&panics);

    _ = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let earlier = accepted.fetch_add(1, Ordering::SeqCst);
            let behaviour = match behaviour {
                Behaviour::CloseFirst if earlier == 0 => Behaviour::Close,
                Behaviour::CloseFirst => Behaviour::Answer,
                behaviour => behaviour,
            };
            let connection = tokio::spawn(serve(
                stream,
                behaviour,
                versions.clone(),
                api_versions.clone(),
            ));
            let panicked = Arc::clone(&panicked);
            _ = tokio::spawn(async move {
                if connection.await.is_err_and(|error| error.is_panic()) {
                    _ = panicked.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });

    FakeBroker {
        port,
        versions: received,
        api_versions: api_versions_received,
        connections,
        panics,
    }
}

async fn serve(
    mut stream: TcpStream,
    behaviour: Behaviour,
    versions: mpsc::UnboundedSender<i16>,
    api_versions: mpsc::UnboundedSender<(i16, Option<String>)>,
) {
    match behaviour {
        Behaviour::Hang => std::future::pending::<()>().await,
        Behaviour::NotTls => {
            let mut hello = [0u8; 1];
            _ = stream.read_exact(&mut hello).await;
            _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n").await;
            return;
        }
        _ => {}
    }

    loop {
        let mut size = [0u8; 4];
        if stream.read_exact(&mut size).await.is_err() {
            return;
        }
        let length = usize::try_from(i32::from_be_bytes(size)).unwrap();
        let mut buffer = vec![0u8; length + 4];
        buffer[..4].copy_from_slice(&size);
        _ = stream.read_exact(&mut buffer[4..]).await.unwrap();

        let frame = Frame::request_from_bytes(Bytes::from(buffer)).unwrap();
        let Header::Request {
            api_key,
            api_version,
            correlation_id,
            ..
        } = frame.header
        else {
            panic!("not a request: {frame:?}");
        };

        // A broker that does not support the version of ApiVersions answers with version 0.
        let mut response_version = api_version;

        let body: Body = if api_key == ApiVersionsRequest::KEY {
            let request = ApiVersionsRequest::try_from(frame.body).unwrap();
            api_versions
                .send((api_version, request.client_software_name))
                .unwrap();

            if matches!(behaviour, Behaviour::ApiVersionsError) {
                response_version = 0;
                ApiVersionsResponse::default()
                    .error_code(ErrorCode::UnsupportedVersion.into())
                    .api_keys(Some(Vec::new()))
                    .into()
            } else if let Behaviour::OldApiVersions { max, advertised } = behaviour
                && api_version > max
            {
                response_version = 0;
                ApiVersionsResponse::default()
                    .error_code(ErrorCode::UnsupportedVersion.into())
                    .api_keys(Some(if advertised {
                        vec![
                            ApiVersion::default()
                                .api_key(ApiVersionsRequest::KEY)
                                .min_version(0)
                                .max_version(max),
                        ]
                    } else {
                        Vec::new()
                    }))
                    .into()
            } else {
                if matches!(behaviour, Behaviour::SlowApiVersions) {
                    tokio::time::sleep(SLOW_API_VERSIONS).await;
                }
                ApiVersionsResponse::default()
                    .throttle_time_ms(Some(0))
                    .error_code(0)
                    .api_keys(Some(vec![
                        ApiVersion::default()
                            .api_key(MetadataRequest::KEY)
                            .min_version(0)
                            .max_version(BROKER_METADATA_MAX),
                    ]))
                    .into()
            }
        } else {
            versions.send(api_version).unwrap();
            match behaviour {
                Behaviour::Answer
                | Behaviour::CloseFirst
                | Behaviour::Hang
                | Behaviour::NotTls
                | Behaviour::ApiVersionsError
                | Behaviour::SlowApiVersions
                | Behaviour::OldApiVersions { .. } => MetadataResponse::default()
                    .throttle_time_ms(Some(0))
                    .brokers(Some(Vec::new()))
                    .cluster_id(Some("cluster".into()))
                    .controller_id(Some(-1))
                    .topics(Some(Vec::new()))
                    .cluster_authorized_operations(Some(-2147483648))
                    .into(),
                Behaviour::Silent => {
                    std::future::pending::<()>().await;
                    return;
                }
                Behaviour::Close => return,
                Behaviour::Oversize => {
                    stream.write_all(&i32::MAX.to_be_bytes()).await.unwrap();
                    std::future::pending::<()>().await;
                    return;
                }
            }
        };

        let response = Frame::response(
            Header::Response { correlation_id },
            body,
            api_key,
            response_version,
        )
        .unwrap();
        stream.write_all(&response).await.unwrap();
    }
}

fn settings(max_response_bytes: usize) -> ConnectionSettings {
    ConnectionSettings {
        bootstrap: Vec::new(),
        client_id: "test".into(),
        security: Security::default(),
        max_response_bytes,
        setup_timeout: Duration::from_secs(10),
        setup_timeout_max: Duration::from_secs(30),
    }
}

fn broker_key(port: u16) -> ConnectionKey {
    ConnectionKey::of(&Destination::Broker {
        node_id: 1,
        host: "127.0.0.1".into(),
        port,
    })
    .unwrap()
}

/// A local port that a listener held and released, so nothing listens on it.
async fn dead_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn job(id: u64, max_version: Option<i16>, deadline: Duration) -> Job<u64> {
    Job {
        id,
        body: MetadataRequest::default()
            .topics(Some(Vec::new()))
            .allow_auto_topic_creation(Some(false))
            .include_cluster_authorized_operations(Some(false))
            .include_topic_authorized_operations(Some(false))
            .into(),
        deadline: Instant::now() + deadline,
        max_version,
    }
}

/// Sends `jobs` to a connection to the broker on `port`, and returns their outcomes.
async fn outcomes(port: u16, max_response_bytes: usize, jobs: Vec<Job<u64>>) -> Vec<Outcome<u64>> {
    outcomes_on(broker_key(port), &settings(max_response_bytes), jobs).await
}

/// Returns the check of a consumer that waits for every request.
fn nothing_abandoned<I>() -> IsAbandoned<I> {
    Arc::new(|_| false)
}

/// Sends `jobs`, one after the other's outcome, on the connection `key`, and returns their
/// outcomes.
async fn outcomes_on(
    key: ConnectionKey,
    settings: &ConnectionSettings,
    jobs: Vec<Job<u64>>,
) -> Vec<Outcome<u64>> {
    outcomes_unless_abandoned(key, settings, jobs, nothing_abandoned()).await
}

/// Sends `jobs` as [`outcomes_on`] does, to a connection that asks `is_abandoned` whether the
/// consumer still waits for each.
async fn outcomes_unless_abandoned(
    key: ConnectionKey,
    settings: &ConnectionSettings,
    jobs: Vec<Job<u64>>,
    is_abandoned: IsAbandoned<u64>,
) -> Vec<Outcome<u64>> {
    let (sender, mut receiver) = mpsc::channel(8);
    let connection = NodeConnection::spawn(key, settings, sender, is_abandoned);

    let count = jobs.len();
    for job in jobs {
        connection.try_send(job).unwrap();
    }

    let mut outcomes = Vec::new();
    while outcomes.len() < count {
        outcomes.push(
            timeout(Duration::from_secs(10), receiver.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    outcomes
}

#[test]
fn request_version_is_the_highest_that_every_side_allows() {
    let ours = RootMessageMeta::messages()
        .requests()
        .get(&MetadataRequest::KEY)
        .unwrap()
        .version
        .valid;

    assert_eq!(
        Some(4),
        request_version(MetadataRequest::KEY, Some(&(0..=9)), Some(4))
    );
    assert_eq!(
        Some(9),
        request_version(MetadataRequest::KEY, Some(&(0..=9)), None)
    );
    assert_eq!(
        Some(ours.end),
        request_version(MetadataRequest::KEY, Some(&(0..=i16::MAX)), None)
    );
    assert_eq!(
        None,
        request_version(MetadataRequest::KEY, Some(&(5..=9)), Some(4))
    );
    assert_eq!(None, request_version(MetadataRequest::KEY, None, None));
}

#[tokio::test]
async fn request_goes_at_the_capped_version() {
    let mut broker = fake_broker(Behaviour::Answer).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![
            job(1, Some(4), Duration::from_secs(5)),
            job(2, None, Duration::from_secs(5)),
        ],
    )
    .await;

    assert!(
        outcomes.iter().all(|outcome| outcome.response.is_ok()),
        "{outcomes:?}"
    );
    assert_eq!(Some(4), broker.versions.recv().await);
    assert_eq!(Some(BROKER_METADATA_MAX), broker.versions.recv().await);
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// Kafka's `NetworkClient` asks for API versions with the newest version of ApiVersions that
/// it knows, and names its software.
#[tokio::test]
async fn api_versions_goes_at_the_newest_version_with_the_client_software() {
    let mut broker = fake_broker(Behaviour::Answer).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;

    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
    let newest = RootMessageMeta::messages()
        .requests()
        .get(&ApiVersionsRequest::KEY)
        .unwrap()
        .version
        .valid
        .end;
    assert_eq!(
        Some((newest, Some(env!("CARGO_PKG_NAME").to_owned()))),
        broker.api_versions.recv().await
    );
}

/// A broker that supports ApiVersions up to version 3 answers the client's newer request with
/// `UNSUPPORTED_VERSION`, naming version 3, and the client asks again at version 3 on the same
/// connection, as Kafka's [`NetworkClient`] does.
///
/// [`NetworkClient`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L983-L994
#[tokio::test]
async fn api_versions_falls_back_to_the_version_that_the_broker_names() {
    let mut broker = fake_broker(Behaviour::OldApiVersions {
        max: 3,
        advertised: true,
    })
    .await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;

    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
    assert_matches!(broker.api_versions.recv().await, Some((version, _)) if version > 3);
    assert_matches!(broker.api_versions.recv().await, Some((3, _)));
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// A broker that supports only version 0 of ApiVersions, and leaves ApiVersions out of its
/// `UNSUPPORTED_VERSION` response, gets the request again at version 0 on the same connection.
#[tokio::test]
async fn api_versions_falls_back_to_version_0_when_the_broker_names_none() {
    let mut broker = fake_broker(Behaviour::OldApiVersions {
        max: 0,
        advertised: false,
    })
    .await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;

    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
    assert_matches!(broker.api_versions.recv().await, Some((version, _)) if version > 0);
    assert_matches!(broker.api_versions.recv().await, Some((0, _)));
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

#[tokio::test]
async fn request_without_a_common_version_fails_and_keeps_the_connection() {
    let mut broker = fake_broker(Behaviour::Answer).await;

    // The fake broker does not list ApiVersions among its APIs.
    let mut unsupported = job(1, None, Duration::from_secs(5));
    unsupported.body = ApiVersionsRequest::default().into();
    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![unsupported, job(2, None, Duration::from_secs(5))],
    )
    .await;

    assert_eq!(
        Err(RequestFailure::Disconnected),
        outcomes[0].response.clone().map(|_| ())
    );
    // The application hears of it, as Kafka raises `UnsupportedVersionException`.
    assert_matches!(
        outcomes[0].failure,
        Some(Error::UnsupportedVersion {
            api_key: ApiVersionsRequest::KEY,
            max_version: None,
        })
    );
    assert!(outcomes[1].response.is_ok());
    assert_eq!(Some(BROKER_METADATA_MAX), broker.versions.recv().await);
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// A request whose deadline passed while it waited behind another is not sent, and the
/// connection stays open.
#[tokio::test]
async fn request_that_expired_in_the_queue_is_not_sent() {
    let mut broker = fake_broker(Behaviour::Answer).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![
            job(1, None, Duration::from_secs(5)),
            job(2, None, Duration::ZERO),
            job(3, None, Duration::from_secs(5)),
        ],
    )
    .await;

    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
    assert_eq!(
        Err(RequestFailure::TimedOut),
        outcomes[1].response.clone().map(|_| ())
    );
    assert!(outcomes[2].response.is_ok(), "{outcomes:?}");
    assert!(broker.versions.recv().await.is_some());
    assert!(broker.versions.recv().await.is_some());
    assert!(broker.versions.try_recv().is_err());
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// A request that the consumer stopped waiting for while it waited in the queue, such as a
/// commit that the application has seen fail, fails without being sent, and the connection
/// stays open.
#[tokio::test]
async fn abandoned_request_is_not_sent() {
    let mut broker = fake_broker(Behaviour::Answer).await;

    let outcomes = outcomes_unless_abandoned(
        broker_key(broker.port),
        &settings(1024 * 1024),
        vec![
            job(1, None, Duration::from_secs(5)),
            job(2, None, Duration::from_secs(5)),
            job(3, None, Duration::from_secs(5)),
        ],
        Arc::new(|id| *id == 2),
    )
    .await;

    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
    assert_eq!(
        Err(RequestFailure::TimedOut),
        outcomes[1].response.clone().map(|_| ())
    );
    assert!(outcomes[2].response.is_ok(), "{outcomes:?}");
    assert!(broker.versions.recv().await.is_some());
    assert!(broker.versions.recv().await.is_some());
    assert!(broker.versions.try_recv().is_err());
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// A request that the consumer stops waiting for while the connection is set up, such as a
/// commit that times out meanwhile, fails without being sent once the setup ends, and the
/// connection stays open.
#[tokio::test]
async fn request_abandoned_during_setup_is_not_sent() {
    let mut broker = fake_broker(Behaviour::SlowApiVersions).await;
    let abandoned = Arc::new(AtomicBool::new(false));

    // The consumer stops waiting for the first request while the broker holds back its answer
    // to ApiVersions.
    _ = tokio::spawn({
        let abandoned = Arc::clone(&abandoned);
        async move {
            tokio::time::sleep(SLOW_API_VERSIONS / 4).await;
            abandoned.store(true, Ordering::SeqCst);
        }
    });

    let outcomes = outcomes_unless_abandoned(
        broker_key(broker.port),
        &settings(1024 * 1024),
        vec![
            job(1, None, Duration::from_secs(5)),
            job(2, None, Duration::from_secs(5)),
        ],
        Arc::new(move |id| *id == 1 && abandoned.load(Ordering::SeqCst)),
    )
    .await;

    assert_eq!(
        Err(RequestFailure::TimedOut),
        outcomes[0].response.clone().map(|_| ())
    );
    assert!(outcomes[1].response.is_ok(), "{outcomes:?}");
    assert!(broker.versions.recv().await.is_some());
    assert!(broker.versions.try_recv().is_err());
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// A broker that refuses ApiVersions with `UNSUPPORTED_VERSION` at every version gets the
/// request at the client's newest version and then at version 0, on one connection. The
/// setup then fails, and the connection tries the next bootstrap broker.
#[tokio::test]
async fn api_versions_error_fails_the_setup() {
    let mut refusing = fake_broker(Behaviour::ApiVersionsError).await;
    let broker = fake_broker(Behaviour::Answer).await;
    let settings = ConnectionSettings {
        bootstrap: vec![url(refusing.port), url(broker.port)],
        ..settings(1024 * 1024)
    };

    let outcomes = outcomes_on(
        ConnectionKey::Bootstrap,
        &settings,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
    // The fake broker queues each request before it answers, so both are queued by now, and a
    // client that skips the retry fails this at once instead of waiting.
    assert_matches!(refusing.api_versions.try_recv(), Ok((version, _)) if version > 0);
    assert_matches!(refusing.api_versions.try_recv(), Ok((0, _)));
    assert_eq!(1, refusing.connections.load(Ordering::SeqCst));
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
}

/// A bootstrap broker that answers ApiVersions, and then closes the connection at every
/// request, does not keep the connection: the next attempt tries the next broker.
#[tokio::test]
async fn bootstrap_fails_over_after_a_failed_request() {
    let closing = fake_broker(Behaviour::Close).await;
    let broker = fake_broker(Behaviour::Answer).await;
    let settings = ConnectionSettings {
        bootstrap: vec![url(closing.port), url(broker.port)],
        ..settings(1024 * 1024)
    };

    let outcomes = outcomes_on(
        ConnectionKey::Bootstrap,
        &settings,
        vec![
            job(1, None, Duration::from_secs(5)),
            job(2, None, Duration::from_secs(5)),
        ],
    )
    .await;
    assert!(outcomes[0].response.is_err(), "{outcomes:?}");
    assert!(outcomes[1].response.is_ok(), "{outcomes:?}");
}

/// When every bootstrap broker fails, a refused TLS handshake on one of them reaches the
/// application, also when a later broker fails another way.
#[tokio::test]
async fn refusal_of_an_earlier_bootstrap_broker_is_surfaced() {
    let refusing = fake_broker(Behaviour::NotTls).await;
    let settings = ConnectionSettings {
        bootstrap: vec![url(refusing.port), url(dead_port().await)],
        security: Security::default().tls(Tls::new(TlsOptions::default()).unwrap()),
        ..settings(1024 * 1024)
    };

    let outcomes = outcomes_on(
        ConnectionKey::Bootstrap,
        &settings,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_matches!(outcomes[0].failure, Some(Error::Tls(_)));
}

/// A refused TLS handshake of an earlier bootstrap broker reaches the application also when
/// a later broker hangs until the request's deadline cancels the setup.
#[tokio::test]
async fn refusal_survives_a_setup_that_the_deadline_cancels() {
    let refusing = fake_broker(Behaviour::NotTls).await;
    let hanging = fake_broker(Behaviour::Hang).await;
    let settings = ConnectionSettings {
        bootstrap: vec![url(refusing.port), url(hanging.port)],
        security: Security::default().tls(Tls::new(TlsOptions::default()).unwrap()),
        ..settings(1024 * 1024)
    };

    // The request's deadline ends before the 10 s setup budget of the hanging broker.
    let outcomes = outcomes_on(
        ConnectionKey::Bootstrap,
        &settings,
        vec![job(1, None, Duration::from_millis(500))],
    )
    .await;
    assert_eq!(
        Err(RequestFailure::TimedOut),
        outcomes[0].response.clone().map(|_| ())
    );
    assert_matches!(outcomes[0].failure, Some(Error::Tls(_)));
}

#[tokio::test]
async fn request_without_a_response_times_out() {
    let broker = fake_broker(Behaviour::Silent).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_millis(200))],
    )
    .await;
    assert_eq!(
        Err(RequestFailure::TimedOut),
        outcomes[0].response.clone().map(|_| ())
    );
}

#[tokio::test]
async fn closed_connection_is_a_disconnection() {
    let broker = fake_broker(Behaviour::Close).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_eq!(
        Err(RequestFailure::Disconnected),
        outcomes[0].response.clone().map(|_| ())
    );
}

/// The fake broker announces a frame and sends none of it, so a client that accepted the size
/// would wait for the rest until the deadline, and report a timeout.
#[tokio::test]
async fn response_larger_than_the_cap_is_a_disconnection() {
    let broker = fake_broker(Behaviour::Oversize).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_eq!(
        Err(RequestFailure::Disconnected),
        outcomes[0].response.clone().map(|_| ())
    );
}

#[tokio::test]
async fn unreachable_broker_is_a_disconnection() {
    // A port that a listener held and released, so nothing listens on it.
    let port = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .local_addr()
        .unwrap()
        .port();

    let outcomes = outcomes(
        port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_eq!(
        Err(RequestFailure::Disconnected),
        outcomes[0].response.clone().map(|_| ())
    );
}

#[test]
fn coordinator_with_a_port_that_is_not_a_tcp_port_is_unreachable() {
    let coordinator = Destination::Coordinator(nisshi_sans_io::consumer::request::Coordinator {
        node_id: 1,
        host: "localhost".into(),
        port: 70_000,
    });
    assert_eq!(None, ConnectionKey::of(&coordinator));
}

#[test]
fn broker_target_writes_an_ipv6_host_in_brackets() {
    let key = ConnectionKey::Broker {
        node_id: 1,
        host: "::1".into(),
        port: 9092,
    };
    assert_eq!(
        vec!["tcp://[::1]:9092".to_owned()],
        key.targets(&[])
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn response_larger_than_the_cap_is_surfaced() {
    let broker = fake_broker(Behaviour::Oversize).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_matches!(
        outcomes[0].failure,
        Some(Error::ResponseTooLarge { max: 1_048_576, .. })
    );
}

#[tokio::test]
async fn closed_connection_is_not_surfaced() {
    let broker = fake_broker(Behaviour::Close).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_matches!(outcomes[0].failure, None);
}

/// A TLS handshake with a broker that does not use TLS fails, and the application hears of it,
/// as of a refused login.
#[tokio::test]
async fn refused_tls_handshake_is_surfaced() {
    let broker = fake_broker(Behaviour::NotTls).await;
    let settings = ConnectionSettings {
        security: Security::default().tls(Tls::new(TlsOptions::default()).unwrap()),
        ..settings(1024 * 1024)
    };

    let outcomes = outcomes_on(
        broker_key(broker.port),
        &settings,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_eq!(
        Err(RequestFailure::Disconnected),
        outcomes[0].response.clone().map(|_| ())
    );
    assert_matches!(outcomes[0].failure, Some(Error::Tls(_)));
}

#[tokio::test]
async fn connection_reconnects_after_a_failed_request() {
    let broker = fake_broker(Behaviour::CloseFirst).await;

    let outcomes = outcomes(
        broker.port,
        1024 * 1024,
        vec![
            job(1, None, Duration::from_secs(5)),
            job(2, None, Duration::from_secs(5)),
        ],
    )
    .await;

    assert_eq!(
        Err(RequestFailure::Disconnected),
        outcomes[0].response.clone().map(|_| ())
    );
    assert!(outcomes[1].response.is_ok(), "{outcomes:?}");
    assert_eq!(2, broker.connections.load(Ordering::SeqCst));
}

fn url(port: u16) -> Url {
    Url::parse(&format!("tcp://127.0.0.1:{port}")).unwrap()
}

#[tokio::test]
async fn bootstrap_fails_over_to_the_next_address() {
    let broker = fake_broker(Behaviour::Answer).await;
    let settings = ConnectionSettings {
        bootstrap: vec![url(dead_port().await), url(broker.port)],
        ..settings(1024 * 1024)
    };

    let outcomes = outcomes_on(
        ConnectionKey::Bootstrap,
        &settings,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
}

/// The first bootstrap broker accepts the connection and never answers, so only the setup
/// budget of the attempt lets the connection reach the second within the request's deadline.
#[tokio::test]
async fn bootstrap_fails_over_from_an_address_that_hangs() {
    let hanging = fake_broker(Behaviour::Hang).await;
    let broker = fake_broker(Behaviour::Answer).await;
    let settings = ConnectionSettings {
        bootstrap: vec![url(hanging.port), url(broker.port)],
        setup_timeout: Duration::from_millis(200),
        setup_timeout_max: Duration::from_secs(1),
        ..settings(1024 * 1024)
    };

    let outcomes = outcomes_on(
        ConnectionKey::Bootstrap,
        &settings,
        vec![job(1, None, Duration::from_secs(3))],
    )
    .await;
    assert!(outcomes[0].response.is_ok(), "{outcomes:?}");
}

#[test]
fn setup_budget_doubles_with_each_failure_up_to_the_maximum() {
    let mut worker = Worker {
        targets: Vec::new(),
        client_id: "test".into(),
        security: Security::default(),
        max_response_bytes: 0,
        setup_timeout: Duration::from_secs(10),
        setup_timeout_max: Duration::from_secs(30),
        setup_failures: 0,
        session: None,
        next_target: 0,
        refused: None,
    };

    let budgets = (0..4)
        .map(|failures| {
            worker.setup_failures = failures;
            worker.setup_budget().as_secs()
        })
        .collect::<Vec<_>>();
    assert_eq!(vec![10, 20, 30, 30], budgets);

    // A maximum below the initial budget caps it too, as Kafka's `ExponentialBackoff` does.
    worker.setup_timeout_max = Duration::from_secs(1);
    worker.setup_failures = 0;
    assert_eq!(Duration::from_secs(1), worker.setup_budget());
}

/// A connection whose task stops, as a panic or an abort stops it, reports each of its
/// requests, so that the driver does not count them in flight until their timeout.
#[tokio::test]
async fn stopped_task_reports_its_requests() {
    let mut broker = fake_broker(Behaviour::Silent).await;
    let (sender, mut receiver) = mpsc::channel(8);
    let connection = NodeConnection::spawn(
        broker_key(broker.port),
        &settings(1024),
        sender,
        nothing_abandoned(),
    );

    connection
        .try_send(job(1, None, Duration::from_secs(30)))
        .unwrap();
    connection
        .try_send(job(2, None, Duration::from_secs(30)))
        .unwrap();
    // The first request has reached the broker, which never answers it.
    assert!(broker.versions.recv().await.is_some());
    connection.task.abort();

    let mut ids = Vec::new();
    for _ in 0..2 {
        let outcome = timeout(Duration::from_secs(5), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            Err(RequestFailure::Disconnected),
            outcome.response.map(|_| ())
        );
        ids.push(outcome.id);
    }
    assert_eq!(vec![1, 2], ids);
}

/// The login is the first exchange of a SASL connection, so the fake broker answers the
/// SaslHandshake request with the oversized prefix.
#[tokio::test]
async fn response_before_the_login_is_capped_small() {
    let broker = fake_broker(Behaviour::Oversize).await;
    let settings = ConnectionSettings {
        security: Security::default().sasl(crate::Sasl::new(
            crate::SaslMechanism::Plain,
            "user",
            "password",
        )),
        ..settings(usize::MAX)
    };

    let outcomes = outcomes_on(
        broker_key(broker.port),
        &settings,
        vec![job(1, None, Duration::from_secs(5))],
    )
    .await;
    assert_matches!(
        outcomes[0].failure,
        Some(Error::ResponseTooLarge {
            max: PRE_AUTHENTICATION_RESPONSE_BYTES,
            ..
        })
    );
}

/// The worker opens a new connection, which logs in again, rather than send on one whose SASL
/// session ends, as the pool discards such a connection.
#[tokio::test]
async fn expiring_session_reconnects() {
    let broker = fake_broker(Behaviour::Answer).await;
    let mut worker = Worker {
        targets: vec![url(broker.port)],
        client_id: "test".into(),
        security: Security::default(),
        max_response_bytes: 1024 * 1024,
        setup_timeout: Duration::from_secs(5),
        setup_timeout_max: Duration::from_secs(5),
        setup_failures: 0,
        session: None,
        next_target: 0,
        refused: None,
    };

    assert!(
        worker
            .exchange(job(1, None, Duration::from_secs(5)).body, None, || true)
            .await
            .is_ok()
    );
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));

    if let Some(session) = worker.session.as_mut() {
        session.connection.session_expires =
            std::time::Instant::now().checked_sub(Duration::from_secs(1));
    }
    assert!(
        worker
            .exchange(job(2, None, Duration::from_secs(5)).body, None, || true)
            .await
            .is_ok()
    );
    assert_eq!(2, broker.connections.load(Ordering::SeqCst));
}
