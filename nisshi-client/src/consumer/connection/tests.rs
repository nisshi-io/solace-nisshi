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
        atomic::{AtomicUsize, Ordering},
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
    /// Supports only version 0 of ApiVersions, as a broker older than Kafka 2.4 does, and
    /// answers every other request as `Answer` does.
    OldApiVersions,
}

/// A broker on a local port that answers ApiVersions, and then behaves as its [`Behaviour`].
struct FakeBroker {
    port: u16,
    /// The version of each request after ApiVersions.
    versions: mpsc::UnboundedReceiver<i16>,
    /// The version and the client software name of each ApiVersions request.
    api_versions: mpsc::UnboundedReceiver<(i16, Option<String>)>,
    /// The connections that the broker accepted.
    connections: Arc<AtomicUsize>,
}

async fn fake_broker(behaviour: Behaviour) -> FakeBroker {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (versions, received) = mpsc::unbounded_channel();
    let (api_versions, api_versions_received) = mpsc::unbounded_channel();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&connections);

    _ = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let earlier = accepted.fetch_add(1, Ordering::SeqCst);
            let behaviour = match behaviour {
                Behaviour::CloseFirst if earlier == 0 => Behaviour::Close,
                Behaviour::CloseFirst => Behaviour::Answer,
                behaviour => behaviour,
            };
            _ = tokio::spawn(serve(
                stream,
                behaviour,
                versions.clone(),
                api_versions.clone(),
            ));
        }
    });

    FakeBroker {
        port,
        versions: received,
        api_versions: api_versions_received,
        connections,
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

            if matches!(behaviour, Behaviour::OldApiVersions) && api_version > 0 {
                response_version = 0;
                ApiVersionsResponse::default()
                    .error_code(ErrorCode::UnsupportedVersion.into())
                    .api_keys(Some(vec![
                        ApiVersion::default()
                            .api_key(ApiVersionsRequest::KEY)
                            .min_version(0)
                            .max_version(0),
                    ]))
                    .into()
            } else {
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
                | Behaviour::OldApiVersions => MetadataResponse::default()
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

/// Sends `jobs`, one after the other's outcome, on the connection `key`, and returns their
/// outcomes.
async fn outcomes_on(
    key: ConnectionKey,
    settings: &ConnectionSettings,
    jobs: Vec<Job<u64>>,
) -> Vec<Outcome<u64>> {
    let (sender, mut receiver) = mpsc::channel(8);
    let connection = NodeConnection::spawn(key, settings, sender);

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

/// Kafka's `NetworkClient` sends ApiVersions again, at the newest version that the broker
/// names, when the broker answers `UNSUPPORTED_VERSION` with a response of version 0.
#[tokio::test]
async fn api_versions_falls_back_to_the_version_that_the_broker_supports() {
    let mut broker = fake_broker(Behaviour::OldApiVersions).await;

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
    assert!(outcomes[1].response.is_ok());
    assert_eq!(Some(BROKER_METADATA_MAX), broker.versions.recv().await);
    assert_eq!(1, broker.connections.load(Ordering::SeqCst));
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
    };

    let budgets = (0..4)
        .map(|failures| {
            worker.setup_failures = failures;
            worker.setup_budget().as_secs()
        })
        .collect::<Vec<_>>();
    assert_eq!(vec![10, 20, 30, 30], budgets);
}

/// A connection whose task stops, as a panic or an abort stops it, reports each of its
/// requests, so that the driver does not count them in flight until their timeout.
#[tokio::test]
async fn stopped_task_reports_its_requests() {
    let broker = fake_broker(Behaviour::Silent).await;
    let (sender, mut receiver) = mpsc::channel(8);
    let connection = NodeConnection::spawn(broker_key(broker.port), &settings(1024), sender);

    connection
        .try_send(job(1, None, Duration::from_secs(30)))
        .unwrap();
    connection
        .try_send(job(2, None, Duration::from_secs(30)))
        .unwrap();
    // The first request has reached the broker, which never answers it.
    let mut versions = broker.versions;
    assert!(versions.recv().await.is_some());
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
