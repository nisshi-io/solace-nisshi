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

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
use nisshi_client::{
    BytesConnectionService, ConnectionManager, FrameConnectionLayer, FramePoolLayer,
    RequestConnectionLayer, RequestPoolLayer,
};
use nisshi_otel::meter_provider;
use nisshi_sans_io::{
    ApiKey, DescribeConfigsRequest, ErrorCode, FindCoordinatorRequest, FindCoordinatorResponse,
    MetadataRequest, ProduceRequest, RequestInput, find_coordinator_response::Coordinator,
    topic_config,
};
use nisshi_service::{
    BytesFrameLayer, FrameApiKeyMatcher, FrameRequestLayer, TcpBytesLayer, TcpContextLayer,
    TcpListenerInput, TcpListenerLayer, host_port,
};
use opentelemetry::{InstrumentationScope, global, metrics::Meter};
use opentelemetry_otlp::ExporterBuildError;
use opentelemetry_sdk::error::OTelSdkError;
use opentelemetry_semantic_conventions::SCHEMA_URL;
use rama::{
    Layer, Service,
    extensions::Extensions,
    layer::{HijackLayer, MapErrLayer, MapInputLayer, MapOutputLayer},
};
use std::{
    fmt, io,
    path::PathBuf,
    sync::{Arc, LazyLock},
};
use tokio::{
    net::TcpListener,
    task::{JoinError, JoinSet},
};
use tokio_util::sync::CancellationToken;
use tracing::debug;
use tracing_subscriber::filter::ParseError;
use url::Url;

use crate::{
    acks_zero::AcksZeroLayer,
    produce::BatchProduceLayer,
    record::{ConnectionLayer, RecordLayer, Recorder},
    topic::{ResourceConfig, ResourceConfigValue, ResourceConfigValueMatcher, TopicConfigLayer},
};

mod acks_zero;
mod metadata;
mod produce;
mod record;
mod sasl;
mod topic;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    Client(#[from] nisshi_client::Error),
    ExporterBuild(Arc<ExporterBuildError>),
    FrameTooBig(usize),
    Io(Arc<io::Error>),
    Join(Arc<JoinError>),
    Otel(#[from] nisshi_otel::Error),
    OtelSdk(Arc<OTelSdkError>),
    ParseFilter(Arc<ParseError>),
    Protocol(#[from] nisshi_sans_io::Error),
    ResourceLock {
        name: String,
        key: Option<String>,
        value: Option<ResourceConfigValue>,
    },
    Service(#[from] nisshi_service::Error),
    UnknownHost(Url),
    Message(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<JoinError> for Error {
    fn from(value: JoinError) -> Self {
        Self::Join(Arc::new(value))
    }
}

impl From<OTelSdkError> for Error {
    fn from(value: OTelSdkError) -> Self {
        Self::OtelSdk(Arc::new(value))
    }
}

impl From<ExporterBuildError> for Error {
    fn from(value: ExporterBuildError) -> Self {
        Self::ExporterBuild(Arc::new(value))
    }
}

impl From<ParseError> for Error {
    fn from(value: ParseError) -> Self {
        Self::ParseFilter(Arc::new(value))
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Self::Io(Arc::new(value))
    }
}

pub(crate) static METER: LazyLock<Meter> = LazyLock::new(|| {
    global::meter_with_scope(
        InstrumentationScope::builder(env!("CARGO_PKG_NAME"))
            .with_version(env!("CARGO_PKG_VERSION"))
            .with_schema_url(SCHEMA_URL)
            .build(),
    )
});

/// The default maximum number of connections from the proxy to its origin.
///
/// Every client of the proxy shares these connections, and the origin holds a fetch or a
/// JoinGroup on its connection until it answers. So the pool needs about one connection
/// for each client that waits on the origin at the same time. The pool opens a connection
/// only when a request needs one, so a large maximum costs nothing while the proxy is
/// quiet.
const ORIGIN_POOL_MAX_SIZE: usize = 256;

/// Returns the `FindCoordinator` request that the proxy sends to its origin for a client's
/// `request`.
///
/// A v0 client request has a `key` and no `key_type`, and the origin may be asked at v1 or
/// later, where `key_type` is mandatory: a v0 request asks for a group coordinator, so the
/// key type is 0.
fn origin_find_coordinator_request(request: FindCoordinatorRequest) -> FindCoordinatorRequest {
    FindCoordinatorRequest::default()
        .key_type(request.key_type.or(Some(0)))
        .coordinator_keys(
            request
                .coordinator_keys
                .or(request.key.map(|key| vec![key])),
        )
}

#[derive(Clone, Debug)]
pub struct Proxy {
    listener: Url,
    advertised_listener: Url,
    origin: Url,
    origin_pool_max_size: usize,
    record: Option<PathBuf>,
    cancellation: CancellationToken,
}

impl Proxy {
    pub fn new(listener: Url, advertised_listener: Url, origin: Url) -> Self {
        Self {
            listener,
            advertised_listener,
            origin,
            origin_pool_max_size: ORIGIN_POOL_MAX_SIZE,
            record: None,
            cancellation: CancellationToken::new(),
        }
    }

    /// Returns a proxy with the given origin pool maximum size: the most connections
    /// that the proxy opens to its origin, by default 256.
    pub fn origin_pool_max_size(self, origin_pool_max_size: usize) -> Self {
        Self {
            origin_pool_max_size,
            ..self
        }
    }

    /// Returns a proxy that records each request of its clients and each response that they
    /// receive in the file at `record`, one JSON object per line, or records nothing for `None`.
    ///
    /// The first line names the format version and a random id of the recording. Each later line
    /// holds the client connection's number, the direction (`request`, `response`, or `error`
    /// when the proxy fails a request), the microseconds since the proxy started, the request's
    /// API key, version, correlation id and client id, and the message body. The proxy leaves out
    /// the response to a successful `acks=0` Produce, because the client receives none.
    ///
    /// A byte field is written as its length and SHA-256, and a password, SCRAM credential or
    /// token HMAC as its length only. Each configuration value of an AlterConfigs or
    /// IncrementalAlterConfigs request is written as `[hidden]`. Every byte field of a JoinGroup
    /// or SyncGroup request or response is written whole, in hexadecimal: the consumer
    /// protocol's subscriptions and assignments, with the user data of a custom assignor. So
    /// anyone who reads the file can recover those bytes.
    ///
    /// The proxy creates the file once the origin answers, fails when it exists, and does not
    /// rotate it. On Unix, only the file's owner can read it. On other platforms the file gets
    /// the platform's default permissions. A client request waits while the file falls
    /// behind, so the recording keeps every line, and the proxy stops when a write fails. The
    /// format is unstable.
    pub fn record(self, record: Option<PathBuf>) -> Self {
        Self { record, ..self }
    }

    /// Returns a proxy that stops accepting connections, and ends its open ones, when
    /// `cancellation` is cancelled. A recording proxy then writes every queued line before
    /// [`Proxy::serve`] returns.
    pub fn cancellation(self, cancellation: CancellationToken) -> Self {
        Self {
            cancellation,
            ..self
        }
    }

    pub async fn listen(&self) -> Result<(), Error> {
        let listener = TcpListener::bind(host_port(self.listener.clone()).await?).await?;
        self.serve(listener).await
    }

    /// Serves clients that connect to `listener`, which the caller has already bound,
    /// instead of binding the proxy's listener URL.
    pub async fn serve(&self, listener: TcpListener) -> Result<(), Error> {
        debug!(%self.listener, %self.advertised_listener, %self.origin);

        let configuration = ResourceConfig::default();

        // The pool connects to the origin before it returns, and the origin may never answer,
        // so a cancellation also ends this wait.
        let pool = tokio::select! {
            pool = ConnectionManager::builder(self.origin.clone())
                .client_id(Some(env!("CARGO_PKG_NAME").into()))
                .max_size(self.origin_pool_max_size)
                .build() => pool.inspect(|pool| debug!(?pool))?,
            () = self.cancellation.cancelled() => return Ok(()),
        };

        // The recording starts once the origin answers, so a proxy that never reaches its
        // origin leaves no recording.
        let (recorder, writer) = match &self.record {
            Some(path) => Recorder::create(path)
                .await
                .map(|(recorder, writer)| (Some(recorder), Some(writer)))?,
            None => (None, None),
        };

        let request_origin = (
            MapErrLayer::new(Error::from),
            RequestPoolLayer::new(pool.clone()),
            RequestConnectionLayer,
        )
            .into_layer(BytesConnectionService);

        let frame_origin = (
            MapErrLayer::new(Error::from),
            FramePoolLayer::new(pool.clone()),
            FrameConnectionLayer,
        )
            .into_layer(BytesConnectionService);

        let host = String::from(self.advertised_listener.host_str().unwrap_or("localhost"));
        let port = i32::from(self.advertised_listener.port().unwrap_or(9092));

        let meta = HijackLayer::new(
            FrameApiKeyMatcher(MetadataRequest::KEY),
            metadata::service(request_origin.clone(), host.clone(), port),
        );

        let host = String::from(self.advertised_listener.host_str().unwrap_or("localhost"));

        let find_coordinator = HijackLayer::new(
            FrameApiKeyMatcher(FindCoordinatorRequest::KEY),
            (
                FrameRequestLayer::<FindCoordinatorRequest>::new(),
                MapInputLayer::new(move |input: RequestInput<FindCoordinatorRequest>| {
                    origin_find_coordinator_request(input.request)
                }),
                MapOutputLayer::new(move |response: FindCoordinatorResponse| {
                    let coordinators = response.coordinators.as_ref().map(|coordinators| {
                        coordinators
                            .iter()
                            .map(|coordinator| {
                                Coordinator::default()
                                    .key(coordinator.key.clone())
                                    .error_code(coordinator.error_code)
                                    .host(host.clone())
                                    .port(port)
                                    .node_id(coordinator.node_id)
                            })
                            .collect()
                    });

                    let coordinator = response
                        .coordinators
                        .as_deref()
                        .and_then(|coordinators| coordinators.first());

                    FindCoordinatorResponse::default()
                        .throttle_time_ms(Some(0))
                        .coordinators(coordinators)
                        .error_code(
                            response
                                .error_code
                                .or(coordinator.map(|coordinator| coordinator.error_code)),
                        )
                        .error_message(
                            response
                                .error_message
                                .or(coordinator
                                    .and_then(|coordinator| coordinator.error_message.clone()))
                                .or(Some("NONE".into())),
                        )
                        .host(Some(host.clone()))
                        .port(Some(port))
                        .node_id(
                            response
                                .node_id
                                .or(coordinator.map(|coordinator| coordinator.node_id)),
                        )
                }),
            )
                .into_layer(request_origin.clone()),
        );

        let produce_origin =
            MapInputLayer::new(|input: RequestInput<ProduceRequest>| input.request)
                .into_layer(request_origin.clone());

        let produce = HijackLayer::new(
            FrameApiKeyMatcher(ProduceRequest::KEY),
            (
                FrameRequestLayer::<ProduceRequest>::new(),
                AcksZeroLayer,
                TopicConfigLayer::new(
                    configuration.clone(),
                    MapInputLayer::new(|input: RequestInput<DescribeConfigsRequest>| input.request)
                        .into_layer(request_origin.clone()),
                ),
            )
                .into_layer(
                    HijackLayer::new(
                        ResourceConfigValueMatcher::new(
                            configuration.clone(),
                            topic_config::BATCH,
                            "true",
                        ),
                        BatchProduceLayer::new(configuration.clone())
                            .into_layer(produce_origin.clone()),
                    )
                    .into_layer(produce_origin.clone()),
                ),
        );

        // We box the frame service, because its nested type is deep enough that the
        // compiler exceeds its query depth limit when it computes the layout of the
        // listener's accept loop.
        let frame = (
            recorder.clone().map(RecordLayer::new),
            sasl::reject_layer(),
            meta,
            produce,
            find_coordinator,
        )
            .into_layer(frame_origin)
            .boxed();

        let s = (
            TcpListenerLayer::new(self.cancellation.clone()),
            TcpContextLayer::default(),
            recorder.map(ConnectionLayer::new),
            TcpBytesLayer,
            BytesFrameLayer::default(),
        )
            .into_layer(frame);

        let mut serving = Box::pin(s.serve(TcpListenerInput {
            listener,
            extensions: Extensions::default(),
        }));

        let Some(mut writer) = writer else {
            return serving.await;
        };

        let served = tokio::select! {
            served = &mut serving => served,
            written = &mut writer => {
                return Err(written?.err().unwrap_or_else(|| {
                    Error::Message("recording: the writer stopped".into())
                }));
            }
        };

        // The writer ends after the last recorder is dropped: the accept loop dropped the
        // recorders of the connections when it ended, and the listener holds the others.
        drop(serving);
        drop(s);
        served.and(writer.await?)
    }

    /// Runs a proxy with the given listener, advertised listener and origin, as
    /// [`Proxy::run`] does, without a recording.
    pub async fn main(
        listener_url: Url,
        advertised_listener_url: Url,
        origin_url: Url,
        otlp_endpoint_url: Option<Url>,
    ) -> Result<ErrorCode, Error> {
        Proxy::new(listener_url, advertised_listener_url, origin_url)
            .run(otlp_endpoint_url)
            .await
    }

    /// Listens on the proxy's listener URL until the process receives an interrupt or, on
    /// Unix, a terminate signal, and exports the proxy's metrics to `otlp_endpoint_url`, when
    /// one is given. The signal cancels the proxy's cancellation token.
    pub async fn run(self, otlp_endpoint_url: Option<Url>) -> Result<ErrorCode, Error> {
        let mut set = JoinSet::new();

        let meter_provider = otlp_endpoint_url.map_or(Ok(None), |otlp_endpoint_url| {
            meter_provider(otlp_endpoint_url, env!("CARGO_PKG_NAME")).map(Some)
        })?;

        let signals = tokio::spawn(cancel_on_signal(self.cancellation.clone()));
        _ = set.spawn(async move { self.listen().await });

        let mut outcome = Ok(());
        while let Some(joined) = set.join_next().await {
            outcome = outcome.and(joined?);
        }
        signals.abort();

        if let Some(meter_provider) = meter_provider {
            meter_provider
                .force_flush()
                .inspect(|force_flush| debug!(?force_flush))?;

            meter_provider
                .shutdown()
                .inspect(|shutdown| debug!(?shutdown))?;
        }

        outcome.map(|()| ErrorCode::None)
    }
}

/// Cancels `cancellation` when the process receives an interrupt or, on Unix, a terminate
/// signal, so that a recording proxy writes its queued lines before it exits.
async fn cancel_on_signal(cancellation: CancellationToken) -> Result<(), Error> {
    #[cfg(unix)]
    let terminate = async {
        _ = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?
            .recv()
            .await;
        Ok::<_, io::Error>(())
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<Result<(), io::Error>>();

    tokio::select! {
        interrupted = tokio::signal::ctrl_c() => interrupted?,
        terminated = terminate => terminated?,
    }
    debug!("stopping on a signal");
    cancellation.cancel();
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{fs::File, sync::Arc, thread};

    use nisshi_sans_io::{
        DescribeConfigsRequest, DescribeConfigsResponse, Frame, FrameInput, Header,
        MetadataResponse, ProduceResponse,
    };
    use nisshi_service::{FrameService, RequestApiKeyMatcher, ResponseService};
    use rama::extensions::Extensions;
    use tracing::subscriber::DefaultGuard;
    use tracing_subscriber::EnvFilter;

    use super::*;

    fn init_tracing() -> Result<DefaultGuard, Error> {
        Ok(tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_level(true)
                .with_line_number(true)
                .with_thread_names(false)
                .with_env_filter(
                    EnvFilter::from_default_env()
                        .add_directive(format!("{}=debug", env!("CARGO_CRATE_NAME")).parse()?),
                )
                .with_writer(
                    thread::current()
                        .name()
                        .ok_or(Error::Message(String::from("unnamed thread")))
                        .and_then(|name| {
                            File::create(format!("../logs/{}/{name}.log", env!("CARGO_PKG_NAME"),))
                                .map_err(Into::into)
                        })
                        .map(Arc::new)?,
                )
                .finish(),
        ))
    }

    #[test]
    fn v0_find_coordinator_request_encodes_at_the_newest_version() -> Result<(), Error> {
        let _guard = init_tracing()?;

        // A v0 client sends a key and no key type.
        let request = origin_find_coordinator_request(
            FindCoordinatorRequest::default().key(Some("g".into())),
        );

        let decoded = Frame::request(
            Header::Request {
                api_key: FindCoordinatorRequest::KEY,
                api_version: 4,
                correlation_id: 0,
                client_id: Some("abc".into()),
            },
            request.into(),
        )
        .and_then(Frame::request_from_bytes)?;

        let request = FindCoordinatorRequest::try_from(decoded.body)?;
        assert_eq!(Some(0), request.key_type);
        assert_eq!(Some(vec![String::from("g")]), request.coordinator_keys);

        Ok(())
    }

    #[tokio::test]
    async fn produce_hijack() -> Result<(), Error> {
        let _guard = init_tracing()?;

        const THROTTLE_TIME_MS: Option<i32> = Some(43234);

        let produce = HijackLayer::new(
            FrameApiKeyMatcher(ProduceRequest::KEY),
            FrameRequestLayer::<ProduceRequest>::new().into_layer(ResponseService::new(
                |_req: RequestInput<ProduceRequest>| {
                    Ok::<_, Error>(ProduceResponse::default().throttle_time_ms(THROTTLE_TIME_MS))
                },
            )),
        )
        .into_layer(FrameRequestLayer::<ProduceRequest>::new().into_layer(
            ResponseService::new(|_req: RequestInput<ProduceRequest>| {
                Ok::<_, Error>(ProduceResponse::default())
            }),
        ));

        let frame = produce
            .serve(FrameInput {
                frame: Frame {
                    size: 0,
                    header: Header::Request {
                        api_key: ProduceRequest::KEY,
                        api_version: 12,
                        correlation_id: 12321,
                        client_id: Some("abc".into()),
                    },
                    body: ProduceRequest::default().into(),
                },
                extensions: Extensions::default(),
            })
            .await?;

        let response = ProduceResponse::try_from(frame.body)?;
        assert_eq!(THROTTLE_TIME_MS, response.throttle_time_ms);

        Ok(())
    }

    #[tokio::test]
    async fn request_api_matcher() -> Result<(), Error> {
        let _guard = init_tracing()?;

        const THROTTLE_TIME_MS: Option<i32> = Some(43234);

        let service = HijackLayer::new(
            RequestApiKeyMatcher(ProduceRequest::KEY),
            ResponseService::new(|_req: RequestInput<ProduceRequest>| {
                Ok::<_, Error>(ProduceResponse::default().throttle_time_ms(THROTTLE_TIME_MS))
            }),
        )
        .into_layer(ResponseService::new(
            |_req: RequestInput<ProduceRequest>| Ok::<_, Error>(ProduceResponse::default()),
        ));

        let response = service
            .serve(RequestInput {
                request: ProduceRequest::default(),
                extensions: Extensions::default(),
            })
            .await?;

        assert_eq!(THROTTLE_TIME_MS, response.throttle_time_ms);

        Ok(())
    }

    #[tokio::test]
    async fn frame_topic_config() -> Result<(), Error> {
        let _guard = init_tracing()?;

        let configuration = ResourceConfig::default();
        const THROTTLE_TIME_MS: Option<i32> = Some(43234);

        let service = HijackLayer::new(
            FrameApiKeyMatcher(ProduceRequest::KEY),
            (
                FrameRequestLayer::<ProduceRequest>::new(),
                TopicConfigLayer::new(
                    configuration.clone(),
                    ResponseService::new(|_req: RequestInput<DescribeConfigsRequest>| {
                        Ok::<_, Error>(DescribeConfigsResponse::default())
                    }),
                ),
            )
                .into_layer(ResponseService::new(
                    |_req: RequestInput<ProduceRequest>| {
                        Ok::<_, Error>(
                            ProduceResponse::default().throttle_time_ms(THROTTLE_TIME_MS),
                        )
                    },
                )),
        )
        .into_layer(FrameService::new(|_req: FrameInput| {
            Ok::<_, Error>(Frame {
                size: 0,
                header: Header::Response {
                    correlation_id: 12321,
                },
                body: MetadataResponse::default().into(),
            })
        }));

        let response = service
            .serve(FrameInput {
                frame: Frame {
                    size: 0,
                    header: Header::Request {
                        api_key: ProduceRequest::KEY,
                        api_version: 123,
                        correlation_id: 321,
                        client_id: Some("abc".into()),
                    },
                    body: ProduceRequest::default().into(),
                },
                extensions: Extensions::default(),
            })
            .await?;

        assert!(ProduceResponse::try_from(response.body).is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn response_topic_config() -> Result<(), Error> {
        let configuration = ResourceConfig::default();
        const THROTTLE_TIME_MS: Option<i32> = Some(43234);

        let service = TopicConfigLayer::new(
            configuration,
            ResponseService::new(|_req: RequestInput<DescribeConfigsRequest>| {
                Ok::<_, Error>(DescribeConfigsResponse::default())
            }),
        )
        .layer(ResponseService::new(
            |_req: RequestInput<ProduceRequest>| {
                Ok::<_, Error>(ProduceResponse::default().throttle_time_ms(THROTTLE_TIME_MS))
            },
        ));

        let response = service
            .serve(RequestInput::from(ProduceRequest::default()))
            .await?;

        assert_eq!(THROTTLE_TIME_MS, response.throttle_time_ms);

        Ok(())
    }

    #[tokio::test]
    async fn frame_api_matcher() -> Result<(), Error> {
        let service = HijackLayer::new(
            FrameApiKeyMatcher(ProduceRequest::KEY),
            FrameRequestLayer::<ProduceRequest>::new().into_layer(ResponseService::new(
                |_req: RequestInput<ProduceRequest>| Ok::<_, Error>(ProduceResponse::default()),
            )),
        )
        .into_layer(FrameService::new(|_req: FrameInput| {
            Ok::<_, Error>(Frame {
                size: 0,
                header: Header::Response {
                    correlation_id: 12321,
                },
                body: MetadataResponse::default().into(),
            })
        }));

        let response = service
            .serve(
                Frame {
                    size: 0,
                    header: Header::Request {
                        api_key: ProduceRequest::KEY,
                        api_version: 123,
                        correlation_id: 321,
                        client_id: Some("abc".into()),
                    },
                    body: ProduceRequest::default().into(),
                }
                .into(),
            )
            .await?;

        assert!(ProduceResponse::try_from(response.body).is_ok());

        let response = service
            .serve(
                Frame {
                    size: 0,
                    header: Header::Request {
                        api_key: MetadataRequest::KEY,
                        api_version: 123,
                        correlation_id: 321,
                        client_id: Some("abc".into()),
                    },
                    body: MetadataRequest::default().into(),
                }
                .into(),
            )
            .await?;

        assert!(MetadataResponse::try_from(response.body).is_ok());

        Ok(())
    }
}
