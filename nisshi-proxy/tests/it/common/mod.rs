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

//! An origin, a proxy in front of it, and a client request, for the tests of the proxy.

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use nisshi_proxy::Proxy;
use nisshi_sans_io::{
    ApiKey as _, ApiVersionsRequest, ApiVersionsResponse, Body, DescribeConfigsRequest,
    DescribeConfigsResponse, ErrorCode, Frame, FrameInput, Header, MetadataRequest,
    MetadataResponse, ProduceRequest, ProduceResponse, SaslAuthenticateResponse,
    SaslHandshakeResponse,
    api_versions_response::ApiVersion,
    describe_configs_response::DescribeConfigsResult,
    produce_response::{PartitionProduceResponse, TopicProduceResponse},
};
use nisshi_service::{
    BytesFrameLayer, BytesTcpService, Error as ServiceError, FrameBytesLayer, FrameService,
    TcpListenerInput, TcpListenerLayer, TcpStreamLayer,
};
use rama::{
    Layer as _, Service as _,
    error::BoxError,
    extensions::Extensions,
    tcp::{TcpStream, TokioTcpStream},
};
use tokio::{net::TcpListener, task::JoinSet};
use tokio_util::sync::CancellationToken;
use url::Url;

pub(crate) const METADATA_VERSION: i16 = 12;
pub(crate) const PRODUCE_VERSION: i16 = 9;

/// The origin rejects every partition of this topic.
pub(crate) const REJECTED_TOPIC: &str = "rejected";

/// The API key of each request that reached the origin, in arrival order.
pub(crate) type Received = Arc<Mutex<Vec<i16>>>;

/// The options of a proxy that [`proxy_with_origin`] starts.
#[derive(Clone, Debug, Default)]
pub(crate) struct ProxyOptions {
    /// The file that the proxy records to, if any.
    pub(crate) record: Option<PathBuf>,

    /// The token that stops the origin and the proxy.
    pub(crate) cancellation: CancellationToken,
}

/// Returns a new path in the temporary folder for a recording.
pub(crate) fn temporary_recording_path() -> PathBuf {
    std::env::temp_dir().join(format!("record-{}.jsonl", uuid::Uuid::new_v4()))
}

/// Runs an origin that records the API key of each request it receives. It answers
/// SaslHandshake and SaslAuthenticate with success, so a forwarded SASL request also
/// shows up as a wrong error code at the client. It answers a Produce with success,
/// except for the partitions of [`REJECTED_TOPIC`], and describes every topic without
/// configurations.
pub(crate) async fn origin(
    listener: TcpListener,
    received: Received,
    cancellation: CancellationToken,
) -> Result<(), BoxError> {
    let service = (
        TcpListenerLayer::new(cancellation),
        TcpStreamLayer,
        BytesFrameLayer::default(),
    )
        .into_layer(FrameService::new(move |input: FrameInput| {
            let api_key = input.frame.api_key()?;
            let correlation_id = input.frame.correlation_id()?;
            received.lock().unwrap().push(api_key);

            let body: Body = match input.frame.body {
                Body::ApiVersionsRequest(_) => ApiVersionsResponse::default()
                    .error_code(ErrorCode::None.into())
                    .api_keys(Some(
                        [
                            (ApiVersionsRequest::KEY, 3),
                            (MetadataRequest::KEY, METADATA_VERSION),
                            (ProduceRequest::KEY, PRODUCE_VERSION),
                            (DescribeConfigsRequest::KEY, 4),
                        ]
                        .into_iter()
                        .map(|(api_key, max_version)| {
                            ApiVersion::default()
                                .api_key(api_key)
                                .min_version(0)
                                .max_version(max_version)
                        })
                        .collect(),
                    ))
                    .throttle_time_ms(Some(0))
                    .into(),

                Body::MetadataRequest(_) => MetadataResponse::default()
                    .brokers(Some([].into()))
                    .topics(Some([].into()))
                    .cluster_id(Some("origin".into()))
                    .controller_id(Some(111))
                    .throttle_time_ms(Some(0))
                    .cluster_authorized_operations(Some(-1))
                    .into(),

                Body::SaslHandshakeRequest(_) => SaslHandshakeResponse::default()
                    .error_code(ErrorCode::None.into())
                    .mechanisms(Some(["PLAIN".into()].into()))
                    .into(),

                Body::SaslAuthenticateRequest(_) => SaslAuthenticateResponse::default()
                    .error_code(ErrorCode::None.into())
                    .session_lifetime_ms(Some(0))
                    .into(),

                Body::DescribeConfigsRequest(request) => describe_configs_response(request).into(),

                Body::ProduceRequest(request) => produce_response(request).into(),

                _ => {
                    return Err(ServiceError::Message(format!(
                        "unexpected api key {api_key}"
                    )));
                }
            };

            Ok::<_, ServiceError>(Frame {
                size: 0,
                header: Header::Response { correlation_id },
                body,
            })
        }));

    service
        .serve(TcpListenerInput {
            listener,
            extensions: Extensions::default(),
        })
        .await
        .map_err(Into::into)
}

fn describe_configs_response(request: DescribeConfigsRequest) -> DescribeConfigsResponse {
    DescribeConfigsResponse::default()
        .throttle_time_ms(0)
        .results(Some(
            request
                .resources
                .unwrap_or_default()
                .into_iter()
                .map(|resource| {
                    DescribeConfigsResult::default()
                        .error_code(ErrorCode::None.into())
                        .resource_type(resource.resource_type)
                        .resource_name(resource.resource_name)
                        .configs(Some(vec![]))
                })
                .collect(),
        ))
}

fn produce_response(request: ProduceRequest) -> ProduceResponse {
    ProduceResponse::default()
        .responses(request.topic_data.map(|topics| {
            topics
                .into_iter()
                .map(|topic| {
                    let error_code = if topic.name == REJECTED_TOPIC {
                        ErrorCode::UnknownTopicOrPartition
                    } else {
                        ErrorCode::None
                    };

                    TopicProduceResponse::default()
                        .name(topic.name)
                        .partition_responses(topic.partition_data.map(|partitions| {
                            partitions
                                .into_iter()
                                .map(|partition| {
                                    PartitionProduceResponse::default()
                                        .index(partition.index)
                                        .error_code(error_code.into())
                                        .base_offset(0)
                                        .log_append_time_ms(Some(-1))
                                        .log_start_offset(Some(0))
                                        .record_errors(Some([].into()))
                                })
                                .collect()
                        }))
                })
                .collect()
        }))
        .throttle_time_ms(Some(0))
}

/// Starts an [`origin`] and a [`Proxy`] in front of it, with `options`, and returns the
/// proxy's address and the requests that reach the origin.
pub(crate) async fn proxy_with_origin(
    join: &mut JoinSet<Result<(), BoxError>>,
    options: ProxyOptions,
) -> Result<(SocketAddr, Received), BoxError> {
    let received = Received::default();

    let origin_listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin_url = Url::parse(&format!("tcp://{}", origin_listener.local_addr()?))?;
    _ = join.spawn(origin(
        origin_listener,
        received.clone(),
        options.cancellation.clone(),
    ));

    let proxy_listener = TcpListener::bind("127.0.0.1:0").await?;
    let proxy_addr = proxy_listener.local_addr()?;
    let proxy_url = Url::parse(&format!("tcp://{proxy_addr}"))?;

    let proxy = Proxy::new(proxy_url.clone(), proxy_url, origin_url)
        .record(options.record)
        .cancellation(options.cancellation);
    _ = join.spawn(async move { proxy.serve(proxy_listener).await.map_err(Into::into) });

    Ok((proxy_addr, received))
}

/// Returns the encoded frame of a request.
pub(crate) fn request_frame(
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    body: Body,
) -> Result<bytes::Bytes, BoxError> {
    Frame::request(
        Header::Request {
            api_key,
            api_version,
            correlation_id,
            client_id: Some(env!("CARGO_PKG_NAME").into()),
        },
        body,
    )
    .map_err(Into::into)
}

/// Sends one request to the proxy on a new connection, and returns the response.
pub(crate) async fn send(
    proxy_addr: SocketAddr,
    api_key: i16,
    api_version: i16,
    body: Body,
) -> Result<Frame, BoxError> {
    let stream = TcpStream::from_tokio_tcp_stream(
        TokioTcpStream::connect(proxy_addr).await?,
        Extensions::default(),
    );

    FrameBytesLayer
        .into_layer(BytesTcpService::new(stream))
        .serve(FrameInput {
            frame: Frame {
                size: 0,
                header: Header::Request {
                    api_key,
                    api_version,
                    correlation_id: 12321,
                    client_id: Some(env!("CARGO_PKG_NAME").into()),
                },
                body,
            },
            extensions: Extensions::default(),
        })
        .await
        .map_err(Into::into)
}

/// Returns a listener that never accepts a connection, and its URL. A client that connects
/// to it waits for each response until the listener is dropped.
pub(crate) async fn stalled_origin() -> Result<(TcpListener, Url), BoxError> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = Url::parse(&format!("tcp://{}", listener.local_addr()?))?;
    Ok((listener, url))
}
