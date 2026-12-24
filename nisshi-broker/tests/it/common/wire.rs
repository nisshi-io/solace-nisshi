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

//! A memory-backed broker on a real TCP port, and a minimal Kafka client to
//! exchange frames with it, for tests that need the transport (TLS, or a
//! connection surviving a bad request).

use std::{net::SocketAddr, time::Duration};

use anyhow::{Result, anyhow};
use bytes::Bytes;
use nisshi_broker::broker;
use nisshi_sans_io::{
    ApiKey as _, ApiVersionsRequest, ApiVersionsResponse, Body, CreateTopicsRequest,
    CreateTopicsResponse, ErrorCode, FetchRequest, FetchResponse, Frame, Header, MetadataRequest,
    MetadataResponse, NULL_TOPIC_ID, ProduceRequest,
    create_topics_request::CreatableTopic,
    fetch_request::{FetchPartition, FetchTopic},
    metadata_request::MetadataRequestTopic,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use nisshi_schema::Registry;
use rustls::ServerConfig;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
    time::{Instant, sleep},
};
use tracing::debug;
use url::Url;

use super::{lite_url, test_broker};

/// Largest response the test client will read; anything bigger is not a
/// Kafka frame (a TLS alert read as a length prefix decodes to ~350 MiB).
const MAXIMUM_RESPONSE: usize = 16 * 1024 * 1024;

pub(crate) async fn free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    drop(listener);
    Ok(port)
}

pub(crate) struct RunningBroker {
    handle: JoinHandle<()>,
    pub(crate) addr: SocketAddr,
}

impl Drop for RunningBroker {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

pub(crate) async fn spawn_broker(tls: Option<ServerConfig>) -> Result<RunningBroker> {
    spawn_broker_with_authentication(tls, false).await
}

/// Like [`spawn_broker`], with `--authentication` on or off. With it on, the
/// broker has no credentials, so no client can log in.
///
/// With authentication on, the broker runs on a SQLite database of the test's
/// own, because the in-memory engine can't store the SCRAM users that
/// authentication needs and the broker refuses to start on it.
pub(crate) async fn spawn_broker_with_authentication(
    tls: Option<ServerConfig>,
    authentication: bool,
) -> Result<RunningBroker> {
    let storage = if authentication {
        lite_url().await?
    } else {
        Url::parse("memory://")?
    };

    spawn(tls, authentication, storage, None).await
}

/// Like [`spawn_broker`], with `schemas` as the registry that the broker validates produced
/// records against.
pub(crate) async fn spawn_broker_with_schemas(schemas: Option<Registry>) -> Result<RunningBroker> {
    spawn(None, false, Url::parse("memory://")?, schemas).await
}

/// Like [`spawn_broker_with_authentication`], on the storage at `storage`.
pub(crate) async fn spawn_broker_on(
    tls: Option<ServerConfig>,
    authentication: bool,
    storage: Url,
) -> Result<RunningBroker> {
    spawn(tls, authentication, storage, None).await
}

async fn spawn(
    tls: Option<ServerConfig>,
    authentication: bool,
    storage: Url,
    schemas: Option<Registry>,
) -> Result<RunningBroker> {
    let (builder, addr) =
        test_broker::builder(broker::builtin_storage_factories(), storage.as_str()).await?;
    let broker = builder
        .tls_server_config(tls)
        .authentication(authentication)
        .schema_registry(schemas)
        .build()
        .await?;

    let handle = tokio::spawn(async move {
        if let Err(err) = broker.run(Instant::now()).await {
            debug!(?err);
        }
    });

    wait_until_listening(addr).await?;

    Ok(RunningBroker { handle, addr })
}

/// Waits until a listener accepts connections on `addr`. Fails with the last connect error if
/// no attempt succeeds before 10 seconds have passed.
pub(crate) async fn wait_until_listening(addr: SocketAddr) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);

    loop {
        match TcpStream::connect(addr).await {
            Ok(_) => return Ok(()),
            Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(50)).await,
            Err(err) => return Err(anyhow!("broker did not start listening on {addr}: {err}")),
        }
    }
}

/// Sends a Metadata request for `topic` at v12 that does not let the broker create the topic, and
/// returns the response.
pub(crate) async fn request_metadata<S>(stream: &mut S, topic: &str) -> Result<MetadataResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    send_metadata_request(stream, topic, false).await
}

/// Sends a Metadata request for `topic` at v12 that lets the broker create the topic, and returns
/// the response.
pub(crate) async fn request_metadata_creating_topic<S>(
    stream: &mut S,
    topic: &str,
) -> Result<MetadataResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    send_metadata_request(stream, topic, true).await
}

async fn send_metadata_request<S>(
    stream: &mut S,
    topic: &str,
    allow_auto_topic_creation: bool,
) -> Result<MetadataResponse>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame = round_trip(
        stream,
        MetadataRequest::KEY,
        12,
        1,
        MetadataRequest::default()
            .allow_auto_topic_creation(Some(allow_auto_topic_creation))
            .include_topic_authorized_operations(Some(false))
            .topics(Some(vec![
                MetadataRequestTopic::default()
                    .name(Some(topic.into()))
                    .topic_id(Some(NULL_TOPIC_ID)),
            ]))
            .into(),
    )
    .await?;

    Ok(MetadataResponse::try_from(frame.body)?)
}

/// Creates the topic `name` with one partition, and fails unless the broker creates it.
pub(crate) async fn create_topic<S>(stream: &mut S, name: &str) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let frame = round_trip(
        stream,
        CreateTopicsRequest::KEY,
        7,
        1,
        CreateTopicsRequest::default()
            .topics(Some(
                [CreatableTopic::default()
                    .name(name.into())
                    .num_partitions(1)
                    .replication_factor(1)
                    .assignments(Some([].into()))
                    .configs(Some([].into()))]
                .into(),
            ))
            .timeout_ms(5_000)
            .validate_only(Some(false))
            .into(),
    )
    .await?;

    let response = CreateTopicsResponse::try_from(frame.body)?;
    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(topics[0].error_code)?);

    Ok(())
}

/// Opens a connection that holds a request in progress: the client sends the first byte of a
/// size prefix and nothing more, so the broker waits for the rest until its I/O idle timeout.
pub(crate) async fn stuck_connection(addr: SocketAddr) -> Result<TcpStream> {
    let mut client = TcpStream::connect(addr).await?;
    client.write_all(&[0]).await?;

    // Gives the broker time to read the byte, so that the connection most likely holds a request
    // in progress when this function returns.
    sleep(Duration::from_millis(100)).await;

    Ok(client)
}

/// Returns a Produce request body with one record of `value` for `partition` of `topic`.
pub(crate) fn produce_body(
    topic: &str,
    partition: i32,
    value: &'static [u8],
    acks: i16,
) -> Result<Body> {
    let batch = inflated::Batch::builder()
        .record(Record::builder().value(Some(Bytes::from_static(value))))
        .build()
        .and_then(deflated::Batch::try_from)?;

    Ok(ProduceRequest::default()
        .acks(acks)
        .timeout_ms(5_000)
        .topic_data(Some(
            [TopicProduceData::default()
                .name(topic.into())
                .partition_data(Some(
                    [PartitionProduceData::default()
                        .index(partition)
                        .records(Some(deflated::Frame {
                            batches: vec![batch],
                        }))]
                    .into(),
                ))]
            .into(),
        ))
        .into())
}

/// Fetches partition 0 of `topic` from `fetch_offset`, asking the broker to wait up to
/// `max_wait_ms` for at least one byte of records.
pub(crate) async fn fetch(
    stream: &mut TcpStream,
    correlation_id: i32,
    topic: &str,
    fetch_offset: i64,
    max_wait_ms: i32,
) -> Result<FetchResponse> {
    let frame = round_trip(
        stream,
        FetchRequest::KEY,
        12,
        correlation_id,
        FetchRequest::default()
            .replica_id(Some(-1))
            .max_wait_ms(max_wait_ms)
            .min_bytes(1)
            .max_bytes(Some(50 * 1024))
            .isolation_level(Some(0))
            .session_id(Some(0))
            .session_epoch(Some(-1))
            .topics(Some(
                [FetchTopic::default()
                    .topic(Some(topic.into()))
                    .partitions(Some(
                        [FetchPartition::default()
                            .partition(0)
                            .current_leader_epoch(Some(-1))
                            .fetch_offset(fetch_offset)
                            .last_fetched_epoch(Some(-1))
                            .log_start_offset(Some(-1))
                            .partition_max_bytes(50 * 1024)]
                        .into(),
                    ))]
                .into(),
            ))
            .forgotten_topics_data(Some([].into()))
            .rack_id(Some("".into()))
            .into(),
    )
    .await?;

    FetchResponse::try_from(frame.body).map_err(Into::into)
}

/// Send one Kafka request frame and read back the response frame, over any byte stream.
pub(crate) async fn round_trip<S>(
    stream: &mut S,
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    body: Body,
) -> Result<Frame>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    write_request(stream, api_key, api_version, correlation_id, body).await?;
    read_response(stream, api_key, api_version).await
}

/// Writes one Kafka request frame to `stream`.
pub(crate) async fn write_request<S>(
    stream: &mut S,
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    body: Body,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let request = Frame::request(
        Header::Request {
            api_key,
            api_version,
            correlation_id,
            client_id: Some(env!("CARGO_PKG_NAME").into()),
        },
        body,
    )?;

    stream.write_all(&request).await?;
    stream.flush().await?;

    Ok(())
}

/// Reads one response frame from `stream` and decodes it as a response to `api_key` at
/// `api_version`.
pub(crate) async fn read_response<S>(
    stream: &mut S,
    api_key: i16,
    api_version: i16,
) -> Result<Frame>
where
    S: AsyncRead + Unpin,
{
    let mut size = [0u8; 4];
    _ = stream.read_exact(&mut size).await?;

    let length = usize::try_from(i32::from_be_bytes(size))
        .ok()
        .filter(|length| *length <= MAXIMUM_RESPONSE)
        .ok_or_else(|| anyhow!("not a kafka frame length prefix: {size:02x?}"))?;

    let mut buffer = vec![0u8; length + size.len()];
    buffer[..size.len()].copy_from_slice(&size);
    _ = stream.read_exact(&mut buffer[size.len()..]).await?;

    Frame::response_from_bytes(Bytes::from(buffer), api_key, api_version).map_err(Into::into)
}

/// Returns the API key, minimum version and maximum version that the broker at `addr` advertises
/// for each API.
pub(crate) async fn advertised_versions(
    addr: SocketAddr,
) -> Result<std::collections::BTreeMap<i16, (i16, i16)>> {
    let mut stream = TcpStream::connect(addr).await?;

    let frame = round_trip(
        &mut stream,
        ApiVersionsRequest::KEY,
        0,
        1,
        ApiVersionsRequest::default().into(),
    )
    .await?;

    Ok(ApiVersionsResponse::try_from(frame.body)?
        .api_keys
        .unwrap_or_default()
        .iter()
        .map(|api_version| {
            (
                api_version.api_key,
                (api_version.min_version, api_version.max_version),
            )
        })
        .collect())
}
