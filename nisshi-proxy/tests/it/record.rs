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

//! The recording that a proxy writes with `--record`.

use std::{assert_matches, path::Path, time::Duration};

use bytes::Bytes;
use nisshi_proxy::Proxy;
use nisshi_sans_io::{
    ApiKey as _, MetadataRequest, ProduceRequest, SaslHandshakeRequest,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use rama::error::BoxError;
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, TcpStream},
    task::JoinSet,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::common::{
    METADATA_VERSION, PRODUCE_VERSION, ProxyOptions, REJECTED_TOPIC, proxy_with_origin,
    request_frame, send, stalled_origin, temporary_recording_path,
};

/// The longest that a test waits for the proxy. A test that hits this limit has found a
/// stalled proxy.
const PROXY_TIMEOUT: Duration = Duration::from_secs(5);

/// How long a test waits to show that the proxy is still connecting to its origin.
const STARTUP_WAIT: Duration = Duration::from_millis(500);

/// Waits for every task of `join` to end, and fails on the first that fails.
async fn joined(join: &mut JoinSet<Result<(), BoxError>>) -> Result<(), BoxError> {
    while let Some(task) = timeout(PROXY_TIMEOUT, join.join_next()).await? {
        task??;
    }
    Ok(())
}

/// Returns the direction and correlation id of each line of the recording at `path` after
/// its header, and removes the file.
async fn recorded(path: &Path) -> Result<Vec<(String, i64)>, BoxError> {
    let recording = tokio::fs::read_to_string(path).await?;
    tokio::fs::remove_file(path).await?;

    let mut lines = recording.lines().map(serde_json::from_str::<Value>);
    let header = lines.next().ok_or("no header line")??;
    assert_eq!(1, header["format"]);

    lines
        .map(|line| {
            let line = line?;
            Ok((
                line["direction"].as_str().unwrap_or_default().to_owned(),
                line["correlation_id"].as_i64().unwrap_or_default(),
            ))
        })
        .collect()
}

fn produce_frame(correlation_id: i32, topic: &str, acks: i16) -> Result<Bytes, BoxError> {
    let batch = inflated::Batch::builder()
        .record(Record::builder().value(Bytes::from_static(b"value").into()))
        .build()
        .and_then(deflated::Batch::try_from)?;

    request_frame(
        ProduceRequest::KEY,
        PRODUCE_VERSION,
        correlation_id,
        ProduceRequest::default()
            .acks(acks)
            .timeout_ms(30_000)
            .topic_data(Some(
                [TopicProduceData::default()
                    .name(topic.into())
                    .partition_data(Some(
                        [PartitionProduceData::default()
                            .index(0)
                            .records(Some(deflated::Frame {
                                batches: vec![batch],
                            }))]
                        .into(),
                    ))]
                .into(),
            ))
            .into(),
    )
}

fn metadata_frame(correlation_id: i32) -> Result<Bytes, BoxError> {
    request_frame(
        MetadataRequest::KEY,
        METADATA_VERSION,
        correlation_id,
        MetadataRequest::default()
            .topics(Some([].into()))
            .allow_auto_topic_creation(Some(false))
            .include_cluster_authorized_operations(Some(false))
            .include_topic_authorized_operations(Some(false))
            .into(),
    )
}

/// Reads one response frame within [`PROXY_TIMEOUT`], and returns its correlation id.
async fn next_correlation_id(stream: &mut TcpStream) -> Result<i32, BoxError> {
    let size = timeout(PROXY_TIMEOUT, stream.read_u32()).await??;
    let mut frame = vec![0u8; usize::try_from(size)?];
    _ = timeout(PROXY_TIMEOUT, stream.read_exact(&mut frame)).await??;
    Ok(i32::from_be_bytes(
        frame.get(..4).ok_or("short frame")?.try_into()?,
    ))
}

/// A recording proxy that is cancelled writes the lines of the requests that it answered
/// before its `serve` returns, so a proxy stopped by a signal keeps its last lines.
#[tokio::test]
async fn cancelled_proxy_writes_every_line_before_it_returns() -> Result<(), BoxError> {
    let path = temporary_recording_path();
    let cancellation = CancellationToken::new();
    let mut join = JoinSet::new();
    let (proxy_addr, _) = proxy_with_origin(
        &mut join,
        ProxyOptions {
            record: Some(path.clone()),
            cancellation: cancellation.clone(),
        },
    )
    .await?;

    _ = send(
        proxy_addr,
        SaslHandshakeRequest::KEY,
        1,
        SaslHandshakeRequest::default()
            .mechanism("PLAIN".into())
            .into(),
    )
    .await?;

    cancellation.cancel();
    joined(&mut join).await?;

    assert_eq!(
        vec![("request".into(), 12321), ("response".into(), 12321)],
        recorded(&path).await?
    );
    Ok(())
}

/// The client of an `acks=0` Produce receives no response, so the recording has none. A
/// failed `acks=0` Produce, which closes the client's connection, is recorded as an error.
#[tokio::test]
async fn acks_zero_produce_response_is_left_out_and_its_failure_is_recorded() -> Result<(), BoxError>
{
    let path = temporary_recording_path();
    let cancellation = CancellationToken::new();
    let mut join = JoinSet::new();
    let (proxy_addr, _) = proxy_with_origin(
        &mut join,
        ProxyOptions {
            record: Some(path.clone()),
            cancellation: cancellation.clone(),
        },
    )
    .await?;

    let mut accepted = TcpStream::connect(proxy_addr).await?;
    let mut pipeline = produce_frame(1, "accepted", 0)?.to_vec();
    pipeline.extend_from_slice(&metadata_frame(2)?);
    accepted.write_all(&pipeline).await?;
    assert_eq!(2, next_correlation_id(&mut accepted).await?);

    let mut rejected = TcpStream::connect(proxy_addr).await?;
    rejected
        .write_all(&produce_frame(3, REJECTED_TOPIC, 0)?)
        .await?;
    let read = timeout(PROXY_TIMEOUT, rejected.read_u8()).await?;
    assert_matches!(read, Err(_), "the proxy must close the connection");

    cancellation.cancel();
    joined(&mut join).await?;

    assert_eq!(
        vec![
            ("request".into(), 1),
            ("request".into(), 2),
            ("response".into(), 2),
            ("request".into(), 3),
            ("error".into(), 3),
        ],
        recorded(&path).await?
    );
    Ok(())
}

/// A proxy creates its recording only once its origin answers, so a proxy that is cancelled
/// while its origin never answers leaves no file.
#[tokio::test]
async fn recording_starts_once_the_origin_answers() -> Result<(), BoxError> {
    let path = temporary_recording_path();
    let cancellation = CancellationToken::new();
    let (_origin, origin_url) = stalled_origin().await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let proxy_url = Url::parse(&format!("tcp://{}", listener.local_addr()?))?;
    let proxy = Proxy::new(proxy_url.clone(), proxy_url, origin_url)
        .record(Some(path.clone()))
        .cancellation(cancellation.clone());
    let serving = tokio::spawn(async move { proxy.serve(listener).await });

    sleep(STARTUP_WAIT).await;
    // The proxy is still waiting for the origin's ApiVersions response.
    assert!(!serving.is_finished());
    assert!(!tokio::fs::try_exists(&path).await?);

    cancellation.cancel();
    timeout(PROXY_TIMEOUT, serving).await???;
    assert!(!tokio::fs::try_exists(&path).await?);
    Ok(())
}
