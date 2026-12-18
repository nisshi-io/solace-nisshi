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

use std::{pin::Pin, task::Poll};

use bytes::Bytes;
use nisshi_sans_io::{
    AlterConfigsRequest, IncrementalAlterConfigsRequest, MetadataRequest, MetadataResponse,
    ProduceRequest, alter_configs_request, incremental_alter_configs_request,
    join_group_request::JoinGroupRequestProtocol,
};
use nisshi_service::FrameService;
use rama::extensions::Extensions;
use serde_json::Value;

use super::*;

fn request(api_key: i16, api_version: i16, correlation_id: i32, body: Body) -> Frame {
    Frame {
        size: 0,
        header: Header::Request {
            api_key,
            api_version,
            correlation_id,
            client_id: Some("member-1".into()),
        },
        body,
    }
}

fn temporary_path() -> std::path::PathBuf {
    std::env::temp_dir().join(format!("record-{}.jsonl", uuid::Uuid::new_v4()))
}

/// Returns the lines of the recording at `path` after its writer ended, and removes it.
async fn recorded(path: &Path, writer: JoinHandle<Result<(), Error>>) -> Result<Vec<Value>, Error> {
    writer.await??;
    let recording = tokio::fs::read_to_string(path).await?;
    tokio::fs::remove_file(path).await?;
    recording
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()
        .map_err(json_error)
}

/// Returns the lines of a recording of one request of `api_key` with `body`, and its response.
async fn recording_of(api_key: i16, body: Body) -> Result<Vec<Value>, Error> {
    let path = temporary_path();
    let (recorder, writer) = Recorder::create(&path).await?;
    let service = RecordLayer::new(recorder).into_layer(FrameService::new(|input: FrameInput| {
        Ok::<_, Error>(Frame {
            size: 0,
            header: Header::Response {
                correlation_id: input.frame.correlation_id()?,
            },
            body: MetadataResponse::default().into(),
        })
    }));
    _ = service
        .serve(FrameInput {
            frame: request(api_key, 0, 1, body),
            extensions: Extensions::default(),
        })
        .await?;
    drop(service);

    recorded(&path, writer).await
}

/// Returns the request line of a recording of `body`, sent as a request of `api_key`.
async fn recorded_request(api_key: i16, body: Body) -> Result<Value, Error> {
    recording_of(api_key, body)
        .await?
        .into_iter()
        .find(|line| line["direction"] == "request")
        .ok_or_else(|| Error::Message("no request line".into()))
}

/// Returns a line of a Metadata request with `correlation_id`.
fn metadata_line(body: &Body, correlation_id: usize) -> Result<Line<'_>, Error> {
    Ok(Line {
        connection: None,
        direction: "request",
        time_us: 0,
        api_key: MetadataRequest::KEY,
        api_version: 12,
        correlation_id: i32::try_from(correlation_id)
            .map_err(|error| Error::Message(error.to_string()))?,
        client_id: None,
        body: Some(body),
        error: None,
    })
}

/// Polls `future` once, and reports whether it is still pending.
async fn is_pending<F: Future + Unpin>(future: &mut F) -> bool {
    std::future::poll_fn(|context| Poll::Ready(Pin::new(&mut *future).poll(context).is_pending()))
        .await
}

/// Writes every line of `queue` to a new file, and returns the correlation id of each line, in
/// file order, after the last recorder of the queue is dropped.
async fn drained(queue: mpsc::Receiver<QueuedLine>) -> Result<Vec<i64>, Error> {
    let path = temporary_path();
    let file = BufWriter::new(File::create(&path).await?);
    let writer = tokio::spawn(write_lines(queue, file));
    Ok(recorded(&path, writer)
        .await?
        .iter()
        .filter_map(|line| line["correlation_id"].as_i64())
        .collect())
}

#[tokio::test]
async fn each_request_and_its_response_are_one_line_each() -> Result<(), Error> {
    let path = temporary_path();
    let (recorder, writer) = Recorder::create(&path).await?;

    let service = RecordLayer::new(recorder).into_layer(FrameService::new(|input: FrameInput| {
        Ok::<_, Error>(Frame {
            size: 0,
            header: Header::Response {
                correlation_id: input.frame.correlation_id()?,
            },
            body: MetadataResponse::default()
                .cluster_id(Some("origin".into()))
                .into(),
        })
    }));

    let extensions = Extensions::default();
    _ = extensions.insert(ConnectionNumber(7));
    _ = service
        .serve(FrameInput {
            frame: request(
                MetadataRequest::KEY,
                12,
                5,
                MetadataRequest::default().topics(Some([].into())).into(),
            ),
            extensions,
        })
        .await?;

    // The writer flushes and ends when the last recorder, inside the service, is dropped.
    drop(service);
    let lines = recorded(&path, writer).await?;

    assert_eq!(3, lines.len());
    assert_eq!(1, lines[0]["format"]);
    assert!(lines[0]["recording"].is_string());

    for (line, direction) in lines[1..].iter().zip(["request", "response"]) {
        assert_eq!(direction, line["direction"]);
        assert_eq!(7, line["connection"]);
        assert_eq!(i64::from(MetadataRequest::KEY), line["api_key"]);
        assert_eq!(12, line["api_version"]);
        assert_eq!(5, line["correlation_id"]);
        assert_eq!("member-1", line["client_id"]);
    }

    assert!(lines[1]["body"].to_string().contains("topics"));
    assert!(lines[2]["body"].to_string().contains("origin"));
    assert!(lines[1]["time_us"].as_u64() <= lines[2]["time_us"].as_u64());

    Ok(())
}

#[tokio::test]
async fn an_existing_file_is_not_overwritten() -> Result<(), Error> {
    let path = temporary_path();
    tokio::fs::write(&path, b"kept").await?;

    assert!(Recorder::create(&path).await.is_err());
    assert_eq!("kept", tokio::fs::read_to_string(&path).await?);

    tokio::fs::remove_file(&path).await?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn only_the_owner_reads_the_file() -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt as _;

    let path = temporary_path();
    let (recorder, writer) = Recorder::create(&path).await?;
    let mode = tokio::fs::metadata(&path).await?.permissions().mode();
    drop(recorder);
    _ = recorded(&path, writer).await?;

    assert_eq!(0o600, mode & 0o777);
    Ok(())
}

#[test]
fn record_bytes_are_written_as_their_length_and_hash() -> Result<(), Error> {
    let mut formatted = Vec::new();
    Bytes::from_static(b"abc")
        .serialize(&mut Serializer::with_formatter(
            &mut formatted,
            BytesFormatter::for_api(ProduceRequest::KEY),
        ))
        .map_err(json_error)?;

    assert_eq!(
        r#"{"len":3,"sha256":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"}"#,
        String::from_utf8_lossy(&formatted)
    );
    Ok(())
}

#[tokio::test]
async fn sasl_authentication_bytes_are_redacted() -> Result<(), Error> {
    let line = recorded_request(
        SaslAuthenticateRequest::KEY,
        SaslAuthenticateRequest::default()
            .auth_bytes(Bytes::from_static(b"\0user\0password"))
            .into(),
    )
    .await?;

    assert_eq!(
        serde_json::json!({ "len": 14 }),
        line["body"]["SaslAuthenticateRequest"]["auth_bytes"]
    );
    Ok(())
}

#[tokio::test]
async fn consumer_protocol_bytes_are_kept_whole() -> Result<(), Error> {
    let line = recorded_request(
        JoinGroupRequest::KEY,
        JoinGroupRequest::default()
            .protocols(Some(vec![
                JoinGroupRequestProtocol::default()
                    .name("range".into())
                    .metadata(Bytes::from_static(&[0, 3, 255])),
            ]))
            .into(),
    )
    .await?;

    assert_eq!(
        serde_json::json!({ "len": 3, "hex": "0003ff" }),
        line["body"]["JoinGroupRequest"]["protocols"][0]["metadata"]
    );
    Ok(())
}

#[tokio::test]
async fn a_full_queue_waits_for_the_writer_instead_of_dropping_a_line() -> Result<(), Error> {
    // The test holds the receiving end of the queue, and starts no writer until the queue is
    // full.
    let (recorder, queue) = Recorder::new();
    let body = Body::from(MetadataRequest::default());

    for correlation_id in 0..QUEUED_LINES {
        recorder
            .write(&metadata_line(&body, correlation_id)?)
            .await?;
    }
    // The queue holds QUEUED_LINES lines, while they use a fraction of the byte budget.
    assert!(recorder.budget.available_permits() > QUEUED_BYTES as usize / 2);

    let next = metadata_line(&body, QUEUED_LINES)?;
    let mut waiting = Box::pin(recorder.write(&next));
    // Tokio's cooperative budget can make any poll pending, also with room in the queue, so
    // this poll runs without it.
    assert!(tokio::task::unconstrained(is_pending(&mut waiting)).await);

    let drained = tokio::spawn(drained(queue));
    waiting.await?;
    drop(recorder);

    assert_eq!(
        (0..=QUEUED_LINES)
            .map(|correlation_id| correlation_id as i64)
            .collect::<Vec<_>>(),
        drained.await??
    );
    Ok(())
}

#[tokio::test]
async fn a_line_longer_than_the_budget_waits_until_every_other_line_is_written() -> Result<(), Error>
{
    let (recorder, queue) = Recorder::new();
    let small = Body::from(MetadataRequest::default());
    recorder.write(&metadata_line(&small, 0)?).await?;

    // JoinGroup metadata is written as hexadecimal, two digits for each byte, so the line is
    // longer than the whole budget.
    let large = Body::from(JoinGroupRequest::default().protocols(Some(vec![
            JoinGroupRequestProtocol::default()
                .name("range".into())
                .metadata(Bytes::from(vec![0; QUEUED_BYTES as usize / 2 + 1])),
        ])));
    let oversized = Line {
        api_key: JoinGroupRequest::KEY,
        body: Some(&large),
        ..metadata_line(&small, 1)?
    };
    assert!(oversized.encoded_length()? > QUEUED_BYTES as usize);

    let mut waiting = Box::pin(recorder.write(&oversized));
    assert!(is_pending(&mut waiting).await);

    let drained = tokio::spawn(drained(queue));
    waiting.await?;
    drop(recorder);

    assert_eq!(vec![0, 1], drained.await??);
    Ok(())
}

#[test]
fn the_measured_length_of_a_line_is_its_encoded_length() -> Result<(), Error> {
    let bytes = Body::from(
        SaslAuthenticateRequest::default().auth_bytes(Bytes::from_static(b"\0user\0password")),
    );
    // A byte field of a Produce line is hashed, and of a SaslAuthenticate line is redacted.
    let bodies = [
        (ProduceRequest::KEY, bytes.clone(), None),
        (SaslAuthenticateRequest::KEY, bytes, None),
        (
            JoinGroupRequest::KEY,
            JoinGroupRequest::default()
                .protocols(Some(vec![
                    JoinGroupRequestProtocol::default()
                        .name("range".into())
                        .metadata(Bytes::from_static(&[0, 3, 255])),
                ]))
                .into(),
            None,
        ),
        (
            ProduceRequest::KEY,
            Body::from(MetadataRequest::default()),
            Some(String::from("the origin closed the connection")),
        ),
    ];

    for (api_key, body, error) in &bodies {
        let line = Line {
            api_key: *api_key,
            error: error.clone(),
            ..metadata_line(body, 1)?
        };
        let length = line.encoded_length()?;
        let encoded = line.encoded(length)?;
        assert_eq!(
            length,
            encoded.len(),
            "{}",
            String::from_utf8_lossy(&encoded)
        );
    }
    Ok(())
}

#[tokio::test]
async fn config_values_are_hidden() -> Result<(), Error> {
    const PASSWORD: &str = "hunter2-sample-password";

    let bodies: [(i16, Body); 2] = [
        (
            AlterConfigsRequest::KEY,
            AlterConfigsRequest::default()
                .resources(Some(vec![
                    alter_configs_request::AlterConfigsResource::default()
                        .resource_type(4)
                        .resource_name("111".into())
                        .configs(Some(vec![
                            alter_configs_request::AlterableConfig::default()
                                .name("ssl.keystore.password".into())
                                .value(Some(PASSWORD.into())),
                        ])),
                ]))
                .into(),
        ),
        (
            IncrementalAlterConfigsRequest::KEY,
            IncrementalAlterConfigsRequest::default()
                .resources(Some(vec![
                    incremental_alter_configs_request::AlterConfigsResource::default()
                        .resource_type(4)
                        .resource_name("111".into())
                        .configs(Some(vec![
                            incremental_alter_configs_request::AlterableConfig::default()
                                .name("ssl.keystore.password".into())
                                .config_operation(0)
                                .value(Some(PASSWORD.into())),
                        ])),
                ]))
                .into(),
        ),
    ];

    for (api_key, body) in bodies {
        let lines = recording_of(api_key, body).await?;
        let recording = lines.iter().map(Value::to_string).collect::<String>();

        assert!(!recording.contains(PASSWORD), "{recording}");
        assert!(recording.contains(r#""value":"[hidden]""#), "{recording}");
    }
    Ok(())
}
