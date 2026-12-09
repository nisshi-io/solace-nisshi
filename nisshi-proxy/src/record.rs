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

//! Records each request that a client sends to the proxy, and the response that the client
//! receives, as one JSON line each, for a test that compares what two clients send.
//!
//! The file starts with a header line, `{"format":1,"recording":ID,...}`. Each byte field of a
//! message body is written as `{"len":N,"sha256":HEX}`, except in the consumer protocol's
//! JoinGroup and SyncGroup bodies, where it is written as `{"len":N,"hex":HEX}`, and in the
//! bodies of the APIs that carry secrets, where it is written as `{"len":N}`.

use std::{
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use nisshi_sans_io::{
    AlterUserScramCredentialsRequest, ApiKey as _, Body, CreateDelegationTokenRequest,
    DescribeDelegationTokenRequest, DescribeUserScramCredentialsRequest,
    ExpireDelegationTokenRequest, Frame, FrameInput, Header, JoinGroupRequest,
    RenewDelegationTokenRequest, SaslAuthenticateRequest, SyncGroupRequest,
};
use rama::{
    Layer, Service,
    extensions::{Extension, ExtensionsRef},
};
use serde::Serialize;
use serde_json::{Serializer, ser::Formatter};
use sha2::{Digest as _, Sha256};
use tokio::{
    fs::File,
    io::{AsyncWriteExt as _, BufWriter},
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    task::JoinHandle,
    time::Instant,
};
use tracing::warn;

use crate::Error;

/// The version of the recording's line format, which the header line names.
const FORMAT: u32 = 1;

/// The most bytes of lines that wait for the writer. A client request waits while they fill
/// the budget, so a slow disk slows the proxy down, and the recording keeps every line.
const QUEUED_BYTES: u32 = 64 * 1024 * 1024;

/// The most lines that wait for the writer, whatever their size.
const QUEUED_LINES: usize = 65_536;

/// The most queued lines that the writer takes at once, before it flushes the file.
const LINES_PER_WRITE: usize = 256;

/// The APIs whose byte fields hold a password, a SCRAM credential or a token HMAC.
const SECRET_APIS: [i16; 7] = [
    SaslAuthenticateRequest::KEY,
    AlterUserScramCredentialsRequest::KEY,
    DescribeUserScramCredentialsRequest::KEY,
    CreateDelegationTokenRequest::KEY,
    RenewDelegationTokenRequest::KEY,
    ExpireDelegationTokenRequest::KEY,
    DescribeDelegationTokenRequest::KEY,
];

/// The APIs whose byte fields the recording keeps whole: the consumer protocol's subscriptions
/// and assignments, which are small.
const WHOLE_BYTES_APIS: [i16; 2] = [JoinGroupRequest::KEY, SyncGroupRequest::KEY];

/// A line of the recording and the share of the byte budget that it holds until it is written.
type QueuedLine = (Vec<u8>, OwnedSemaphorePermit);

/// Writes the lines of a recording to its file, from every connection of the proxy.
#[derive(Clone, Debug)]
pub(crate) struct Recorder {
    lines: mpsc::Sender<QueuedLine>,
    budget: Arc<Semaphore>,
    started: Instant,
    connections: Arc<AtomicU64>,
}

impl Recorder {
    /// Creates the recording file at `path`, readable only by its owner, and returns the
    /// recorder and the task that writes the file. Fails when the file exists. The task ends
    /// with an error when a write fails, and with `Ok` after every recorder is dropped.
    pub(crate) async fn create(
        path: &Path,
    ) -> Result<(Self, JoinHandle<Result<(), Error>>), Error> {
        let mut options = std::fs::OpenOptions::new();
        _ = options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            _ = options.mode(0o600);
        }
        let mut file = BufWriter::new(File::from_std(options.open(path)?));

        let mut header = serde_json::to_vec(&RecordingHeader {
            format: FORMAT,
            recording: uuid::Uuid::new_v4().to_string(),
            proxy_version: env!("CARGO_PKG_VERSION"),
        })
        .map_err(json_error)?;
        header.push(b'\n');
        file.write_all(&header).await?;
        file.flush().await?;

        let (lines, receiver) = mpsc::channel(QUEUED_LINES);
        let writer = tokio::spawn(write_lines(receiver, file));

        Ok((
            Self {
                lines,
                budget: Arc::new(Semaphore::new(QUEUED_BYTES as usize)),
                started: Instant::now(),
                connections: Arc::new(AtomicU64::new(0)),
            },
            writer,
        ))
    }

    /// Queues one line of the recording, and waits while the queue is full.
    async fn write(&self, line: &Line<'_>) -> Result<(), Error> {
        let mut encoded = Vec::new();
        line.serialize(&mut Serializer::with_formatter(
            &mut encoded,
            BytesFormatter::for_api(line.api_key),
        ))
        .map_err(json_error)?;
        encoded.push(b'\n');

        // A line larger than the whole budget takes all of it, and waits until the queue is
        // empty.
        let share = u32::try_from(encoded.len())
            .unwrap_or(QUEUED_BYTES)
            .min(QUEUED_BYTES);
        let permit = Arc::clone(&self.budget)
            .acquire_many_owned(share)
            .await
            .map_err(|_closed| Error::Message("recording: the budget closed".into()))?;

        self.lines
            .send((encoded, permit))
            .await
            .map_err(|_closed| Error::Message("recording: the writer stopped".into()))
    }

    /// Returns the microseconds since the recorder started, on the monotonic clock.
    fn elapsed_micros(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_micros()).unwrap_or(u64::MAX)
    }
}

fn json_error(error: serde_json::Error) -> Error {
    Error::Message(format!("recording: {error}"))
}

/// The first line of a recording.
#[derive(Serialize)]
struct RecordingHeader {
    format: u32,
    recording: String,
    proxy_version: &'static str,
}

/// A line of the recording for one request or response.
#[derive(Serialize)]
struct Line<'a> {
    connection: Option<u64>,
    direction: &'static str,
    time_us: u64,
    api_key: i16,
    api_version: i16,
    correlation_id: i32,
    client_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    body: Option<&'a Body>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

/// How a [`BytesFormatter`] writes a byte field.
#[derive(Clone, Copy, Debug)]
enum BytesForm {
    Whole,
    Hashed,
    Redacted,
}

/// A JSON formatter that writes each byte field as an object of its length and, by the form of
/// its API, its bytes, their SHA-256 or nothing, instead of serde_json's array of numbers.
#[derive(Clone, Copy, Debug)]
struct BytesFormatter(BytesForm);

impl BytesFormatter {
    fn for_api(api_key: i16) -> Self {
        Self(if SECRET_APIS.contains(&api_key) {
            BytesForm::Redacted
        } else if WHOLE_BYTES_APIS.contains(&api_key) {
            BytesForm::Whole
        } else {
            BytesForm::Hashed
        })
    }
}

impl Formatter for BytesFormatter {
    fn write_byte_array<W>(&mut self, writer: &mut W, value: &[u8]) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        write!(writer, "{{\"len\":{}", value.len())?;
        match self.0 {
            BytesForm::Whole => {
                writer.write_all(b",\"hex\":\"")?;
                for byte in value {
                    write!(writer, "{byte:02x}")?;
                }
                writer.write_all(b"\"")?;
            }
            BytesForm::Hashed => write!(writer, ",\"sha256\":\"{:x}\"", Sha256::digest(value))?,
            BytesForm::Redacted => {}
        }
        writer.write_all(b"}")
    }
}

/// Writes each line of `lines` to `file`, and flushes the file after each batch of lines that it
/// takes from the queue, so that the file holds every written line also when the proxy is killed.
async fn write_lines(
    mut lines: mpsc::Receiver<QueuedLine>,
    mut file: BufWriter<File>,
) -> Result<(), Error> {
    let mut batch = Vec::with_capacity(LINES_PER_WRITE);

    while lines.recv_many(&mut batch, LINES_PER_WRITE).await > 0 {
        for (line, _share) in batch.drain(..) {
            file.write_all(&line).await?;
        }
        file.flush().await?;
    }

    file.flush().await?;
    Ok(())
}

/// The number of a client connection in a recording, in the order in which the proxy accepted
/// the connections.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Extension)]
struct ConnectionNumber(u64);

/// A [`Layer`] that numbers each client connection, for [`RecordLayer`].
#[derive(Clone, Debug)]
pub(crate) struct ConnectionLayer {
    recorder: Recorder,
}

impl ConnectionLayer {
    pub(crate) fn new(recorder: Recorder) -> Self {
        Self { recorder }
    }
}

impl<S> Layer<S> for ConnectionLayer {
    type Service = ConnectionService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ConnectionService {
            inner,
            connections: Arc::clone(&self.recorder.connections),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ConnectionService<S> {
    inner: S,
    connections: Arc<AtomicU64>,
}

impl<S, Stream> Service<Stream> for ConnectionService<S>
where
    S: Service<Stream>,
    Stream: ExtensionsRef + Send + 'static,
{
    type Output = S::Output;
    type Error = S::Error;

    async fn serve(&self, stream: Stream) -> Result<Self::Output, Self::Error> {
        let number = self.connections.fetch_add(1, Ordering::Relaxed);
        _ = stream.extensions().insert(ConnectionNumber(number));
        self.inner.serve(stream).await
    }
}

/// A [`Layer`] that records each request frame and the response frame that the inner service
/// returns for it.
#[derive(Clone, Debug)]
pub(crate) struct RecordLayer {
    recorder: Recorder,
}

impl RecordLayer {
    pub(crate) fn new(recorder: Recorder) -> Self {
        Self { recorder }
    }
}

impl<S> Layer<S> for RecordLayer {
    type Service = RecordService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        RecordService {
            inner,
            recorder: self.recorder.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RecordService<S> {
    inner: S,
    recorder: Recorder,
}

impl<S> RecordService<S> {
    /// Writes `line`, and logs a failure instead of returning it: the origin may already have
    /// applied the request, so the client gets its response, and the failure of the writer task
    /// stops the proxy.
    async fn record(&self, line: &Line<'_>) {
        if let Err(error) = self.recorder.write(line).await {
            warn!(%error, direction = line.direction, "the proxy did not record a line");
        }
    }
}

impl<S> Service<FrameInput> for RecordService<S>
where
    S: Service<FrameInput, Output = Frame, Error = Error>,
{
    type Output = Frame;
    type Error = Error;

    async fn serve(&self, input: FrameInput) -> Result<Self::Output, Self::Error> {
        let Header::Request {
            api_key,
            api_version,
            correlation_id,
            ref client_id,
        } = input.frame.header
        else {
            return self.inner.serve(input).await;
        };
        let client_id = client_id.clone();

        let request = Line {
            connection: input
                .extensions
                .get_ref::<ConnectionNumber>()
                .map(|number| number.0),
            direction: "request",
            time_us: self.recorder.elapsed_micros(),
            api_key,
            api_version,
            correlation_id,
            client_id: client_id.as_deref(),
            body: Some(&input.frame.body),
            error: None,
        };
        self.record(&request).await;
        let connection = request.connection;

        let response = self.inner.serve(input).await;

        let (direction, body, error) = match &response {
            Ok(frame) => ("response", Some(&frame.body), None),
            Err(error) => ("error", None, Some(error.to_string())),
        };
        self.record(&Line {
            connection,
            direction,
            time_us: self.recorder.elapsed_micros(),
            api_key,
            api_version,
            correlation_id,
            client_id: client_id.as_deref(),
            body,
            error,
        })
        .await;

        response
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use nisshi_sans_io::{
        MetadataRequest, MetadataResponse, ProduceRequest,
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
    async fn recorded(
        path: &Path,
        writer: JoinHandle<Result<(), Error>>,
    ) -> Result<Vec<Value>, Error> {
        writer.await??;
        let recording = tokio::fs::read_to_string(path).await?;
        tokio::fs::remove_file(path).await?;
        recording
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()
            .map_err(json_error)
    }

    /// Returns the request line of a recording of `body`, sent as a request of `api_key`.
    async fn recorded_request(api_key: i16, body: Body) -> Result<Value, Error> {
        let path = temporary_path();
        let (recorder, writer) = Recorder::create(&path).await?;
        let service =
            RecordLayer::new(recorder).into_layer(FrameService::new(|input: FrameInput| {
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

        recorded(&path, writer)
            .await?
            .into_iter()
            .find(|line| line["direction"] == "request")
            .ok_or_else(|| Error::Message("no request line".into()))
    }

    #[tokio::test]
    async fn each_request_and_its_response_are_one_line_each() -> Result<(), Error> {
        let path = temporary_path();
        let (recorder, writer) = Recorder::create(&path).await?;

        let service =
            RecordLayer::new(recorder).into_layer(FrameService::new(|input: FrameInput| {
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
        let path = temporary_path();
        let (recorder, writer) = Recorder::create(&path).await?;
        let body = Body::from(MetadataRequest::default());

        // More lines than the queue holds, so that some writes wait for the writer.
        let written = QUEUED_LINES + 1_000;
        for correlation_id in 0..written {
            recorder
                .write(&Line {
                    connection: None,
                    direction: "request",
                    time_us: 0,
                    api_key: MetadataRequest::KEY,
                    api_version: 12,
                    correlation_id: i32::try_from(correlation_id)
                        .map_err(|error| Error::Message(error.to_string()))?,
                    client_id: None,
                    body: Some(&body),
                    error: None,
                })
                .await?;
        }

        drop(recorder);
        assert_eq!(written + 1, recorded(&path, writer).await?.len());
        Ok(())
    }
}
