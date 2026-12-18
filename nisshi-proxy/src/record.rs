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
//! JoinGroup and SyncGroup bodies, where it is written whole as `{"len":N,"hex":HEX}`, and in
//! the bodies of the APIs that carry secrets, where it is written as `{"len":N}`. Each
//! configuration value of an AlterConfigs or IncrementalAlterConfigs request is written as
//! `"[hidden]"`.

use std::{
    borrow::Cow,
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
    RenewDelegationTokenRequest, SaslAuthenticateRequest, SuppressResponseExtension,
    SyncGroupRequest,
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

/// The most bytes of encoded lines in memory, from the start of their encoding until the writer
/// writes them. A client request waits while they fill the budget, so a slow disk slows the
/// proxy down, and the recording keeps every line.
///
/// A line longer than the budget takes all of it. It waits until the writer has written every
/// other line, and it is then the only encoded line in memory.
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

/// The text that the recording writes in place of each configuration value of an AlterConfigs
/// or IncrementalAlterConfigs request, the text that Kafka's request log writes for a sensitive
/// value ([`Password.HIDDEN`]).
///
/// [`Password.HIDDEN`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/config/types/Password.java#L24
const HIDDEN_CONFIG_VALUE: &str = "[hidden]";

/// The number of hexadecimal digits of a SHA-256 hash.
const SHA256_HEX_DIGITS: usize = 64;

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

        let (recorder, queue) = Self::new();
        let writer = tokio::spawn(write_lines(queue, file));
        Ok((recorder, writer))
    }

    /// Returns a recorder and the receiving end of its queue of lines.
    fn new() -> (Self, mpsc::Receiver<QueuedLine>) {
        let (lines, queue) = mpsc::channel(QUEUED_LINES);
        (
            Self {
                lines,
                budget: Arc::new(Semaphore::new(QUEUED_BYTES as usize)),
                started: Instant::now(),
                connections: Arc::new(AtomicU64::new(0)),
            },
            queue,
        )
    }

    /// Queues one line of the recording, and waits while the queue is full.
    async fn write(&self, line: &Line<'_>) -> Result<(), Error> {
        let length = line.encoded_length()?;

        // The share is taken before the line is encoded, so that each encoded line in memory
        // holds its share of the budget, also while it waits for space in the queue.
        let share = u32::try_from(length)
            .unwrap_or(QUEUED_BYTES)
            .min(QUEUED_BYTES);
        let permit = Arc::clone(&self.budget)
            .acquire_many_owned(share)
            .await
            .map_err(|_closed| Error::Message("recording: the budget closed".into()))?;

        let encoded = line.encoded(length)?;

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

impl Line<'_> {
    /// Returns the length of the encoded line, its newline included. It neither hashes nor
    /// keeps a byte field.
    fn encoded_length(&self) -> Result<usize, Error> {
        let mut counter = ByteCounter::default();
        self.serialize(&mut Serializer::with_formatter(
            &mut counter,
            BytesFormatter::measuring(self.api_key),
        ))
        .map_err(json_error)?;
        Ok(counter.0 + 1)
    }

    /// Returns the encoded line, followed by a newline, in a buffer of `length` bytes, the
    /// length that [`Self::encoded_length`] returns.
    fn encoded(&self, length: usize) -> Result<Vec<u8>, Error> {
        let mut encoded = Vec::with_capacity(length);
        self.serialize(&mut Serializer::with_formatter(
            &mut encoded,
            BytesFormatter::for_api(self.api_key),
        ))
        .map_err(json_error)?;
        encoded.push(b'\n');
        Ok(encoded)
    }
}

/// Returns `body` with each configuration value of an AlterConfigs or IncrementalAlterConfigs
/// request replaced by [`HIDDEN_CONFIG_VALUE`], and any other body unchanged.
///
/// Kafka's request log hides a value only when its configuration is a password, or when Kafka
/// does not know its type ([`RequestChannel`], [`KafkaConfig.loggableValue`]). The recording
/// hides every value, because the proxy does not know the type of a configuration.
///
/// [`RequestChannel`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/network/RequestChannel.scala#L186-L208
/// [`KafkaConfig.loggableValue`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaConfig.scala#L143-L157
fn with_config_values_hidden(body: &Body) -> Cow<'_, Body> {
    fn hide(value: &mut Option<String>) {
        if value.is_some() {
            *value = Some(HIDDEN_CONFIG_VALUE.into());
        }
    }

    match body {
        Body::AlterConfigsRequest(request) => {
            let mut request = request.clone();
            request
                .resources
                .iter_mut()
                .flatten()
                .flat_map(|resource| resource.configs.iter_mut().flatten())
                .for_each(|config| hide(&mut config.value));
            Cow::Owned(request.into())
        }

        Body::IncrementalAlterConfigsRequest(request) => {
            let mut request = request.clone();
            request
                .resources
                .iter_mut()
                .flatten()
                .flat_map(|resource| resource.configs.iter_mut().flatten())
                .for_each(|config| hide(&mut config.value));
            Cow::Owned(request.into())
        }

        _ => Cow::Borrowed(body),
    }
}

/// An [`io::Write`] that keeps only the number of bytes written to it.
#[derive(Debug, Default)]
struct ByteCounter(usize);

impl io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// How a [`BytesFormatter`] writes a byte field.
#[derive(Clone, Copy, Debug)]
enum BytesForm {
    Whole,
    Hashed,
    Redacted,
}

impl BytesForm {
    fn for_api(api_key: i16) -> Self {
        if SECRET_APIS.contains(&api_key) {
            Self::Redacted
        } else if WHOLE_BYTES_APIS.contains(&api_key) {
            Self::Whole
        } else {
            Self::Hashed
        }
    }
}

/// A JSON formatter that writes each byte field as an object of its length and, by the form of
/// its API, its bytes, their SHA-256 or nothing, instead of serde_json's array of numbers.
#[derive(Clone, Copy, Debug)]
struct BytesFormatter {
    form: BytesForm,
    measuring: bool,
}

impl BytesFormatter {
    fn for_api(api_key: i16) -> Self {
        Self {
            form: BytesForm::for_api(api_key),
            measuring: false,
        }
    }

    /// Returns a formatter that writes each byte field at the length that [`Self::for_api`]
    /// writes it, with placeholder digits in place of its hexadecimal bytes or hash.
    fn measuring(api_key: i16) -> Self {
        Self {
            form: BytesForm::for_api(api_key),
            measuring: true,
        }
    }
}

/// Writes `count` placeholder digits to `writer`.
fn write_placeholder<W>(writer: &mut W, mut count: usize) -> io::Result<()>
where
    W: ?Sized + io::Write,
{
    const DIGITS: [u8; 4096] = [b'0'; 4096];

    while count > 0 {
        let chunk = count.min(DIGITS.len());
        writer.write_all(&DIGITS[..chunk])?;
        count -= chunk;
    }
    Ok(())
}

impl Formatter for BytesFormatter {
    fn write_byte_array<W>(&mut self, writer: &mut W, value: &[u8]) -> io::Result<()>
    where
        W: ?Sized + io::Write,
    {
        write!(writer, "{{\"len\":{}", value.len())?;
        match self.form {
            BytesForm::Whole => {
                writer.write_all(b",\"hex\":\"")?;
                if self.measuring {
                    write_placeholder(writer, 2 * value.len())?;
                } else {
                    for byte in value {
                        write!(writer, "{byte:02x}")?;
                    }
                }
                writer.write_all(b"\"")?;
            }
            BytesForm::Hashed => {
                writer.write_all(b",\"sha256\":\"")?;
                if self.measuring {
                    write_placeholder(writer, SHA256_HEX_DIGITS)?;
                } else {
                    write!(writer, "{:x}", Sha256::digest(value))?;
                }
                writer.write_all(b"\"")?;
            }
            BytesForm::Redacted => {}
        }
        writer.write_all(b"}")
    }
}

/// Writes each line of `lines` to `file`. The writer flushes the file after each batch of lines
/// that it takes from the queue, and after the last recorder is dropped it writes every queued
/// line before it ends. So a proxy that stops gracefully keeps every line. A proxy that is killed
/// loses the batch that the writer is writing and the lines still in the queue.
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
        let connection = input
            .extensions
            .get_ref::<ConnectionNumber>()
            .map(|number| number.0);

        self.record(&Line {
            connection,
            direction: "request",
            time_us: self.recorder.elapsed_micros(),
            api_key,
            api_version,
            correlation_id,
            client_id: client_id.as_deref(),
            body: Some(&with_config_values_hidden(&input.frame.body)),
            error: None,
        })
        .await;

        let extensions = input.extensions.clone();
        let response = self.inner.serve(input).await;

        // The connection writes no response to the client when the inner service marks it as
        // suppressed, as it does for a successful `acks=0` Produce, so the recording leaves the
        // response out too. A failed request is still recorded.
        if response.is_ok() && SuppressResponseExtension::is_marked(&extensions) {
            return response;
        }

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
mod tests;
