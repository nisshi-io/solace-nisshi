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

//! The requests and responses that the recording proxy wrote, in the format that
//! `nisshi_proxy::Proxy::record` documents.

use std::{fs, path::Path, time::Duration};

use anyhow::{Context as _, Result, anyhow, bail};
use nisshi_sans_io::ErrorCode;
use serde_json::Value;

/// Whether a line of the recording holds a request or its response.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Direction {
    Request,
    Response,
}

/// A request or a response of the recording.
#[derive(Clone, Debug)]
pub(crate) struct Exchange {
    /// The proxy's number of the client connection, which pairs a response with its request
    /// together with the correlation id.
    pub(crate) connection: u64,
    pub(crate) correlation_id: i32,
    pub(crate) direction: Direction,
    /// The time since the proxy started.
    pub(crate) time: Duration,
    pub(crate) api_key: i16,
    pub(crate) api_version: i16,
    pub(crate) client_id: Option<String>,
    body: Value,
}

impl Exchange {
    /// Returns the message body, as the recording wrote it.
    pub(crate) fn body(&self) -> &Value {
        &self.body
    }

    /// Returns the field `name` of the message body.
    fn field(&self, name: &str) -> Option<&Value> {
        self.body
            .as_object()
            .and_then(|message| message.values().next())
            .and_then(|fields| fields.get(name))
    }

    /// Returns the error code of a response. The recording leaves out a field that holds its
    /// default value, so a response without `error_code` answered with no error.
    pub(crate) fn error_code(&self) -> Result<ErrorCode> {
        let code = self
            .field("error_code")
            .and_then(Value::as_i64)
            .map_or(Ok(0), i16::try_from)?;
        ErrorCode::try_from(code).map_err(Into::into)
    }

    pub(crate) fn is_follower(&self) -> Result<bool> {
        let leader = self
            .field("leader")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("missing leader in {self:?}"))?;
        let member = self
            .field("member_id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("missing member in {self:?}"))?;
        Ok(!leader.is_empty() && member != leader)
    }

    /// Returns the generation id of a JoinGroup response or a SyncGroup request.
    pub(crate) fn generation_id(&self) -> Option<i64> {
        self.field("generation_id").and_then(Value::as_i64)
    }

    fn is(&self, client_id: &str, api_key: i16, direction: Direction) -> bool {
        self.client_id.as_deref() == Some(client_id)
            && self.api_key == api_key
            && self.direction == direction
    }
}

/// Every request and response of a recording, in the order of the file.
#[derive(Clone, Debug)]
pub(crate) struct Recording {
    exchanges: Vec<Exchange>,
}

impl Recording {
    /// Reads the recording at `path`, after its header line.
    pub(crate) fn read(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path).with_context(|| format!("reading {path:?}"))?;
        let exchanges = text
            .lines()
            .skip(1)
            .map(|line| {
                let line: Value = serde_json::from_str(line)?;
                let field = |name: &str| {
                    line.get(name)
                        .ok_or_else(|| anyhow!("no {name} in a recorded line: {line}"))
                };
                let direction = match field("direction")?.as_str() {
                    Some("request") => Direction::Request,
                    Some("response") => Direction::Response,
                    Some("error") => bail!("proxy request failed: {line}"),
                    _ => bail!("unknown direction: {line}"),
                };
                Ok(Exchange {
                    direction,
                    connection: serde_json::from_value(field("connection")?.clone())?,
                    correlation_id: serde_json::from_value(field("correlation_id")?.clone())?,
                    time: Duration::from_micros(
                        field("time_us")?
                            .as_u64()
                            .ok_or_else(|| anyhow!("time_us: {line}"))?,
                    ),
                    api_key: i16::try_from(
                        field("api_key")?
                            .as_i64()
                            .ok_or_else(|| anyhow!("api_key: {line}"))?,
                    )?,
                    api_version: i16::try_from(
                        field("api_version")?
                            .as_i64()
                            .ok_or_else(|| anyhow!("api_version: {line}"))?,
                    )?,
                    client_id: field("client_id")?.as_str().map(str::to_owned),
                    body: line.get("body").cloned().unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { exchanges })
    }

    pub(crate) fn request_for(&self, response: &Exchange) -> Result<&Exchange> {
        self.exchanges
            .iter()
            .find(|request| {
                request.direction == Direction::Request
                    && request.connection == response.connection
                    && request.correlation_id == response.correlation_id
                    && request.api_key == response.api_key
            })
            .ok_or_else(|| anyhow!("missing request for {response:?}"))
    }

    /// Returns every request and response, in the order of the file.
    pub(crate) fn exchanges(&self) -> &[Exchange] {
        &self.exchanges
    }

    /// Returns the requests of `api_key` that `client_id` sent.
    pub(crate) fn requests<'a>(
        &'a self,
        client_id: &'a str,
        api_key: i16,
    ) -> impl Iterator<Item = &'a Exchange> {
        self.exchanges
            .iter()
            .filter(move |exchange| exchange.is(client_id, api_key, Direction::Request))
    }

    /// Returns the time of the first request of `api_key` that any client sent.
    pub(crate) fn first_request(&self, api_key: i16) -> Option<Duration> {
        self.exchanges
            .iter()
            .find(|exchange| {
                exchange.api_key == api_key && exchange.direction == Direction::Request
            })
            .map(|exchange| exchange.time)
    }

    /// Returns the responses of `api_key` that `client_id` received.
    pub(crate) fn responses<'a>(
        &'a self,
        client_id: &'a str,
        api_key: i16,
    ) -> impl Iterator<Item = &'a Exchange> {
        self.exchanges
            .iter()
            .filter(move |exchange| exchange.is(client_id, api_key, Direction::Response))
    }
}
