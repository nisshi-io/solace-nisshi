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

use std::{
    collections::HashMap,
    fmt,
    path::{Path, PathBuf},
};

use serde_json::Value;

use crate::{Error, files, json, python, recording};

/// The fields that each client fills with free text of its own.
const IGNORED_FIELDS: [&str; 2] = ["tag_buffer", "reason"];

/// One run of a scenario: what its actors printed, and what its consumers sent.
#[derive(Debug)]
pub(crate) struct Run {
    pub(crate) folder: PathBuf,
    pub(crate) name: String,
    /// Each driver of the run that exited with a status other than 0.
    pub(crate) failed: Vec<FailedDriver>,
    /// The suffix that `client-diff run` adds to the run's topic and group names, so that a run does
    /// not see the topics of an earlier one.
    suffix: String,
    /// The consumers of the scenario.
    pub(crate) members: Vec<String>,
    /// What the actors printed, each line an object.
    pub(crate) events: Vec<Value>,
    /// The lines of both proxies' recordings, in the order of their time.
    trace: Vec<recording::Line>,
    /// The member id that the coordinator gave each consumer, by the id.
    member_ids: HashMap<String, String>,
    /// The name of each topic, by its topic id.
    topic_ids: HashMap<String, Value>,
    /// The index in `trace` of the last response or error to each request.
    responses: HashMap<Location, usize>,
}

/// A driver that exited with `status`, other than 0.
#[derive(Debug)]
pub(crate) struct FailedDriver {
    pub(crate) driver: String,
    pub(crate) status: i32,
}

/// Where a request went: its recording, its connection and its correlation id.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct Location {
    pub(crate) recording: String,
    pub(crate) connection: i64,
    pub(crate) correlation_id: i64,
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} connection {} correlation {}",
            self.recording, self.connection, self.correlation_id
        )
    }
}

/// One request of a member: its API, its version, where it went, its body, and the body of
/// its response, if the member received one.
#[derive(Debug)]
pub(crate) struct Request<'a> {
    pub(crate) api: String,
    pub(crate) version: i64,
    pub(crate) location: Location,
    pub(crate) body: &'a Value,
    pub(crate) response: Option<&'a Value>,
}

/// Two runs that a comparison reads, each with the name that the differences give it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RunPair<'a> {
    pub(crate) left_name: &'a str,
    pub(crate) left: &'a Run,
    pub(crate) right_name: &'a str,
    pub(crate) right: &'a Run,
}

impl Run {
    /// Returns each driver of the run in `folder` that exited with a status other than 0,
    /// from the run's `status` file alone, so that a caller can skip a failed run without
    /// reading its recordings.
    pub(crate) fn failed_drivers(folder: &Path) -> Result<Vec<FailedDriver>, Error> {
        let mut failed = Vec::new();
        for line in files::read_lines(&folder.join("status"))? {
            let words: Vec<&str> = line.split_whitespace().collect();
            let [driver, status] = words[..] else {
                return Err(Error::Format(format!(
                    "{}/status: {line}",
                    folder.display()
                )));
            };
            if status != "0" {
                failed.push(FailedDriver {
                    driver: driver.to_owned(),
                    status: status.parse().map_err(|_| {
                        Error::Format(format!("{}/status: {line}", folder.display()))
                    })?,
                });
            }
        }
        Ok(failed)
    }

    /// Returns each of `drivers` that the `status` file of the run in `folder` gives no exit
    /// status of: a run whose file is missing or lacks a driver did not finish, and its
    /// recordings may lack what that driver did.
    pub(crate) fn missing_statuses(folder: &Path, drivers: &[&str]) -> Result<Vec<String>, Error> {
        let ran: Vec<String> = files::read_lines(&folder.join("status"))?
            .iter()
            .filter_map(|line| line.split_whitespace().next().map(str::to_owned))
            .collect();
        Ok(drivers
            .iter()
            .filter(|driver| !ran.iter().any(|ran| ran == *driver))
            .map(|driver| (*driver).to_owned())
            .collect())
    }

    /// Reads the run that `client-diff run` wrote into `folder`.
    pub(crate) fn read(folder: &Path) -> Result<Self, Error> {
        let failed = Self::failed_drivers(folder)?;

        let events_path = folder.join("events.jsonl");
        let mut events = Vec::new();
        for line in files::read_lines(&events_path)? {
            if !line.starts_with('{') {
                continue;
            }
            let event: Value = serde_json::from_str(&line).map_err(|source| Error::Json {
                path: events_path.clone(),
                source,
            })?;
            events.push(event);
        }

        let mut trace = recording::read(&folder.join("trace-java.jsonl"))?;
        trace.extend(recording::read(&folder.join("trace-host.jsonl"))?);
        trace.sort_by_key(|line| line.time_us);

        let mut run = Self {
            folder: folder.to_owned(),
            name: folder
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default(),
            failed,
            suffix: files::read_text(&folder.join("suffix"))?.trim().to_owned(),
            members: files::read_text(&folder.join("consumers"))?
                .split_whitespace()
                .map(str::to_owned)
                .collect(),
            events,
            trace,
            member_ids: HashMap::new(),
            topic_ids: HashMap::new(),
            responses: HashMap::new(),
        };
        run.index_responses()?;
        Ok(run)
    }

    fn index_responses(&mut self) -> Result<(), Error> {
        for (index, line) in self.trace.iter().enumerate() {
            if line.direction == "request" {
                continue;
            }
            _ = self.responses.insert(location(line), index);
            if line.direction != "response" {
                continue;
            }
            let Some(body) = &line.body else {
                continue;
            };
            if let Some(join) = body.get("JoinGroupResponse") {
                let member_id = json::field(join, "member_id")?;
                if python::truthy(member_id)
                    && let Some(client_id) = &line.client_id
                {
                    _ = self
                        .member_ids
                        .insert(python::text(member_id), client_id.clone());
                }
            }
            if let Some(metadata) = body.get("MetadataResponse") {
                for topic in json::items(json::field(metadata, "topics")?)? {
                    let (topic_id, name) =
                        (json::field(topic, "topic_id")?, json::field(topic, "name")?);
                    if python::truthy(topic_id) && python::truthy(name) {
                        _ = self.topic_ids.insert(python::text(topic_id), name.clone());
                    }
                }
            }
        }
        Ok(())
    }

    /// Returns `value` without this run's suffix, member ids and free text: the suffix leaves
    /// each string, a member id becomes `<CLIENT-ID>`, and the fields in [`IGNORED_FIELDS`]
    /// leave each object.
    pub(crate) fn normal(&self, value: &Value) -> Value {
        match value {
            Value::Object(fields) => Value::Object(
                fields
                    .iter()
                    .filter(|(key, _)| !IGNORED_FIELDS.contains(&key.as_str()))
                    .map(|(key, field)| (key.clone(), self.normal(field)))
                    .collect(),
            ),
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| self.normal(item)).collect())
            }
            Value::String(text) => Value::String(match self.member_ids.get(text) {
                Some(client_id) => format!("<{client_id}>"),
                None => text.replace(&format!("-{}", self.suffix), ""),
            }),
            other => other.clone(),
        }
    }

    /// Returns the name of a topic of a Fetch request or response, without the suffix: its
    /// `topic`, or the name of its `topic_id`, or the id when the run never learned its name.
    pub(crate) fn topic_name(&self, topic: &Value) -> Result<String, Error> {
        let name = json::field(topic, "topic")?;
        if python::truthy(name) {
            Ok(python::text(&self.normal(name)))
        } else {
            Ok(self.name_of_topic_id(json::field(topic, "topic_id")?))
        }
    }

    /// Returns the name of the topic `topic_id`, without the suffix, or the id when the run
    /// never learned its name.
    pub(crate) fn name_of_topic_id(&self, topic_id: &Value) -> String {
        let topic_id = python::text(topic_id);
        let chosen = match self.topic_ids.get(&topic_id) {
            Some(name) if python::truthy(name) => name.clone(),
            _ => Value::String(topic_id),
        };
        python::text(&self.normal(&chosen))
    }

    /// Returns each `poll` event whose condition did not hold.
    pub(crate) fn unmet_polls(&self) -> impl Iterator<Item = &Value> {
        self.events.iter().filter(|event| {
            *json::get(event, "event") == "poll" && !python::truthy(json::get(event, "met"))
        })
    }

    /// Returns each step of `member` that failed, and each commit that it printed as failed,
    /// as [`Run::member_events`] returns them.
    pub(crate) fn failures(&self, member: &str) -> Vec<Value> {
        self.member_events(member)
            .into_iter()
            .filter(|event| {
                let name = json::get(event, "event");
                *name == "error" || (*name == "commit" && !json::get(event, "error").is_null())
            })
            .collect()
    }

    /// Returns the events of `member`, without the member and the step that a callback ran
    /// during, which only some drivers print.
    pub(crate) fn member_events(&self, member: &str) -> Vec<Value> {
        self.events
            .iter()
            .filter(|event| json::get(event, "member").as_str() == Some(member))
            .filter_map(Value::as_object)
            .map(|event| Value::Object(json::without(event, &["member", "during"])))
            .collect()
    }

    /// Returns each request of `member`, in order.
    pub(crate) fn requests(&self, member: &str) -> Result<Vec<Request<'_>>, Error> {
        let mut requests = Vec::new();
        for line in &self.trace {
            if line.client_id.as_deref() != Some(member) || line.direction != "request" {
                continue;
            }
            let Some((body_name, body)) = line
                .body
                .as_ref()
                .filter(|body| body.len() == 1)
                .and_then(|body| body.iter().next())
            else {
                return Err(Error::Format(format!(
                    "a request without one body: {} {:?}",
                    location(line),
                    line.body
                )));
            };
            let location = location(line);
            let response = self
                .responses
                .get(&location)
                .and_then(|index| self.trace.get(*index))
                .filter(|response| response.direction == "response")
                .and_then(|response| response.body.as_ref())
                .and_then(|body| body.values().next());
            requests.push(Request {
                api: api_name(line.api_key).unwrap_or(body_name).to_owned(),
                version: line.api_version,
                location,
                body,
                response,
            });
        }
        Ok(requests)
    }
}

fn location(line: &recording::Line) -> Location {
    Location {
        recording: line.recording.clone(),
        connection: line.connection,
        correlation_id: line.correlation_id,
    }
}

/// Returns the name of each API that a consumer sends.
fn api_name(api_key: i64) -> Option<&'static str> {
    Some(match api_key {
        0 => "Produce",
        1 => "Fetch",
        2 => "ListOffsets",
        3 => "Metadata",
        8 => "OffsetCommit",
        9 => "OffsetFetch",
        10 => "FindCoordinator",
        11 => "JoinGroup",
        12 => "Heartbeat",
        13 => "LeaveGroup",
        14 => "SyncGroup",
        18 => "ApiVersions",
        22 => "InitProducerId",
        23 => "OffsetForLeaderEpoch",
        _ => return None,
    })
}
