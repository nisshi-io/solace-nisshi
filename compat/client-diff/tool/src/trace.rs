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

//! What one member sent in a run, reduced to what two clients must send alike, and the
//! comparison of two members' traces.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde_json::{Map, Value, json};

use crate::{
    Error, consumer_protocol,
    difference::{self, Difference, Side},
    json, python,
    record_id::RecordId,
    run::{Location, Request, Run, RunPair},
};

/// The requests whose order the comparison keeps. Heartbeat and Metadata requests go out on a
/// timer, and Kafka's consumer looks up its coordinator again whenever its connection to it
/// drops, so the comparison keeps only the distinct requests of each, and Fetch has its own.
const SEQUENCED: [&str; 6] = [
    "JoinGroup",
    "SyncGroup",
    "LeaveGroup",
    "OffsetCommit",
    "OffsetFetch",
    "ListOffsets",
];

/// The requests of one member, in the forms that the comparison compares. Each map holds the
/// label of each distinct request and where the first such request went.
#[derive(Debug, Default)]
pub(crate) struct Trace {
    /// The requests of [`SEQUENCED`], each with its `api`, in order, without repeats.
    group: Vec<Value>,
    group_locations: Vec<Location>,
    heartbeats: BTreeMap<String, Location>,
    coordinators: BTreeMap<String, Location>,
    metadata: BTreeMap<String, Location>,
    /// Each Fetch request's fields, other than its partitions and its session.
    fetch_shapes: BTreeMap<String, Location>,
    /// Each partition of a Fetch request that returned a record that the member received.
    fetch_partitions: BTreeMap<String, Location>,
    /// Whether the member fetched in a fetch session.
    fetch_sessions: bool,
    versions: BTreeMap<String, BTreeSet<i64>>,
    apis: BTreeMap<String, Location>,
    /// The partitions in the fetch session of each recording and connection.
    sessions: HashMap<(String, i64), FetchSession>,
    /// The records that the member received.
    received: HashSet<RecordId>,
}

/// The partitions of a fetch session, each by its topic and index, with the fields of its last
/// fetch.
type FetchSession = HashMap<(String, i64), Map<String, Value>>;

impl Trace {
    fn read(run: &Run, member: &str) -> Result<Self, Error> {
        let mut trace = Self::default();
        for event in run.member_events(member) {
            if *json::field(&event, "event")? == "record" {
                _ = trace.received.insert(RecordId::of_event(&event)?);
            }
        }
        for request in run.requests(member)? {
            let api = request.api.as_str();
            _ = trace
                .apis
                .entry(api.to_owned())
                .or_insert_with(|| request.location.clone());
            _ = trace
                .versions
                .entry(api.to_owned())
                .or_default()
                .insert(request.version);
            if api == "Fetch" {
                trace.add_fetch(run, &request)?;
                continue;
            }
            let body = run.normal(&sequenced(api, request.body)?);
            let location = request.location;
            if SEQUENCED.contains(&api) {
                let mut entry = json::object(&body)?.clone();
                _ = entry.insert("api".to_owned(), Value::String(api.to_owned()));
                trace.group.push(Value::Object(entry));
                trace.group_locations.push(location);
            } else if api == "Heartbeat" {
                // The JoinGroup and SyncGroup requests carry each generation, and a member
                // that closes soon after a rebalance may or may not heartbeat in the new one.
                let fields = json::without(json::object(&body)?, &["generation_id"]);
                _ = trace
                    .heartbeats
                    .entry(json::label(&Value::Object(fields)))
                    .or_insert(location);
            } else if api == "FindCoordinator" {
                _ = trace
                    .coordinators
                    .entry(json::label(&body))
                    .or_insert(location);
            } else if api == "Metadata" {
                // `null` asks for every topic, and `[]` for none. Since version 10, a topic
                // without a name is looked up by its id. `*` and `id:` start no topic name, so
                // neither label is a topic's.
                let topics = json::field(&body, "topics")?;
                let topics = if topics.is_null() {
                    Value::String("*".to_owned())
                } else {
                    let mut names = json::array(topics)?
                        .iter()
                        .map(|topic| {
                            let name = json::field(topic, "name")?;
                            Ok(if name.is_null() {
                                let topic_id = json::field(topic, "topic_id")?;
                                Value::String(format!("id:{}", run.name_of_topic_id(topic_id)))
                            } else {
                                name.clone()
                            })
                        })
                        .collect::<Result<Vec<_>, Error>>()?;
                    names.sort_by(python::compare);
                    Value::Array(names)
                };
                let mut fields = json::object(&body)?.clone();
                _ = fields.insert("topics".to_owned(), topics);
                _ = trace
                    .metadata
                    .entry(json::label(&Value::Object(fields)))
                    .or_insert(location);
            }
        }
        trace.collapse_group();
        Ok(trace)
    }

    /// Drops each group request that repeats the one before it, such as a retried request,
    /// and keeps where the first of each run of repeats went.
    fn collapse_group(&mut self) {
        let mut kept = Vec::new();
        let mut kept_locations = Vec::new();
        for (entry, location) in self.group.drain(..).zip(self.group_locations.drain(..)) {
            if kept.last() != Some(&entry) {
                kept.push(entry);
                kept_locations.push(location);
            }
        }
        self.group = kept;
        self.group_locations = kept_locations;
    }

    fn add_fetch(&mut self, run: &Run, request: &Request<'_>) -> Result<(), Error> {
        let body = request.body;
        let location = &request.location;
        let session_epoch = json::field(body, "session_epoch")?;
        if *json::field(body, "session_id")? != 0 || *session_epoch != -1 {
            self.fetch_sessions = true;
        }

        // A tag buffer is [[count], [[tag], [size], byte, ...], ...].
        let tag_buffer = json::field(body, "tag_buffer")?;
        let no_tags = json!([[0]]);
        let tags = json::array(if python::truthy(tag_buffer) {
            tag_buffer
        } else {
            &no_tags
        })?
        .iter()
        .skip(1)
        .map(|entry| first_item(entry).and_then(first_item).cloned())
        .collect::<Result<Vec<_>, _>>()?;
        let mut shape = json::without(
            json::object(body)?,
            &[
                "topics",
                "forgotten_topics_data",
                "session_id",
                "session_epoch",
                "tag_buffer",
            ],
        );
        _ = shape.insert("tagged_fields".to_owned(), Value::Array(tags));
        _ = self
            .fetch_shapes
            .entry(json::label(&Value::Object(shape)))
            .or_insert_with(|| location.clone());

        // Kafka's consumer lists only the partitions that changed in a fetch of a session, so
        // the fetch session of each connection is rebuilt to know what each fetch asked for.
        let session = self
            .sessions
            .entry((location.recording.clone(), location.connection))
            .or_default();
        if *session_epoch == 0 || *session_epoch == -1 {
            session.clear();
        }
        for topic in json::items(json::field(body, "forgotten_topics_data")?)? {
            let key = topic_key(topic)?;
            for index in json::items(json::field(topic, "partitions")?)? {
                _ = session.remove(&(key.clone(), json::integer(index)?));
            }
        }
        for topic in json::items(json::field(body, "topics")?)? {
            for partition in json::array(json::field(topic, "partitions")?)? {
                let index = json::field(partition, "partition")?;
                let mut fields = json::without(json::object(partition)?, &["tag_buffer"]);
                _ = fields.insert(
                    "partition".to_owned(),
                    Value::String(format!(
                        "{}-{}",
                        run.topic_name(topic)?,
                        python::text(index)
                    )),
                );
                _ = session.insert((topic_key(topic)?, json::integer(index)?), fields);
            }
        }

        // A fetch that returned no records, or records that the application never received,
        // depends on timing: Kafka sends the next fetch before its poll returns, a consumer that
        // closes or gives up the partition drops the records of a fetch that was still waiting,
        // and one that closes at once never reads the response. So the comparison keeps the
        // partitions that returned a record that the member received.
        let responses = match request.response {
            Some(response) if python::truthy(response) => {
                json::items(json::field(response, "responses")?)?
            }
            _ => &[],
        };
        for topic in responses {
            for partition in json::items(json::field(topic, "partitions")?)? {
                let records = json::field(partition, "records")?;
                let key = (
                    topic_key(topic)?,
                    json::integer(json::field(partition, "partition_index")?)?,
                );
                let Some(fields) = session.get(&key) else {
                    continue;
                };
                if !records.is_object() {
                    continue;
                }
                let name = fields
                    .get("partition")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if returned_received_record(&self.received, name, records)? {
                    _ = self
                        .fetch_partitions
                        .entry(json::label(&Value::Object(fields.clone())))
                        .or_insert_with(|| location.clone());
                }
            }
        }
        Ok(())
    }
}

/// Returns whether a batch of `records` holds a record of `partition` that the member
/// received.
fn returned_received_record(
    received: &HashSet<RecordId>,
    partition: &str,
    records: &Value,
) -> Result<bool, Error> {
    for batch in json::items(json::field(records, "batches")?)? {
        let first = json::integer(json::field(batch, "base_offset")?)?;
        let last = first.saturating_add(json::integer(json::field(batch, "last_offset_delta")?)?);
        if received
            .iter()
            .any(|record| record.partition == partition && (first..=last).contains(&record.offset))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn first_item(value: &Value) -> Result<&Value, Error> {
    json::array(value)?
        .first()
        .ok_or_else(|| Error::Format(format!("an empty tag buffer entry: {}", json::brief(value))))
}

/// Returns the name or the id of a topic of a Fetch request or response.
fn topic_key(topic: &Value) -> Result<String, Error> {
    let name = json::field(topic, "topic")?;
    if python::truthy(name) {
        Ok(python::text(name))
    } else {
        Ok(python::text(json::field(topic, "topic_id")?))
    }
}

/// Returns `value` with each array of topics or partitions in order. Kafka's consumer lists
/// them in the order of a `HashMap`, which does not mean anything.
fn sorted_partitions(value: &Value) -> Value {
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, field)| (key.clone(), sorted_partitions(field)))
                .collect(),
        ),
        Value::Array(items) => {
            let mut items: Vec<Value> = items.iter().map(sorted_partitions).collect();
            if items.iter().all(python::is_int) {
                items.sort_by(python::compare);
                return Value::Array(items);
            }
            for key in ["name", "topic", "partition_index", "partition"] {
                if !items.is_empty() && items.iter().all(|item| item.get(key).is_some()) {
                    items.sort_by_cached_key(|item| python::dumps(json::get(item, key)));
                    return Value::Array(items);
                }
            }
            Value::Array(items)
        }
        other => other.clone(),
    }
}

/// Returns the body of a request of `api` with the consumer protocol's bytes decoded, and its
/// topics and partitions in order.
fn sequenced(api: &str, body: &Value) -> Result<Value, Error> {
    match api {
        "OffsetCommit" | "OffsetFetch" | "ListOffsets" => Ok(sorted_partitions(body)),
        "JoinGroup" => {
            // The protocols stay in the order of the member's preference.
            let mut fields = json::object(body)?.clone();
            let protocols = json::items(json::field(body, "protocols")?)?
                .iter()
                .map(|protocol| {
                    let mut protocol_fields = json::object(protocol)?.clone();
                    let metadata = sorted_subscription(json::field(protocol, "metadata")?)?;
                    _ = protocol_fields.insert("metadata".to_owned(), metadata);
                    Ok(Value::Object(protocol_fields))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            _ = fields.insert("protocols".to_owned(), Value::Array(protocols));
            Ok(Value::Object(fields))
        }
        "SyncGroup" => {
            let mut fields = json::object(body)?.clone();
            let mut assignments = json::items(json::field(body, "assignments")?)?
                .iter()
                .map(|entry| {
                    let mut entry_fields = json::object(entry)?.clone();
                    let assignment = sorted_partitions(&consumer_protocol::assignment(
                        json::field(entry, "assignment")?,
                    )?);
                    _ = entry_fields.insert("assignment".to_owned(), assignment);
                    Ok(Value::Object(entry_fields))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            assignments.sort_by(|left, right| {
                python::compare(json::get(left, "member_id"), json::get(right, "member_id"))
            });
            _ = fields.insert("assignments".to_owned(), Value::Array(assignments));
            Ok(Value::Object(fields))
        }
        _ => Ok(body.clone()),
    }
}

/// Returns the decoded subscription of a JoinGroup protocol's `metadata`, with its topics and
/// partitions in order.
fn sorted_subscription(field: &Value) -> Result<Value, Error> {
    let mut decoded = sorted_partitions(&consumer_protocol::subscription(field)?);
    if let Some(Value::Array(topics)) = decoded.get_mut("topics") {
        topics.sort_by_cached_key(python::dumps);
    }
    Ok(decoded)
}

/// Compares the requests of `member` in two runs. With `in_order` false, the group requests
/// are compared field by field and by their number for each API, without their order:
/// librdkafka sends them from threads of its own, so their order depends on timing.
pub(crate) fn compare(
    differences: &mut Vec<Difference>,
    prefix: &str,
    member: &str,
    runs: RunPair<'_>,
    in_order: bool,
) -> Result<(), Error> {
    let left = Trace::read(runs.left, member)?;
    let right = Trace::read(runs.right, member)?;
    let (left_name, right_name) = (runs.left_name, runs.right_name);
    let key = format!("{prefix}trace:{member}");
    if in_order {
        difference::compare_sequences(
            differences,
            &format!("{key}:group"),
            Side {
                name: left_name,
                entries: &left.group,
                locations: Some(&left.group_locations),
            },
            Side {
                name: right_name,
                entries: &right.group,
                locations: Some(&right.group_locations),
            },
            |entry| json::field(entry, "api").cloned(),
        )?;
    } else {
        difference::compare_fields(
            differences,
            &format!("{key}:fields"),
            (left_name, &left.group),
            (right_name, &right.group),
        )?;
        difference::compare_counts(
            differences,
            &format!("{key}:counts"),
            (left_name, &left.group),
            (right_name, &right.group),
        )?;
    }
    for (name, one, other) in [
        ("heartbeat", &left.heartbeats, &right.heartbeats),
        ("metadata", &left.metadata, &right.metadata),
        ("coordinator", &left.coordinators, &right.coordinators),
        ("fetch:shape", &left.fetch_shapes, &right.fetch_shapes),
        (
            "fetch:partitions",
            &left.fetch_partitions,
            &right.fetch_partitions,
        ),
    ] {
        difference::compare_sets(
            differences,
            &format!("{key}:{name}"),
            (left_name, one),
            (right_name, other),
        );
    }
    if left.fetch_sessions != right.fetch_sessions {
        differences.push(Difference {
            key: format!("{key}:fetch:sessions"),
            detail: format!(
                "{left_name} {}, {right_name} {}",
                python::repr(&Value::Bool(left.fetch_sessions)),
                python::repr(&Value::Bool(right.fetch_sessions))
            ),
        });
    }
    difference::compare_sets(
        differences,
        &format!("{key}:apis"),
        (left_name, &left.apis),
        (right_name, &right.apis),
    );
    for (api, one) in &left.versions {
        let Some(other) = right.versions.get(api) else {
            continue;
        };
        if one != other {
            let one = joined(one);
            let other = joined(other);
            differences.push(Difference {
                key: format!("{key}:versions:{api}:{left_name}={one}:{right_name}={other}"),
                detail: format!("{left_name} {one}, {right_name} {other}"),
            });
        }
    }
    Ok(())
}

fn joined(versions: &BTreeSet<i64>) -> String {
    versions
        .iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join("+")
}
