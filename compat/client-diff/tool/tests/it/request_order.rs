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

//! Which orders and values in a request the comparison keeps: it sorts the topics and
//! partitions that a client lists in an order without meaning, and keeps the rest.

use std::fs;

use nisshi_client_diff::{Report, ReportOptions};
use serde_json::{Value, json};
use tempfile::TempDir;

const DRIVERS: &str = r#"{
  "drivers": {
    "java": {"place": "container", "binary": null, "key_prefix": null, "ordered_requests": true,
             "ordered_events": true, "own_assignors": false, "broker_traced": true},
    "rust": {"place": "host", "binary": "x", "key_prefix": "", "ordered_requests": true,
             "ordered_events": true, "own_assignors": false, "broker_traced": false}
  },
  "runs": {
    "java": {"driver": "java", "mixed": null},
    "rust": {"driver": "rust", "mixed": null}
  }
}"#;

/// The results against Kafka of one scenario, `s`, of one consumer, `m1`, whose `java` and
/// `rust` runs print the same events and send the requests that a test gives them.
struct Fixture {
    folder: TempDir,
}

impl Fixture {
    fn new() -> Self {
        let fixture = Self {
            folder: tempfile::tempdir().unwrap(),
        };
        let root = fixture.folder.path();
        fs::write(root.join("drivers.json"), DRIVERS).unwrap();
        fs::write(root.join("FINDINGS.md"), "# Findings\n").unwrap();
        fs::write(root.join("expected-diffs.txt"), "").unwrap();
        let scenario = root.join("kafka/s");
        fs::create_dir_all(&scenario).unwrap();
        fs::write(
            scenario.join("scenario.txt"),
            "consumer m1 group.id=g\nm1 subscribe t\n",
        )
        .unwrap();
        for run in ["java", "rust"] {
            let folder = scenario.join(run);
            fs::create_dir_all(&folder).unwrap();
            fs::write(folder.join("status"), format!("{run} 0\n")).unwrap();
            fs::write(folder.join("suffix"), "r1\n").unwrap();
            fs::write(folder.join("consumers"), "m1\n").unwrap();
            fs::write(
                folder.join("events.jsonl"),
                lines(&[
                    json!({"member": "m1", "event": "started"}),
                    json!({"member": "m1", "event": "closed"}),
                ]),
            )
            .unwrap();
            fixture.write_trace(run, &[]);
        }
        fixture
    }

    /// Replaces the recording of `run` with a header and `requests`.
    fn write_trace(&self, run: &str, requests: &[Value]) {
        let folder = self.folder.path().join("kafka/s").join(run);
        // The comparison tells the recordings apart by the first 8 characters of their ids.
        let header = json!({"format": 1, "recording": format!("{run:0>8}")});
        let mut text = lines(&[header]);
        text.push_str(&lines(requests));
        fs::write(folder.join("trace-host.jsonl"), text).unwrap();
        // The other proxy recorded nothing but its header.
        let other = json!({"format": 1, "recording": format!("{run:1>8}")});
        fs::write(folder.join("trace-java.jsonl"), lines(&[other])).unwrap();
    }

    /// Returns the key of each difference that the report finds: `expected-diffs.txt` is
    /// empty, so each is unexpected. Fails when the report lists a problem, such as a
    /// recording that lacks a field, because the report then skips the scenario.
    fn keys(&self) -> Vec<String> {
        let root = self.folder.path();
        let report = Report::build(&ReportOptions {
            results: root.join("kafka"),
            expected: root.join("expected-diffs.txt"),
            findings: root.join("FINDINGS.md"),
            drivers: root.join("drivers.json"),
            baseline: None,
            complete: false,
        })
        .unwrap();
        let last = report.lines.last().map(String::as_str).unwrap_or_default();
        assert!(
            last.ends_with(" 0 other problems"),
            "the report lists a problem:\n{}",
            report.lines.join("\n")
        );
        report
            .lines
            .iter()
            .filter_map(|line| line.strip_prefix("  UNEXPECTED "))
            .map(|line| line.lines().next().unwrap_or_default().to_owned())
            .collect()
    }
}

fn lines(values: &[Value]) -> String {
    values.iter().map(|value| format!("{value}\n")).collect()
}

/// Returns a request of `member` that a recording holds: the `api_key` API at version 1, on
/// connection 1, with `correlation_id` also its time, and `body` named `body_name`.
fn request(member: &str, api_key: i64, correlation_id: i64, body_name: &str, body: Value) -> Value {
    json!({"connection": 1, "direction": "request", "time_us": correlation_id,
           "api_key": api_key, "api_version": 1, "correlation_id": correlation_id,
           "client_id": member, "body": {body_name: body}})
}

fn metadata(member: &str, topics: Value) -> Value {
    request(
        member,
        3,
        1,
        "MetadataRequest",
        json!({"topics": topics, "allow_auto_topic_creation": true}),
    )
}

fn join_group(member: &str, protocols: &[(&str, Value)]) -> Value {
    let protocols: Vec<Value> = protocols
        .iter()
        .map(|(name, metadata)| json!({"name": name, "metadata": metadata}))
        .collect();
    request(
        member,
        11,
        2,
        "JoinGroupRequest",
        json!({"group_id": "g", "member_id": "", "protocol_type": "consumer",
               "protocols": protocols}),
    )
}

fn sync_group(member: &str, assignments: &[(&str, Value)]) -> Value {
    let assignments: Vec<Value> = assignments
        .iter()
        .map(|(member_id, assignment)| json!({"member_id": member_id, "assignment": assignment}))
        .collect();
    request(
        member,
        14,
        3,
        "SyncGroupRequest",
        json!({"group_id": "g", "member_id": "", "generation_id": 1,
               "assignments": assignments}),
    )
}

fn string(text: &str) -> Vec<u8> {
    let mut bytes = u16::try_from(text.len()).unwrap().to_be_bytes().to_vec();
    bytes.extend(text.as_bytes());
    bytes
}

fn array(items: Vec<Vec<u8>>) -> Vec<u8> {
    let mut bytes = u32::try_from(items.len()).unwrap().to_be_bytes().to_vec();
    bytes.extend(items.concat());
    bytes
}

fn topic_partitions(owned: &[(&str, &[i32])]) -> Vec<u8> {
    array(
        owned
            .iter()
            .map(|(topic, partitions)| {
                let mut bytes = string(topic);
                bytes.extend(array(
                    partitions
                        .iter()
                        .map(|partition| partition.to_be_bytes().to_vec())
                        .collect(),
                ));
                bytes
            })
            .collect(),
    )
}

/// Returns `bytes` as a recording holds a field of bytes.
fn recorded(bytes: &[u8]) -> Value {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    json!({"len": bytes.len(), "hex": hex})
}

/// Returns a version 1 subscription to `topics`, without user data, that owns `owned`.
fn subscription(topics: &[&str], owned: &[(&str, &[i32])]) -> Value {
    let mut bytes = 1_i16.to_be_bytes().to_vec();
    bytes.extend(array(topics.iter().map(|topic| string(topic)).collect()));
    bytes.extend((-1_i32).to_be_bytes());
    bytes.extend(topic_partitions(owned));
    recorded(&bytes)
}

/// Returns a version 0 assignment of `owned`, without user data.
fn assignment(owned: &[(&str, &[i32])]) -> Value {
    let mut bytes = 0_i16.to_be_bytes().to_vec();
    bytes.extend(topic_partitions(owned));
    bytes.extend((-1_i32).to_be_bytes());
    recorded(&bytes)
}

#[test]
fn metadata_for_every_topic_differs_from_metadata_for_none() {
    let fixture = Fixture::new();
    fixture.write_trace("java", &[metadata("m1", json!([]))]);
    fixture.write_trace("rust", &[metadata("m1", Value::Null)]);
    assert_eq!(
        fixture.keys(),
        [
            "trace:m1:metadata:only-java:allow_auto_topic_creation=true,topics=",
            "trace:m1:metadata:only-rust:allow_auto_topic_creation=true,topics=*",
        ]
    );
}

#[test]
fn metadata_for_every_topic_differs_from_metadata_for_one() {
    // A topic named `null`, which a label of `null` for every topic would be equal to, and a
    // topic that a request names by its id alone.
    let one_topic = [
        (
            json!([{"name": "null-r1", "topic_id": "AAAAAAAAAAAAAAAAAAAAAA"}]),
            "null",
        ),
        (
            json!([{"name": null, "topic_id": "8Tv5GX3dQIWV7Lw1XWfaFw"}]),
            "id:8Tv5GX3dQIWV7Lw1XWfaFw",
        ),
    ];
    for (topics, label) in one_topic {
        let fixture = Fixture::new();
        fixture.write_trace("java", &[metadata("m1", Value::Null)]);
        fixture.write_trace("rust", &[metadata("m1", topics)]);
        assert_eq!(
            fixture.keys(),
            [
                "trace:m1:metadata:only-java:allow_auto_topic_creation=true,topics=*".to_owned(),
                format!(
                    "trace:m1:metadata:only-rust:allow_auto_topic_creation=true,topics={label}"
                ),
            ]
        );
    }
}

#[test]
fn metadata_topics_in_another_order_do_not_differ() {
    let fixture = Fixture::new();
    fixture.write_trace(
        "java",
        &[metadata("m1", json!([{"name": "a-r1"}, {"name": "b-r1"}]))],
    );
    fixture.write_trace(
        "rust",
        &[metadata("m1", json!([{"name": "b-r1"}, {"name": "a-r1"}]))],
    );
    assert_eq!(fixture.keys(), Vec::<String>::new());
}

#[test]
fn subscriptions_and_assignments_in_another_order_do_not_differ() {
    let fixture = Fixture::new();
    fixture.write_trace(
        "java",
        &[
            join_group(
                "m1",
                &[(
                    "range",
                    subscription(&["a", "b"], &[("a", &[0, 1]), ("b", &[0])]),
                )],
            ),
            sync_group("m1", &[("m1", assignment(&[("a", &[0, 1]), ("b", &[0])]))]),
        ],
    );
    fixture.write_trace(
        "rust",
        &[
            join_group(
                "m1",
                &[(
                    "range",
                    subscription(&["b", "a"], &[("b", &[0]), ("a", &[1, 0])]),
                )],
            ),
            sync_group("m1", &[("m1", assignment(&[("b", &[0]), ("a", &[1, 0])]))]),
        ],
    );
    assert_eq!(fixture.keys(), Vec::<String>::new());
}

#[test]
fn protocols_in_another_order_differ() {
    let fixture = Fixture::new();
    let range = ("range", subscription(&["a"], &[]));
    let sticky = ("sticky", subscription(&["a"], &[]));
    fixture.write_trace(
        "java",
        &[join_group("m1", &[range.clone(), sticky.clone()])],
    );
    fixture.write_trace("rust", &[join_group("m1", &[sticky, range])]);
    assert_eq!(
        fixture.keys(),
        [
            "trace:m1:group:JoinGroup.protocols[].name",
            "trace:m1:group:JoinGroup.protocols[].name",
        ]
    );
}
