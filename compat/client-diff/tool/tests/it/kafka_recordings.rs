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

//! The checked-in Kafka recordings that `nisshi-broker` compares its in-process runs with: each
//! is current for its scenario, `record` writes them, and the comparison reads them.

use std::{
    fs,
    path::{Path, PathBuf},
};

use nisshi_client_diff::recorded::{InProcessRun, Recordings, RefusedSync, Source};
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::fixture::{GoldenCopy, SCENARIO};

/// The folder of the client diff in this repository.
fn client_diff() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..")
}

#[test]
fn every_scenario_has_a_current_recording() {
    let problems = Recordings::new(&client_diff()).problems().unwrap();
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// A client diff folder in a temporary folder, with `eager-takeover` from `golden/` as its only
/// scenario, recorded from golden's Kafka results.
struct Recorded {
    golden: GoldenCopy,
    root: TempDir,
}

impl Recorded {
    fn new() -> Self {
        let golden = GoldenCopy::new();
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join("scenarios")).unwrap();
        _ = fs::copy(
            golden
                .root()
                .join("kafka")
                .join(SCENARIO)
                .join("scenario.txt"),
            root.path().join(format!("scenarios/{SCENARIO}.txt")),
        )
        .unwrap();
        for file in ["drivers.json", "FINDINGS.md", "expected-diffs.txt"] {
            _ = fs::copy(golden.root().join(file), root.path().join(file)).unwrap();
        }
        let recorded = Self { golden, root };
        let names = recorded
            .recordings()
            .record(&recorded.golden.root().join("kafka"), &[], &source())
            .unwrap();
        assert_eq!(names, [SCENARIO]);
        recorded
    }

    fn recordings(&self) -> Recordings {
        Recordings::new(self.root.path())
    }

    fn scenario_file(&self) -> PathBuf {
        self.root.path().join(format!("scenarios/{SCENARIO}.txt"))
    }

    fn recorded_file(&self) -> PathBuf {
        self.recordings().folder(SCENARIO).join("RECORDED")
    }

    fn record_error(&self, target: &str) -> String {
        self.recordings()
            .record(&self.golden.root().join(target), &[], &source())
            .unwrap_err()
            .to_string()
    }

    /// Returns the problems with the recordings.
    fn problems(&self) -> Vec<String> {
        self.recordings().problems().unwrap()
    }

    /// Compares golden's run of `rust` against Nisshi, with `events`, with the recording.
    fn compare(&self, events: &[Value]) -> nisshi_client_diff::Report {
        let run = self.golden.run_folder("nisshi", "rust");
        let suffix = fs::read_to_string(run.join("suffix")).unwrap();
        let consumers: Vec<String> = fs::read_to_string(run.join("consumers"))
            .unwrap()
            .split_whitespace()
            .map(str::to_owned)
            .collect();
        self.recordings()
            .compare(
                SCENARIO,
                &InProcessRun {
                    events,
                    trace: &run.join("trace-host.jsonl"),
                    suffix: suffix.trim(),
                    consumers: &consumers,
                    refused_syncs: &[],
                },
                &self.root.path().join("work"),
            )
            .unwrap()
    }
}

fn source() -> Source {
    Source {
        ci_run: "123".to_owned(),
        head: "abc".to_owned(),
    }
}

#[test]
fn a_recorded_scenario_has_no_problem() {
    let recorded = Recorded::new();
    assert_eq!(recorded.problems(), Vec::<String>::new());
    let text = fs::read_to_string(recorded.recorded_file()).unwrap();
    assert!(text.contains("ci-run 123\n"), "{text}");
    assert!(text.contains("head abc\n"), "{text}");
}

#[test]
fn an_edited_scenario_fails_the_check() {
    let recorded = Recorded::new();
    let mut text = fs::read_to_string(recorded.scenario_file()).unwrap();
    text.push_str("# a comment changes the scenario too\n");
    fs::write(recorded.scenario_file(), text).unwrap();

    let problems = recorded.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(problems[0].contains(&format!("just compat-client-diff-record {SCENARIO}")));
    assert!(
        problems[0].starts_with(&format!(
            "{SCENARIO}: the scenario changed since its recording"
        )),
        "{problems:?}"
    );
}

#[test]
fn a_recording_without_its_hash_is_a_problem() {
    let recorded = Recorded::new();
    let text = fs::read_to_string(recorded.recorded_file()).unwrap();
    let without: String = text
        .lines()
        .filter(|line| !line.starts_with("scenario-sha256 "))
        .map(|line| format!("{line}\n"))
        .collect();
    fs::write(recorded.recorded_file(), without).unwrap();

    let problems = recorded.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].starts_with(&format!("{SCENARIO}: RECORDED has no scenario-sha256")),
        "{problems:?}"
    );
}

#[test]
fn a_recording_of_another_kafka_image_is_a_problem() {
    let recorded = Recorded::new();
    let text = fs::read_to_string(recorded.recorded_file()).unwrap();
    let other: String = text
        .lines()
        .map(|line| {
            if line.starts_with("kafka-image ") {
                "kafka-image apache/kafka:3.9.0".to_owned()
            } else {
                line.to_owned()
            }
        })
        .map(|line| format!("{line}\n"))
        .collect();
    fs::write(recorded.recorded_file(), other).unwrap();

    let problems = recorded.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].starts_with(&format!(
            "{SCENARIO}: recorded on apache/kafka:3.9.0, not on apache/kafka:3.9.1@"
        )),
        "{problems:?}"
    );
}

#[test]
fn a_scenario_without_a_recording_is_a_problem() {
    let recorded = Recorded::new();
    fs::remove_dir_all(recorded.recordings().folder(SCENARIO)).unwrap();

    let problems = recorded.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].starts_with(&format!("{SCENARIO}: no recording")),
        "{problems:?}"
    );
}

#[test]
fn a_recording_without_its_scenario_is_a_problem() {
    let recorded = Recorded::new();
    fs::remove_file(recorded.scenario_file()).unwrap();

    let problems = recorded.problems();
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(
        problems[0].starts_with(&format!("{SCENARIO}: a recording without a scenario")),
        "{problems:?}"
    );
}

#[test]
fn record_requires_a_kafka_run_on_the_pinned_image() {
    let recorded = Recorded::new();
    let error = recorded.record_error("nisshi");
    assert!(error.contains("must identify a Kafka run"), "{error}");

    let broker = recorded.golden.root().join("kafka/broker.txt");
    fs::remove_file(&broker).unwrap();
    let error = recorded.record_error("kafka");
    assert!(error.contains("must identify a Kafka run"), "{error}");

    fs::write(&broker, "target kafka\nkafka-image apache/kafka:3.9.0\n").unwrap();
    let error = recorded.record_error("kafka");
    assert!(error.contains("apache/kafka:3.9.0"), "{error}");
}

#[test]
fn record_refuses_a_failed_run_or_one_without_a_status() {
    let recorded = Recorded::new();
    let status = recorded.golden.run_folder("kafka", "rust").join("status");
    fs::write(&status, "java 0\nrust 1\n").unwrap();
    let error = recorded.record_error("kafka");
    assert!(error.contains("failed (rust)"), "{error}");

    fs::write(&status, "java 0\n").unwrap();
    let error = recorded.record_error("kafka");
    assert!(error.contains("lacks the exit status of rust"), "{error}");
}

#[test]
fn a_later_failure_preserves_earlier_recordings() {
    let recorded = Recorded::new();
    let before = fs::read(recorded.recorded_file()).unwrap();
    let mut changed = source();
    changed.ci_run = "456".to_owned();
    let error = recorded
        .recordings()
        .record(
            &recorded.golden.root().join("kafka"),
            &[SCENARIO.to_owned(), "missing".to_owned()],
            &changed,
        )
        .unwrap_err();
    assert!(
        error.to_string().contains("missing: no scenario"),
        "{error}"
    );
    assert_eq!(before, fs::read(recorded.recorded_file()).unwrap());
}

#[test]
fn a_recording_cannot_omit_a_consumer() {
    let recorded = Recorded::new();
    fs::write(
        recorded
            .recordings()
            .folder(SCENARIO)
            .join("rust/consumers"),
        "m1\n",
    )
    .unwrap();
    let report = recorded.compare(&recorded.golden.events("nisshi", "rust"));
    assert!(!report.passed);
    let message = report.lines.join("\n");
    assert!(message.contains("Kafka consumers"), "{message}");
    assert!(!message.contains("expected-diffs.txt"), "{message}");
}

#[test]
fn record_refuses_a_run_whose_poll_did_not_hold() {
    let recorded = Recorded::new();
    let mut events = recorded.golden.events("kafka", "rust");
    let poll = events
        .iter_mut()
        .find(|event| event["event"] == "poll")
        .unwrap();
    poll["met"] = Value::Bool(false);
    recorded.golden.write_events("kafka", "rust", &events);

    let error = recorded.record_error("kafka");
    assert!(error.contains("a poll did not hold"), "{error}");
}

#[test]
fn record_refuses_a_run_of_another_scenario_text() {
    let recorded = Recorded::new();
    let mut text = fs::read_to_string(recorded.scenario_file()).unwrap();
    text.push_str("# edited after the run\n");
    fs::write(recorded.scenario_file(), text).unwrap();

    let error = recorded.record_error("kafka");
    assert!(
        error.contains("ran another version of the scenario"),
        "{error}"
    );
}

#[test]
fn a_run_that_matches_its_recording_passes() {
    let recorded = Recorded::new();
    let events = recorded.golden.events("nisshi", "rust");
    let report = recorded.compare(&events);
    assert!(report.passed, "{}", report.lines.join("\n"));
}

#[test]
fn a_run_with_another_outcome_fails() {
    let recorded = Recorded::new();
    let mut events = recorded.golden.events("nisshi", "rust");
    let revoked = events
        .iter()
        .position(|event| event["member"] == "m1" && event["event"] == "revoked")
        .unwrap();
    _ = events.remove(revoked);
    let report = recorded.compare(&events);
    let message = report.lines.join("\n");
    assert!(!report.passed, "{message}");
    let work = recorded.root.path().join("work");
    assert!(
        message.contains(&format!("Compared runs in {}", work.display())),
        "{message}"
    );
    for target in ["kafka", "nisshi"] {
        assert!(
            work.join(target)
                .join(SCENARIO)
                .join("rust/events.jsonl")
                .is_file()
        );
    }
    assert!(message.contains("expected-diffs.txt"), "{message}");
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.starts_with("  UNEXPECTED broker:rust:outcome:m1:")),
        "{message}"
    );
}

#[test]
fn a_run_with_a_changed_scenario_fails() {
    let recorded = Recorded::new();
    let events = recorded.golden.events("nisshi", "rust");
    assert!(recorded.compare(&events).passed);
    let mut text = fs::read_to_string(recorded.scenario_file()).unwrap();
    text.push_str("# edited\n");
    fs::write(recorded.scenario_file(), text).unwrap();

    let report = recorded.compare(&events);
    assert!(!report.passed);
    let message = report.lines.join("\n");
    assert!(message.contains("record it again"), "{message}");
    assert!(!message.contains("Compared runs"), "{message}");
    assert!(!message.contains("expected-diffs.txt"), "{message}");
    assert!(
        report.lines[0].starts_with(&format!(
            "{SCENARIO}: the scenario changed since its recording"
        )),
        "{message}"
    );
}

#[test]
fn a_run_whose_poll_did_not_hold_fails() {
    let recorded = Recorded::new();
    let mut events = recorded.golden.events("nisshi", "rust");
    let poll = events
        .iter_mut()
        .find(|event| event["member"] == "m1" && event["event"] == "poll")
        .unwrap();
    poll["met"] = Value::Bool(false);
    let report = recorded.compare(&events);
    assert!(!report.passed);
    let message = report.lines.join("\n");
    assert!(message.contains("Compared runs"), "{message}");
    assert!(!message.contains("expected-diffs.txt"), "{message}");
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.starts_with("  UNEXPECTED run:rust:m1:unmet")),
        "{message}"
    );
}

#[test]
fn in_process_lists_the_scenarios_that_nisshi_runs_with_the_rust_driver() {
    let scenarios = Recordings::new(&client_diff()).in_process().unwrap();
    assert!(scenarios.contains(&"static-restart".to_owned()));
    // `#! skip nisshi`, and `#! skip-run rust`.
    assert!(!scenarios.contains(&"read-committed".to_owned()));
    assert!(!scenarios.contains(&"seek-after-assign".to_owned()));
}

fn compare_cooperative(
    events: &[Value],
    refused_syncs: &[RefusedSync<'_>],
) -> nisshi_client_diff::Report {
    let recordings = Recordings::new(&client_diff());
    let run = recordings.folder("cooperative-join").join("rust");
    compare_cooperative_with_trace(
        events,
        refused_syncs,
        &run.join("trace-host.jsonl"),
        fs::read_to_string(run.join("suffix")).unwrap().trim(),
    )
}

fn compare_cooperative_with_trace(
    events: &[Value],
    refused_syncs: &[RefusedSync<'_>],
    trace: &Path,
    suffix: &str,
) -> nisshi_client_diff::Report {
    let recordings = Recordings::new(&client_diff());
    let work = tempfile::tempdir().unwrap();
    recordings
        .compare(
            "cooperative-join",
            &InProcessRun {
                events,
                trace,
                suffix,
                consumers: &["m1".into(), "m2".into(), "m3".into()],
                refused_syncs,
            },
            &work.path().join("work"),
        )
        .unwrap()
}

fn cooperative_events() -> Vec<Value> {
    let run = Recordings::new(&client_diff()).folder("cooperative-join");
    fs::read_to_string(run.join("rust/events.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

#[test]
fn a_cooperative_callback_can_follow_the_next_step_but_not_the_next_callback() {
    let mut events = cooperative_events();
    let assignment = events
        .iter()
        .position(|event| event["member"] == "m1" && event["label"] == "two")
        .unwrap();
    let callback = events[..assignment]
        .iter()
        .rposition(|event| event["member"] == "m1" && event["event"] == "assigned")
        .unwrap();
    let event = events.remove(callback);
    events.insert(assignment, event);
    let report = compare_cooperative(&events, &[]);
    assert!(report.passed, "{}", report.lines.join("\n"));

    let next_revoke = events
        .iter()
        .rposition(|event| event["member"] == "m1" && event["event"] == "revoked")
        .unwrap();
    events.swap(assignment, next_revoke);
    assert!(!compare_cooperative(&events, &[]).passed);
}

#[test]
fn a_refused_sync_excuses_only_its_own_empty_assignment() {
    let mut events = cooperative_events();
    // The follower m2 first joins in generation 2, with no partitions yet.
    let assignment = events
        .iter()
        .position(|event| event["member"] == "m2" && event["event"] == "assigned")
        .unwrap();
    let omitted = events.remove(assignment);
    assert_eq!(omitted["partitions"], serde_json::json!([]));
    assert!(!compare_cooperative(&events, &[]).passed);
    for (member, generation) in [("m1", 2), ("m2", 4)] {
        assert!(!compare_cooperative(&events, &[RefusedSync { member, generation }]).passed);
    }
    let refused = [RefusedSync {
        member: "m2",
        generation: 2,
    }];
    let report = compare_cooperative(&events, &refused);
    assert!(report.passed, "{}", report.lines.join("\n"));

    let another = events
        .iter()
        .position(|event| event["member"] == "m2" && event["event"] == "assigned")
        .unwrap();
    _ = events.remove(another);
    assert!(!compare_cooperative(&events, &refused).passed);
}

/// Records the syncs when m1 rejoins before m2 can revoke `t-5`.
fn six_generations(trace: &Path, m3_in_fifth: Option<&str>) {
    let mut lines = vec![json!({"format": 1, "recording": "six"})];
    for (generation, member, partitions) in [
        (1, "m1", Some("012345")),
        (2, "m1", Some("012")),
        (2, "m2", Some("")),
        (3, "m1", Some("012")),
        (3, "m2", Some("345")),
        (4, "m1", Some("01")),
        (4, "m2", None),
        (4, "m3", Some("")),
        (5, "m1", Some("01")),
        (5, "m2", Some("34")),
        (5, "m3", m3_in_fifth),
        (6, "m1", Some("01")),
        (6, "m2", Some("34")),
        (6, "m3", Some("25")),
    ] {
        let mut line = json!({
            "connection": 1, "client_id": member, "correlation_id": lines.len(),
            "time_us": lines.len(), "api_key": 14, "api_version": 5, "direction": "request",
            "body": {"SyncGroupRequest": {"generation_id": generation}},
        });
        lines.push(line.clone());
        line["direction"] = json!("response");
        line["body"] = if let Some(partitions) = partitions {
            // The proxy records `ConsumerProtocolAssignment` v3 as hex. The topic is `t-x`.
            let hex = if partitions.is_empty() {
                "000300000000ffffffff".to_owned()
            } else {
                let indexes = partitions
                    .chars()
                    .map(|index| format!("0000000{index}"))
                    .collect::<String>();
                format!(
                    "0003000000010003742d78{:08x}{indexes}ffffffff",
                    partitions.len()
                )
            };
            json!({"SyncGroupResponse": {"error_code": 0, "assignment": {"hex": hex}}})
        } else {
            json!({"SyncGroupResponse": {"error_code": 27}})
        };
        lines.push(line);
    }
    fs::write(
        trace,
        lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>(),
    )
    .unwrap();
}

fn remove_last_assignment(events: &mut Vec<Value>, member: &str) {
    let assignment = events
        .iter()
        .rposition(|event| event["member"] == member && event["event"] == "assigned")
        .unwrap();
    _ = events.remove(assignment);
}

#[test]
fn a_missed_revocation_splits_only_the_assignments_confirmed_by_the_trace() {
    let mut events = cooperative_events();
    let handoff = events
        .iter()
        .position(|event| {
            event["member"] == "m3"
                && event["event"] == "assigned"
                && event["partitions"] == json!(["t-2", "t-5"])
        })
        .unwrap();
    events[handoff]["partitions"] = json!(["t-2"]);
    events.insert(
        handoff + 1,
        json!({"member": "m3", "event": "assigned", "partitions": ["t-5"]}),
    );
    // m2 misses generation 4, so only m1 needs an extra empty callback.
    events.insert(
        handoff,
        json!({"member": "m1", "event": "assigned", "partitions": []}),
    );

    let work = tempfile::tempdir().unwrap();
    let trace = work.path().join("trace.jsonl");
    six_generations(&trace, Some("2"));
    let refused = [RefusedSync {
        member: "m2",
        generation: 4,
    }];
    let report = compare_cooperative_with_trace(&events, &refused, &trace, "x");
    assert!(report.passed, "{}", report.lines.join("\n"));
    assert!(!compare_cooperative(&events, &refused).passed);
    assert!(!compare_cooperative_with_trace(&events, &[], &trace, "x").passed);

    // A sixth generation alone cannot explain the split if m3 received both at once.
    six_generations(&trace, Some("25"));
    assert!(!compare_cooperative_with_trace(&events, &refused, &trace, "x").passed);
    six_generations(&trace, Some("2"));

    events.swap(handoff + 1, handoff + 2);
    assert!(!compare_cooperative_with_trace(&events, &refused, &trace, "x").passed);
    events.swap(handoff + 1, handoff + 2);
    events[handoff + 2]["partitions"] = json!(["t-2"]);
    assert!(!compare_cooperative_with_trace(&events, &refused, &trace, "x").passed);
    events[handoff + 2]["partitions"] = json!(["t-5"]);
    for member in ["m1", "m2"] {
        let mut missing = events.clone();
        remove_last_assignment(&mut missing, member);
        assert!(!compare_cooperative_with_trace(&missing, &refused, &trace, "x").passed);
    }

    let revoke = events
        .iter_mut()
        .find(|event| event["member"] == "m2" && event["event"] == "revoked")
        .unwrap();
    revoke["partitions"] = json!(["t-4"]);
    assert!(!compare_cooperative_with_trace(&events, &refused, &trace, "x").passed);
}

#[test]
fn a_second_refusal_delays_both_partitions_until_the_sixth_generation() {
    let mut events = cooperative_events();
    let handoff = events
        .iter()
        .rposition(|event| event["member"] == "m3" && event["event"] == "assigned")
        .unwrap();
    // Only m1 completes all six syncs. m2 and m3 each miss one callback.
    events.insert(
        handoff,
        json!({"member": "m1", "event": "assigned", "partitions": []}),
    );
    let refused = [
        RefusedSync {
            member: "m2",
            generation: 4,
        },
        RefusedSync {
            member: "m3",
            generation: 5,
        },
    ];
    let work = tempfile::tempdir().unwrap();
    let trace = work.path().join("trace.jsonl");
    six_generations(&trace, None);
    let report = compare_cooperative_with_trace(&events, &refused, &trace, "x");
    assert!(report.passed, "{}", report.lines.join("\n"));

    for incomplete in [&refused[..1], &refused[1..]] {
        assert!(!compare_cooperative_with_trace(&events, incomplete, &trace, "x").passed);
    }
    for member in ["m1", "m2", "m3"] {
        let mut missing = events.clone();
        remove_last_assignment(&mut missing, member);
        assert!(!compare_cooperative_with_trace(&missing, &refused, &trace, "x").passed);
    }
    let mut split = events.clone();
    split[handoff + 1]["partitions"] = json!(["t-2"]);
    split.insert(
        handoff + 2,
        json!({"member": "m3", "event": "assigned", "partitions": ["t-5"]}),
    );
    assert!(!compare_cooperative_with_trace(&split, &refused, &trace, "x").passed);

    six_generations(&trace, Some("2"));
    assert!(!compare_cooperative_with_trace(&events, &refused, &trace, "x").passed);
    assert!(!compare_cooperative_with_trace(&events, &refused[..1], &trace, "x").passed);
    assert!(!compare_cooperative(&events, &refused).passed);

    // A conflicting trace must still fail if both extra callbacks are missing.
    for member in ["m1", "m2"] {
        remove_last_assignment(&mut events, member);
    }
    assert!(!compare_cooperative_with_trace(&events, &refused, &trace, "x").passed);
}
