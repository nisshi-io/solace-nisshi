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
use serde_json::Value;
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
    assert!(report.lines.join("\n").contains("Kafka consumers"));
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
    assert!(!report.passed, "{}", report.lines.join("\n"));
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.starts_with("  UNEXPECTED broker:rust:outcome:m1:")),
        "{}",
        report.lines.join("\n")
    );
}

#[test]
fn a_run_with_a_changed_scenario_fails() {
    let recorded = Recorded::new();
    let mut text = fs::read_to_string(recorded.scenario_file()).unwrap();
    text.push_str("# edited\n");
    fs::write(recorded.scenario_file(), text).unwrap();

    let events = recorded.golden.events("nisshi", "rust");
    let report = recorded.compare(&events);
    assert!(!report.passed);
    assert!(
        report.lines[0].starts_with(&format!(
            "{SCENARIO}: the scenario changed since its recording"
        )),
        "{}",
        report.lines.join("\n")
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
    assert!(
        report
            .lines
            .iter()
            .any(|line| line.starts_with("  UNEXPECTED run:rust:m1:unmet")),
        "{}",
        report.lines.join("\n")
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
    let work = tempfile::tempdir().unwrap();
    recordings
        .compare(
            "cooperative-join",
            &InProcessRun {
                events,
                trace: &run.join("trace-host.jsonl"),
                suffix: fs::read_to_string(run.join("suffix")).unwrap().trim(),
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
