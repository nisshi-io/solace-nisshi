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

use nisshi_client_diff::recorded::{InProcessRun, Recordings, Source};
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
fn record_refuses_a_run_whose_poll_did_not_hold() {
    let recorded = Recorded::new();
    let mut events = recorded.golden.events("kafka", "rust");
    let poll = events
        .iter_mut()
        .find(|event| event["event"] == "poll")
        .unwrap();
    poll["met"] = Value::Bool(false);
    recorded.golden.write_events("kafka", "rust", &events);

    let error = recorded
        .recordings()
        .record(&recorded.golden.root().join("kafka"), &[], &source())
        .unwrap_err()
        .to_string();
    assert!(error.contains("a poll did not hold"), "{error}");
}

#[test]
fn record_refuses_a_run_of_another_scenario_text() {
    let recorded = Recorded::new();
    let mut text = fs::read_to_string(recorded.scenario_file()).unwrap();
    text.push_str("# edited after the run\n");
    fs::write(recorded.scenario_file(), text).unwrap();

    let error = recorded
        .recordings()
        .record(&recorded.golden.root().join("kafka"), &[], &source())
        .unwrap_err()
        .to_string();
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
