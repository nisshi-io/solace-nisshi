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

//! The runs against Nisshi that the report compares with the same runs against Kafka, and why
//! it compares no other run.

use std::fs;

use serde_json::json;

use crate::fixture::{GoldenCopy, SCENARIO};

/// Returns the lines of the report on the results against Nisshi, with the results against
/// Kafka as the baseline.
fn report_lines(golden: &GoldenCopy) -> Vec<String> {
    golden.report("nisshi", true).lines
}

/// Asserts that the report says that it compared none of the four runs that are not mixed,
/// and why it did not compare the Java run.
fn assert_no_run_is_compared(lines: &[String], java_reason: &str) {
    assert!(
        lines.contains(&"   broker comparison of runs: none".to_owned()),
        "{lines:#?}"
    );
    assert!(
        lines.contains(&format!("  no Kafka baseline for java: {java_reason}")),
        "{lines:#?}"
    );
    assert!(
        lines
            .last()
            .unwrap()
            .ends_with(", 4 runs without a Kafka baseline"),
        "{lines:#?}"
    );
}

#[test]
fn each_run_that_is_not_mixed_is_compared_with_a_complete_baseline() {
    let lines = report_lines(&GoldenCopy::new());
    assert!(
        lines.contains(
            &"   broker comparison of runs: java, librdkafka, nisshi-rdkafka, rust".to_owned()
        ),
        "{lines:#?}"
    );
    assert!(
        lines
            .last()
            .unwrap()
            .ends_with(", 0 runs without a Kafka baseline"),
        "{lines:#?}"
    );
}

#[test]
fn a_baseline_that_skipped_the_scenario_is_named() {
    let golden = GoldenCopy::new();
    fs::write(
        golden.root().join("kafka").join(SCENARIO).join("skipped"),
        "Broker: a row\n",
    )
    .unwrap();
    assert_no_run_is_compared(
        &report_lines(&golden),
        "the Kafka results skipped the scenario: Broker: a row",
    );
}

#[test]
fn a_baseline_of_another_version_of_the_scenario_is_named() {
    let golden = GoldenCopy::new();
    let scenario = golden
        .root()
        .join("kafka")
        .join(SCENARIO)
        .join("scenario.txt");
    let text = fs::read_to_string(&scenario).unwrap();
    fs::write(&scenario, format!("{text}m1 poll ms=100\n")).unwrap();
    assert_no_run_is_compared(
        &report_lines(&golden),
        &format!(
            "the Kafka results ran another version of the scenario, see {}",
            scenario.display()
        ),
    );
}

#[test]
fn a_baseline_run_with_an_unmet_poll_is_named() {
    let golden = GoldenCopy::new();
    let mut events = golden.events("kafka", "java");
    for event in &mut events {
        if event["event"] == "poll" {
            event["met"] = json!(false);
        }
    }
    golden.write_events("kafka", "java", &events);
    let lines = report_lines(&golden);
    assert!(
        lines.contains(&format!(
            "  no Kafka baseline for java: a poll of the Kafka run did not hold, see {}",
            golden.run_folder("kafka", "java").display()
        )),
        "{lines:#?}"
    );
    assert!(
        lines
            .contains(&"   broker comparison of runs: librdkafka, nisshi-rdkafka, rust".to_owned()),
        "{lines:#?}"
    );
}

#[test]
fn a_baseline_run_without_the_exit_status_of_its_driver_is_named() {
    let golden = GoldenCopy::new();
    let folder = golden.run_folder("kafka", "java");
    fs::remove_file(folder.join("status")).unwrap();
    let lines = report_lines(&golden);
    assert!(
        lines.contains(&format!(
            "  no Kafka baseline for java: the Kafka run lacks the exit status of java, see {}",
            folder.display()
        )),
        "{lines:#?}"
    );
    assert!(
        lines
            .contains(&"   broker comparison of runs: librdkafka, nisshi-rdkafka, rust".to_owned()),
        "{lines:#?}"
    );
}
