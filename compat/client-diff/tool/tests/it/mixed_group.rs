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

//! The checks of a mixed group: its labelled assignments against the Java run, and the
//! failures of each member against the unmixed run of the member's own driver.

use serde_json::json;

use crate::fixture::{GoldenCopy, added_keys};

#[test]
fn a_mixed_run_without_a_label_of_the_java_run_differs() {
    let golden = GoldenCopy::new();
    let before = golden.keys("kafka", false);
    // In `mixed`, the Java member m1 prints the only assignment labelled `alone`.
    let events: Vec<_> = golden
        .events("kafka", "mixed")
        .into_iter()
        .filter(|event| event["label"] != "alone")
        .collect();
    golden.write_events("kafka", "mixed", &events);
    assert_eq!(
        added_keys(&before, &golden.keys("kafka", false)),
        ["mixed:mixed:assignment:alone"]
    );
}

#[test]
fn a_label_that_another_member_prints_differs() {
    let golden = GoldenCopy::new();
    let before = golden.keys("kafka", false);
    let mut events = golden.events("kafka", "mixed");
    for event in &mut events {
        if event["label"] == "alone" {
            event["member"] = json!("m2");
        }
    }
    golden.write_events("kafka", "mixed", &events);
    assert_eq!(
        added_keys(&before, &golden.keys("kafka", false)),
        ["mixed:mixed:assignment:alone"]
    );
}

#[test]
fn a_mixed_member_whose_final_commit_fails_differs() {
    let golden = GoldenCopy::new();
    let before = golden.keys("kafka", false);
    let mut events = golden.events("kafka", "mixed");
    let last_commit = events
        .iter()
        .rposition(|event| event["member"] == "m1" && event["event"] == "commit")
        .unwrap();
    // m1 still consumes every record once, so only the failed commit differs.
    events[last_commit] = json!({"member": "m1", "event": "error", "step": "commit-sync",
                                 "error": "TimeoutException"});
    golden.write_events("kafka", "mixed", &events);
    assert_eq!(
        added_keys(&before, &golden.keys("kafka", false)),
        ["mixed:mixed:failures:m1"]
    );
}

#[test]
fn a_mixed_member_whose_asynchronous_commit_reports_an_error_differs() {
    let golden = GoldenCopy::new();
    let before = golden.keys("kafka", false);
    let mut events = golden.events("kafka", "mixed");
    let last_commit = events
        .iter()
        .rposition(|event| event["member"] == "m1" && event["event"] == "commit")
        .unwrap();
    // A failed commit callback prints a `commit` event whose `error` is set.
    events[last_commit]["mode"] = json!("async");
    events[last_commit]["error"] = json!("TimeoutException");
    golden.write_events("kafka", "mixed", &events);
    assert_eq!(
        added_keys(&before, &golden.keys("kafka", false)),
        ["mixed:mixed:failures:m1"]
    );
}

#[test]
fn a_mixed_member_may_fail_as_its_driver_does_alone() {
    let golden = GoldenCopy::new();
    // In `mixed-librdkafka-swapped`, m1 is a librdkafka member, and it fails
    // `enforce-rebalance` as m1 does in the `librdkafka` run, which the Java run does not.
    assert!(
        golden
            .events("kafka", "mixed-librdkafka-swapped")
            .iter()
            .any(|event| event["member"] == "m1" && event["step"] == "enforce-rebalance")
    );
    for target in ["kafka", "nisshi"] {
        let keys = golden.keys(target, false);
        assert!(
            !keys.iter().any(|key| key.contains(":failures:")),
            "{target}: {keys:?}"
        );
    }
}

#[test]
fn a_mixed_member_without_an_unmixed_run_of_its_driver_is_reported_unchecked() {
    let golden = GoldenCopy::new();
    std::fs::remove_dir_all(golden.run_folder("kafka", "librdkafka")).unwrap();
    let report = golden.report("kafka", false);
    let unchecked: Vec<&String> = report
        .lines
        .iter()
        .filter(|line| line.starts_with("  failures not checked for "))
        .collect();
    // In each of the two librdkafka mixes, one of the two members is librdkafka's.
    assert_eq!(
        unchecked,
        [
            "  failures not checked for mixed-librdkafka member m2: no unmixed run of librdkafka",
            "  failures not checked for mixed-librdkafka-swapped member m1: no unmixed run of \
             librdkafka",
        ]
    );
    assert!(
        report
            .lines
            .last()
            .unwrap()
            .ends_with(", 2 mixed members whose failures were not checked"),
        "{:?}",
        report.lines.last()
    );
}
