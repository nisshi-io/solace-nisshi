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

//! How a line of `expected-diffs.txt` accepts an error that a client prints: one error, at one
//! step, of one exception.

use std::fs;

use serde_json::{Value, json};

use crate::fixture::{GoldenCopy, added_keys};

const ERROR_KEY: &str =
    "librdkafka:outcome:m1:events:only-librdkafka:error:enforce-rebalance:Unsupported";

/// Returns a copy of `golden/` whose `expected-diffs.txt` accepts the error that m1 of the
/// `librdkafka` run against Kafka prints at `enforce-rebalance`.
fn golden_with_rule() -> GoldenCopy {
    let golden = GoldenCopy::new();
    fs::write(
        golden.root().join("FINDINGS.md"),
        "# Findings\n\n## librdkafka\n\n| Finding | Classification |\n| --- | --- |\n\
         | librdkafka has no `enforceRebalance` | Missing |\n",
    )
    .unwrap();
    fs::write(
        golden.root().join("expected-diffs.txt"),
        format!("kafka eager-takeover {ERROR_KEY} | librdkafka: librdkafka has no\n"),
    )
    .unwrap();
    golden
}

/// Inserts `error`, printed by m1, after m1's error of the `librdkafka` run against Kafka.
fn add_error_after_the_first(golden: &GoldenCopy, error: Value) {
    let mut events = golden.events("kafka", "librdkafka");
    let first = events
        .iter()
        .position(|event| event["member"] == "m1" && event["event"] == "error")
        .unwrap();
    events.insert(first + 1, error);
    golden.write_events("kafka", "librdkafka", &events);
}

/// Returns each unexpected key of the `librdkafka` run's comparison with the Java run that
/// `before` lacks.
///
/// The `librdkafka` run is also the run that the comparison compares each librdkafka member of
/// a mixed run with, so an edit of its errors adds a `mixed:` key, which these keys leave out.
fn added_outcome_keys(golden: &GoldenCopy, before: &[String]) -> Vec<String> {
    added_keys(before, &golden.unexpected_keys("kafka", false))
        .into_iter()
        .filter(|key| key.starts_with("librdkafka:outcome:"))
        .collect()
}

#[test]
fn the_expected_error_is_accepted() {
    let golden = golden_with_rule();
    assert!(golden.keys("kafka", false).contains(&ERROR_KEY.to_owned()));
    assert!(
        !golden
            .unexpected_keys("kafka", false)
            .contains(&ERROR_KEY.to_owned())
    );
}

#[test]
fn a_second_error_is_unexpected() {
    let golden = golden_with_rule();
    let before = golden.unexpected_keys("kafka", false);
    add_error_after_the_first(
        &golden,
        json!({"member": "m1", "event": "error", "step": "enforce-rebalance",
               "error": "Unsupported"}),
    );
    assert_eq!(
        added_outcome_keys(&golden, &before),
        [format!("{ERROR_KEY}:2")]
    );
}

#[test]
fn an_error_at_another_step_is_unexpected() {
    let golden = golden_with_rule();
    let before = golden.unexpected_keys("kafka", false);
    add_error_after_the_first(
        &golden,
        json!({"member": "m1", "event": "error", "step": "barrier",
               "error": "TimeoutException"}),
    );
    assert_eq!(
        added_outcome_keys(&golden, &before),
        ["librdkafka:outcome:m1:events:only-librdkafka:error:barrier:TimeoutException"]
    );
}

#[test]
fn another_exception_is_unexpected() {
    let golden = golden_with_rule();
    let before = golden.unexpected_keys("kafka", false);
    let mut events = golden.events("kafka", "librdkafka");
    for event in &mut events {
        if event["member"] == "m1" && event["event"] == "error" {
            event["error"] = json!("KafkaException");
        }
    }
    golden.write_events("kafka", "librdkafka", &events);
    assert_eq!(
        added_outcome_keys(&golden, &before),
        ["librdkafka:outcome:m1:events:only-librdkafka:error:enforce-rebalance:KafkaException"]
    );
}
