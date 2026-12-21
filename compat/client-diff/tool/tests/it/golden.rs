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

//! Compares the report on `golden/` with the report that `diff.py`, the comparison's first
//! implementation, wrote on the same results. The golden reports differ from `diff.py`'s only
//! in the key of each `error` difference, which names the error's step and exception, and in
//! the line that lists the runs that the comparison compared with Kafka.
//!
//! `golden/` holds the `eager-takeover` scenario's eight runs against Kafka and against Nisshi,
//! with the lines of the producer and the response fields that the comparison does not read
//! left out. Its `expected-diffs.txt` is empty, so the report lists every difference, and the
//! test fails when a key or a detail changes.

use std::{
    fs,
    path::{MAIN_SEPARATOR, Path},
};

use nisshi_client_diff::{Report, ReportOptions};

fn report(target: &str, baseline: Option<&str>) -> String {
    let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/it/golden");
    let report = Report::build(&ReportOptions {
        results: golden.join(target),
        expected: golden.join("expected-diffs.txt"),
        findings: golden.join("FINDINGS.md"),
        drivers: golden.join("drivers.json"),
        baseline: baseline.map(|baseline| golden.join(baseline)),
        complete: false,
    })
    .unwrap();
    assert!(!report.passed);
    // The report names each run's folder, and diff.py ran in `golden/` with relative paths.
    // A folder's path has the platform's separators, which become `/` as in diff.py's report.
    // Only the lines that name a folder change, because other lines hold JSON with a `\`.
    let root = format!("{}{MAIN_SEPARATOR}", golden.display());
    let text = report.lines.join("\n") + "\n";
    text.split_inclusive('\n')
        .map(|line| {
            if line.contains(&root) {
                line.replace(&root, "").replace(MAIN_SEPARATOR, "/")
            } else {
                line.to_owned()
            }
        })
        .collect()
}

fn golden_report(name: &str) -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/it/golden")
        .join(name);
    fs::read_to_string(path).unwrap()
}

#[test]
fn kafka_report_matches_the_first_implementation() {
    assert_eq!(report("kafka", None), golden_report("kafka-report.txt"));
}

#[test]
fn nisshi_report_against_the_kafka_baseline_matches_the_first_implementation() {
    assert_eq!(
        report("nisshi", Some("kafka")),
        golden_report("nisshi-report.txt")
    );
}
