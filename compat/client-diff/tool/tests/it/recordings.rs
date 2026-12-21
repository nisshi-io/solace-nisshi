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

//! A recording that its proxy did not write: one that is missing, or empty.

use std::fs;

use crate::fixture::{GoldenCopy, SCENARIO};

/// Returns the problem lines of the report on the `nisshi` results of `copy`.
fn problems(copy: &GoldenCopy) -> Vec<String> {
    let report = copy.report("nisshi", true);
    assert!(!report.passed, "{:#?}", report.lines);
    report
        .lines
        .iter()
        .filter(|line| line.starts_with(&format!("{SCENARIO}: ")))
        .cloned()
        .collect()
}

#[test]
fn a_missing_recording_is_a_problem() {
    let copy = GoldenCopy::new();
    let path = copy.run_folder("nisshi", "rust").join("trace-host.jsonl");
    fs::remove_file(&path).unwrap();
    assert_eq!(
        problems(&copy),
        [format!(
            "{SCENARIO}: a recording or an output is missing or lacks a field: {}: no recording, \
             or one without its header line",
            path.display()
        )]
    );
}

#[test]
fn an_empty_recording_is_a_problem() {
    let copy = GoldenCopy::new();
    let path = copy.run_folder("nisshi", "java").join("trace-host.jsonl");
    fs::write(&path, "").unwrap();
    assert_eq!(
        problems(&copy),
        [format!(
            "{SCENARIO}: a recording or an output is missing or lacks a field: {}: no recording, \
             or one without its header line",
            path.display()
        )]
    );
}
