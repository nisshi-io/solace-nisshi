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

//! A copy of `golden/`, whose runs of `eager-takeover` a test edits before it compares them.

use std::{
    fs,
    path::{Path, PathBuf},
};

use nisshi_client_diff::{Report, ReportOptions};
use serde_json::Value;
use tempfile::TempDir;

/// The only scenario of `golden/`.
pub(crate) const SCENARIO: &str = "eager-takeover";

/// A temporary copy of `golden/`, with its `drivers.json`, `FINDINGS.md`, its empty
/// `expected-diffs.txt`, and the results of `eager-takeover` against `kafka` and `nisshi`.
pub(crate) struct GoldenCopy {
    folder: TempDir,
}

impl GoldenCopy {
    pub(crate) fn new() -> Self {
        let golden = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/it/golden");
        let copy = Self {
            folder: tempfile::tempdir().unwrap(),
        };
        copy_folder(&golden, copy.root());
        copy
    }

    pub(crate) fn root(&self) -> &Path {
        self.folder.path()
    }

    /// Returns the folder of `run` of `eager-takeover` against `target`.
    pub(crate) fn run_folder(&self, target: &str, run: &str) -> PathBuf {
        self.root().join(target).join(SCENARIO).join(run)
    }

    /// Returns what the actors of `run` against `target` printed.
    pub(crate) fn events(&self, target: &str, run: &str) -> Vec<Value> {
        fs::read_to_string(self.run_folder(target, run).join("events.jsonl"))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// Replaces what the actors of `run` against `target` printed.
    pub(crate) fn write_events(&self, target: &str, run: &str, events: &[Value]) {
        let text: String = events.iter().map(|event| format!("{event}\n")).collect();
        fs::write(self.run_folder(target, run).join("events.jsonl"), text).unwrap();
    }

    /// Returns the report on the results against `target`, with the results against Kafka as
    /// the baseline when `with_baseline` holds.
    pub(crate) fn report(&self, target: &str, with_baseline: bool) -> Report {
        Report::build(&ReportOptions {
            results: self.root().join(target),
            expected: self.root().join("expected-diffs.txt"),
            findings: self.root().join("FINDINGS.md"),
            drivers: self.root().join("drivers.json"),
            baseline: with_baseline.then(|| self.root().join("kafka")),
            complete: false,
        })
        .unwrap()
    }

    /// Returns the key of each difference that the report on `target` finds, expected or
    /// not, in the order of the report.
    pub(crate) fn keys(&self, target: &str, with_baseline: bool) -> Vec<String> {
        self.keys_after(target, with_baseline, &["  UNEXPECTED ", "  expected   "])
    }

    /// Returns the key of each difference that the report on `target` finds and that no line
    /// of `expected-diffs.txt` accepts, in the order of the report.
    pub(crate) fn unexpected_keys(&self, target: &str, with_baseline: bool) -> Vec<String> {
        self.keys_after(target, with_baseline, &["  UNEXPECTED "])
    }

    /// Returns the key of each line of the report that starts with one of `starts`.
    fn keys_after(&self, target: &str, with_baseline: bool, starts: &[&str]) -> Vec<String> {
        self.report(target, with_baseline)
            .lines
            .iter()
            .filter_map(|line| starts.iter().find_map(|start| line.strip_prefix(start)))
            .map(|line| {
                // An expected difference's key is followed by the line's citation.
                let first = line.lines().next().unwrap_or_default();
                first.split("  [").next().unwrap_or(first).to_owned()
            })
            .collect()
    }
}

/// Returns each key of `after` that `before` lacks, counting a repeated key once for each
/// time that it repeats.
pub(crate) fn added_keys(before: &[String], after: &[String]) -> Vec<String> {
    let mut remaining = before.to_vec();
    let mut added = Vec::new();
    for key in after {
        match remaining.iter().position(|known| known == key) {
            Some(index) => _ = remaining.remove(index),
            None => added.push(key.clone()),
        }
    }
    added
}

fn copy_folder(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            _ = fs::copy(entry.path(), target).unwrap();
        }
    }
}
