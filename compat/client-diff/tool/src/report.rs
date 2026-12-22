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

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};

use crate::{
    Drivers, Error,
    difference::Difference,
    expected::{ExpectedDifference, Findings, NEVER_EXPECTED},
    files, scenario,
};

/// The inputs of a [`Report`].
#[derive(Debug)]
pub struct ReportOptions {
    /// The results of one target, `kafka` or `nisshi`, that `client-diff run` wrote: one folder for
    /// each scenario, with one folder for each run, or a file `skipped` that cites the
    /// `FINDINGS.md` row for which `client-diff run` skipped the scenario.
    pub results: PathBuf,
    /// `expected-diffs.txt`: the differences that a row of `FINDINGS.md` explains.
    pub expected: PathBuf,
    /// `FINDINGS.md`.
    pub findings: PathBuf,
    /// `drivers.json`.
    pub drivers: PathBuf,
    /// The results of the same runs against Kafka, to compare each run against Nisshi with.
    pub baseline: Option<PathBuf>,
    /// Whether `client-diff run` ran every scenario, so that a line of `expected-diffs.txt` for this
    /// target that matched no difference is a problem, not a note.
    pub complete: bool,
}

/// The report of a comparison: a line for each scenario, run and difference, and whether the
/// comparison passed.
#[derive(Debug)]
pub struct Report {
    pub lines: Vec<String>,
    /// Whether every difference was expected, and the inputs had no problem.
    pub passed: bool,
}

impl Report {
    /// Compares the runs of each scenario in `options.results`, and reports every difference.
    ///
    /// A difference whose key matches a line of `expected-diffs.txt` is expected, and any
    /// other fails the comparison. A scenario whose runs can't be read, or whose recordings or
    /// outputs lack a field that the comparison reads, is a problem of the report, and fails it
    /// too. Returns an error only when `drivers.json`, `expected-diffs.txt`, `FINDINGS.md` or
    /// the results folder can't be read.
    pub fn build(options: &ReportOptions) -> Result<Self, Error> {
        let drivers = Drivers::read(&options.drivers)?;
        let findings = Findings::read(&options.findings)?;
        let (mut expected, mut problems) =
            ExpectedDifference::read_all(&options.expected, &findings)?;
        let target = options
            .results
            .file_name()
            .map(|name| name.to_string_lossy().into_owned())
            .unwrap_or_default();
        let baseline = options.baseline.as_deref();

        let mut lines = Vec::new();
        let mut unexpected = 0;
        let mut unbased_runs = 0;
        let mut unchecked_members = 0;
        let mut compared_runs = BTreeSet::new();
        let mut compared_scenarios = 0;
        let mut scenarios = BTreeSet::new();
        let mut runs_compared_with_kafka: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        if target == "nisshi" && baseline.is_none() {
            lines.push("no Kafka baseline: no run is compared with a run against Kafka".to_owned());
        }
        for scenario in files::sorted_names(&options.results)? {
            let folder = options.results.join(&scenario);
            if !folder.is_dir() {
                continue;
            }
            _ = scenarios.insert(scenario.clone());
            let skipped = folder.join("skipped");
            if skipped.exists() {
                let citation = files::read_text(&skipped)?.trim().to_owned();
                lines.push(format!("== {scenario}: skipped: {citation}"));
                if let Some(problem) = findings.problem_with(&citation) {
                    problems.push(format!(
                        "{scenario}: the skip cites a row that is wrong: {problem}"
                    ));
                }
                continue;
            }
            let comparison = match scenario::compare(
                &folder,
                baseline.map(|baseline| baseline.join(&scenario)).as_deref(),
                &drivers,
                None,
            ) {
                Ok(comparison) => comparison,
                Err(error) => {
                    let cause = match error {
                        Error::Format(_) => "a recording or an output is missing or lacks a field",
                        Error::Io { .. } | Error::Json { .. } => "a file of a run can't be read",
                    };
                    problems.push(format!("{scenario}: {cause}: {error}"));
                    continue;
                }
            };
            compared_scenarios += 1;
            lines.push(format!(
                "== {scenario}: {} differences",
                comparison.differences.len()
            ));
            for run in comparison.runs.values() {
                lines.push(format!("   run {}: {}", run.name, run.folder.display()));
            }
            compared_runs.extend(comparison.compared_with_java);
            // `client-diff run` writes RUN.skipped for a run that a `#! skip-run RUN | SECTION: ROW` skips.
            for name in files::sorted_names(&folder)? {
                let Some(run) = name.strip_suffix(".skipped") else {
                    continue;
                };
                let citation = files::read_text(&folder.join(&name))?.trim().to_owned();
                lines.push(format!("   run {run}: skipped: {citation}"));
                if let Some(problem) = findings.problem_with(&citation) {
                    problems.push(format!(
                        "{scenario}: the skip of {name} cites a row that is wrong: {problem}"
                    ));
                }
            }
            if baseline.is_some() {
                let compared: Vec<&str> = comparison
                    .kafka_compared
                    .iter()
                    .map(String::as_str)
                    .collect();
                let compared = if compared.is_empty() {
                    "none".to_owned()
                } else {
                    compared.join(", ")
                };
                lines.push(format!("   broker comparison of runs: {compared}"));
            }
            _ = runs_compared_with_kafka.insert(scenario.clone(), comparison.kafka_compared);
            unbased_runs += comparison.unbased.len();
            for reason in &comparison.unbased {
                lines.push(format!("  no Kafka baseline for {reason}"));
            }
            unchecked_members += comparison.unchecked_failures.len();
            for reason in &comparison.unchecked_failures {
                lines.push(format!("  failures not checked for {reason}"));
            }
            unexpected += Self::append_differences(
                &mut lines,
                &target,
                &scenario,
                &comparison.differences,
                &mut expected,
            );
        }

        for entry in &expected {
            if entry.used || !crate::glob::matches(&target, &entry.target) {
                continue;
            }
            // A `broker:` line can match a difference only if a run that its run's glob
            // matches was compared with its Kafka run in a scenario that the line's glob
            // matches, so it is stale only then, or if its glob matches no scenario of the
            // results. Any other line can match one only if its run was compared with the Java
            // run in some scenario.
            let run = drivers.run_of_key(&entry.key);
            let could_match = if entry.key.starts_with("broker:") {
                let mut named = scenarios
                    .iter()
                    .filter(|scenario| crate::glob::matches(scenario, &entry.scenario))
                    .peekable();
                named.peek().is_none()
                    || named.any(|scenario| {
                        runs_compared_with_kafka.get(scenario).is_some_and(|runs| {
                            runs.iter()
                                .any(|compared| crate::glob::matches(compared, run))
                        })
                    })
            } else {
                compared_runs.contains(run)
            };
            if !could_match {
                continue;
            }
            let note = format!(
                "expected-diffs.txt:{} matched no difference ({} {})",
                entry.line, entry.scenario, entry.key
            );
            if options.complete {
                problems.push(note);
            } else {
                lines.push(format!("note: {note}"));
            }
        }

        // A selection of runs without `java`, or with `java` alone, compares nothing in the
        // scenarios that ran, and would pass whatever the clients did.
        if compared_scenarios > 0 && compared_runs.is_empty() {
            problems.push(
                "no run was compared with the Java run: select `java` and another run".to_owned(),
            );
        }

        let mut notes = String::new();
        if unchecked_members > 0 {
            notes.push_str(&format!(
                ", {unchecked_members} mixed members whose failures were not checked"
            ));
        }
        if target == "nisshi" {
            match baseline {
                Some(_) => {
                    notes.push_str(&format!(", {unbased_runs} runs without a Kafka baseline"))
                }
                None => notes.push_str(", no Kafka baseline"),
            }
        }
        Ok(Self::finish(&target, lines, unexpected, problems, &notes))
    }

    /// Appends each difference to the report, marks the expectations it used and
    /// returns the number of unexpected differences.
    pub(crate) fn append_differences(
        lines: &mut Vec<String>,
        target: &str,
        scenario: &str,
        differences: &[Difference],
        expected: &mut [ExpectedDifference],
    ) -> usize {
        let mut unexpected = 0;
        for difference in differences {
            let key = &difference.key;
            let matched = if NEVER_EXPECTED.iter().any(|start| key.starts_with(start)) {
                None
            } else {
                expected
                    .iter_mut()
                    .find(|entry| entry.matches(target, scenario, key))
            };
            match matched {
                Some(entry) => {
                    entry.used = true;
                    lines.push(format!(
                        "  expected   {key}  [{}]\n    {}",
                        entry.citation, difference.detail
                    ));
                }
                None => {
                    unexpected += 1;
                    lines.push(format!("  UNEXPECTED {key}\n    {}", difference.detail));
                }
            }
        }
        unexpected
    }

    pub(crate) fn finish(
        name: &str,
        mut lines: Vec<String>,
        unexpected: usize,
        problems: Vec<String>,
        notes: &str,
    ) -> Self {
        let passed = unexpected == 0 && problems.is_empty();
        let last = format!(
            "{name}: {unexpected} unexpected differences, {} other problems{notes}",
            problems.len()
        );
        lines.extend(problems);
        lines.push(last);
        Self { lines, passed }
    }

    /// Writes the report to `report.txt` in `results`, a line for each of its lines.
    pub fn write(&self, results: &Path) -> Result<(), Error> {
        let path = results.join("report.txt");
        fs::write(&path, format!("{}\n", self.lines.join("\n")))
            .map_err(|source| Error::Io { path, source })
    }
}
