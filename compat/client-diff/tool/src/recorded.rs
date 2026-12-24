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

//! The checked-in Kafka recordings of the `rust` run of each scenario, in
//! `compat/client-diff/recordings/kafka-3.9.1/`, and the comparison of a run in another process,
//! such as `nisshi-broker`'s tests, with them.
//!
//! A recording is the `rust` run of a scenario against Kafka, as `client-diff run kafka` wrote
//! it, and a file `RECORDED` that names the SHA-256 of the scenario's text, the Kafka image, and
//! the CI run and head that recorded it. A scenario whose text no longer has that hash has no
//! current recording, and both [`Recordings::problems`] and [`Recordings::compare`] fail on it.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::{
    Drivers, Error, Report,
    expected::{ExpectedDifference, Findings},
    files,
    run::Run,
    runner::{
        scenario_file::ScenarioFile,
        settings::{KAFKA_IMAGE, KAFKA_VERSION},
    },
    scenario,
};

/// The run that a recording holds: `nisshi_client::Consumer`, the client that an in-process
/// run of `nisshi-broker` drives.
const RUN: &str = "rust";

/// The files of a run that a recording keeps. The others, such as the drivers' logs and the
/// barriers, are only for reading a failure.
const RUN_FILES: [&str; 6] = [
    "events.jsonl",
    "trace-host.jsonl",
    "trace-java.jsonl",
    "status",
    "suffix",
    "consumers",
];

/// The target whose lines of `expected-diffs.txt` apply to an in-process run, which is a run
/// against a Nisshi broker.
const TARGET: &str = "nisshi";

/// The CI run that recorded a run against Kafka, which `RECORDED` names.
#[derive(Clone, Debug)]
pub struct Source {
    /// The id of the GitHub Actions run, or `local`.
    pub ci_run: String,
    /// The commit that the run ran.
    pub head: String,
}

/// Identifies the follower and generation when the coordinator refuses a `SyncGroup`
/// with `REBALANCE_IN_PROGRESS` after another member starts to rejoin.
#[derive(Clone, Copy, Debug)]
pub struct RefusedSync<'a> {
    pub member: &'a str,
    pub generation: i64,
}

/// A run of a scenario in another process, to compare with the scenario's recording.
#[derive(Clone, Copy, Debug)]
pub struct InProcessRun<'a> {
    /// What the actors printed, each an object.
    pub events: &'a [Value],
    /// The recording of the proxy that the consumers connected through.
    pub trace: &'a Path,
    /// The suffix of the run's topic and group names.
    pub suffix: &'a str,
    /// The consumers of the scenario.
    pub consumers: &'a [String],
    /// Refusals verified against the join order in the proxy trace.
    pub refused_syncs: &'a [RefusedSync<'a>],
}

/// The scenarios and the recordings of one client diff folder, such as `compat/client-diff/`.
#[derive(Clone, Debug)]
pub struct Recordings {
    root: PathBuf,
}

impl Recordings {
    /// Returns the recordings of the client diff folder `root`, which holds `scenarios/`,
    /// `recordings/`, `drivers.json`, `expected-diffs.txt` and `FINDINGS.md`.
    pub fn new(root: &Path) -> Self {
        Self {
            root: root.to_owned(),
        }
    }

    /// Returns the folder of the recording of `scenario`.
    pub fn folder(&self, scenario: &str) -> PathBuf {
        self.recordings().join(scenario)
    }

    fn recordings(&self) -> PathBuf {
        self.root
            .join("recordings")
            .join(format!("kafka-{KAFKA_VERSION}"))
    }

    fn scenario_file(&self, scenario: &str) -> PathBuf {
        self.root.join("scenarios").join(format!("{scenario}.txt"))
    }

    /// Returns the name and the text of each scenario, in order of name.
    fn scenarios(&self) -> Result<BTreeMap<String, String>, Error> {
        let folder = self.root.join("scenarios");
        let mut scenarios = BTreeMap::new();
        for name in files::sorted_names(&folder)? {
            if let Some(scenario) = name.strip_suffix(".txt") {
                _ = scenarios.insert(scenario.to_owned(), files::read_text(&folder.join(&name))?);
            }
        }
        Ok(scenarios)
    }

    /// Returns the scenarios that a run in another process compares with their recordings: each
    /// one that runs `rust` against Nisshi.
    pub fn in_process(&self) -> Result<Vec<String>, Error> {
        Ok(self
            .scenarios()?
            .into_iter()
            .filter(|(_, text)| {
                let file = ScenarioFile::parse(text);
                file.skip_run(RUN).is_none() && file.skip(TARGET).is_none()
            })
            .map(|(name, _)| name)
            .collect())
    }

    /// Returns a problem for each scenario that runs `rust` and has no current recording, and
    /// for each recording without a scenario or of a scenario that does not run `rust`.
    pub fn problems(&self) -> Result<Vec<String>, Error> {
        let scenarios = self.scenarios()?;
        let mut problems = Vec::new();
        for (name, text) in &scenarios {
            let recorded = self.folder(name).is_dir();
            if ScenarioFile::parse(text).skip_run(RUN).is_some() {
                if recorded {
                    problems.push(format!(
                        "{name}: a recording of a scenario that skips the run {RUN}"
                    ));
                }
            } else if let Some(problem) = self.problem(name, text)? {
                problems.push(problem);
            }
        }
        let recordings = self.recordings();
        if recordings.is_dir() {
            for name in files::sorted_names(&recordings)? {
                if !scenarios.contains_key(&name) {
                    problems.push(format!(
                        "{name}: a recording without a scenario, in {}",
                        recordings.join(&name).display()
                    ));
                }
            }
        }
        Ok(problems)
    }

    /// Returns why the recording of `scenario`, whose text is `text`, is not current, or none
    /// when it is.
    fn problem(&self, scenario: &str, text: &str) -> Result<Option<String>, Error> {
        let folder = self.folder(scenario);
        let record_again = format!(
            "record it again with `just compat-client-diff-record {scenario}` or use \
             `client-diff record` on the CI artifact (compat/client-diff/README.md, Recordings)"
        );
        if !folder.join(RUN).is_dir() {
            return Ok(Some(format!(
                "{scenario}: no recording in {}; {record_again}",
                folder.display()
            )));
        }
        let recorded = Recorded::read(&folder.join("RECORDED"))?;
        let Some(hash) = recorded.get("scenario-sha256") else {
            return Ok(Some(format!(
                "{scenario}: RECORDED has no scenario-sha256, in {}; {record_again}",
                folder.display()
            )));
        };
        if hash != sha256(text) {
            return Ok(Some(format!(
                "{scenario}: the scenario changed since its recording, in {}; {record_again}",
                folder.display()
            )));
        }
        let image = recorded.get("kafka-image").unwrap_or("no image");
        if image != KAFKA_IMAGE {
            return Ok(Some(format!(
                "{scenario}: recorded on {image}, not on {KAFKA_IMAGE}; {record_again}"
            )));
        }
        Ok(None)
    }

    /// Records successful `rust` runs from the pinned Kafka image. With no names, records
    /// all available scenarios and reports which ones have no run.
    ///
    /// Checks the whole selection before replacing any recording.
    pub fn record(
        &self,
        results: &Path,
        scenarios: &[String],
        source: &Source,
    ) -> Result<Vec<String>, Error> {
        let broker = Recorded::read(&results.join("broker.txt"))?;
        if broker.get("target") != Some("kafka") {
            return Err(Error::Format(format!(
                "{}: broker.txt must identify a Kafka run. Run `client-diff run kafka` again",
                results.display()
            )));
        }
        let image = broker.get("kafka-image").unwrap_or("no image");
        if image != KAFKA_IMAGE {
            return Err(Error::Format(format!(
                "{}: broker.txt lists {image}, expected {KAFKA_IMAGE}",
                results.display()
            )));
        }
        let texts = self.scenarios()?;
        let mut names = scenarios.to_vec();
        if names.is_empty() {
            for (name, text) in &texts {
                if ScenarioFile::parse(text).skip_run(RUN).is_some() {
                    continue;
                }
                if results.join(name).join(RUN).is_dir() {
                    names.push(name.clone());
                } else {
                    eprintln!("skipped {name}: no {RUN} run in {}", results.display());
                }
            }
        }
        if names.is_empty() {
            return Err(Error::Format(format!(
                "{}: no run {RUN} of a scenario to record",
                results.display()
            )));
        }
        for name in &names {
            let text = texts
                .get(name)
                .ok_or_else(|| Error::Format(format!("{name}: no scenario")))?;
            let folder = results.join(name);
            if files::read_text(&folder.join("scenario.txt"))? != *text {
                return Err(Error::Format(format!(
                    "{name}: {} ran another version of the scenario",
                    folder.display()
                )));
            }
            let run = folder.join(RUN);
            let scenario = ScenarioFile::parse(text);
            if scenario.skip_run(RUN).is_some() {
                return Err(Error::Format(format!("{name}: scenario skips {RUN}")));
            }
            check_recordable(name, &run, &scenario.consumers)?;
        }

        for name in &names {
            let run = results.join(name).join(RUN);
            let target = self.folder(name);
            remove_folder(&target)?;
            create_folder(&target.join(RUN))?;
            for file in RUN_FILES {
                copy(&run.join(file), &target.join(RUN).join(file))?;
            }
            write(
                &target.join("RECORDED"),
                &format!(
                    "scenario-sha256 {}\nkafka-image {image}\nci-run {}\nhead {}\n",
                    sha256(&texts[name]),
                    source.ci_run,
                    source.head
                ),
            )?;
        }
        Ok(names)
    }

    /// Compares `run`, a run of `scenario` against Nisshi in another process, with the
    /// scenario's recording, as `client-diff diff` compares a run against Nisshi with the same
    /// run against Kafka. If the recording is current, empties `work` and writes both runs
    /// there. Otherwise leaves `work` untouched.
    ///
    /// The report fails when the recording is not current, when the run has no Kafka run to
    /// compare with, and for each difference that no line of `expected-diffs.txt` for the
    /// `nisshi` target accepts. A line that matches nothing is not a problem here: one
    /// scenario's comparison can't tell whether another scenario needs it.
    pub fn compare(
        &self,
        scenario: &str,
        run: &InProcessRun<'_>,
        work: &Path,
    ) -> Result<Report, Error> {
        let text = files::read_text(&self.scenario_file(scenario))?;
        if let Some(problem) = self.problem(scenario, &text)? {
            return Ok(Report {
                lines: vec![problem],
                passed: false,
            });
        }

        remove_folder(work)?;
        let nisshi = work.join(TARGET).join(scenario);
        let kafka = work.join("kafka").join(scenario);
        // The recording is current, so its run ran this text.
        for folder in [&nisshi, &kafka] {
            create_folder(&folder.join(RUN))?;
            write(&folder.join("scenario.txt"), &text)?;
        }
        for file in RUN_FILES {
            copy(
                &self.folder(scenario).join(RUN).join(file),
                &kafka.join(RUN).join(file),
            )?;
        }
        run.write(&nisshi.join(RUN))?;

        let drivers = Drivers::read(&self.root.join("drivers.json"))?;
        let findings = Findings::read(&self.root.join("FINDINGS.md"))?;
        let (mut expected, mut problems) =
            ExpectedDifference::read_all(&self.root.join("expected-diffs.txt"), &findings)?;
        let members = files::read_text(&kafka.join(RUN).join("consumers"))?;
        if members.split_whitespace().ne(run.consumers.iter()) {
            problems.push(format!(
                "{scenario}: Kafka consumers {:?} differ from the run's {:?}",
                members.trim(),
                run.consumers
            ));
        }
        let cooperative = (scenario == "cooperative-join").then_some(run.refused_syncs);
        let comparison = scenario::compare(&nisshi, Some(&kafka), &drivers, cooperative)?;

        let mut lines = vec![format!(
            "== {scenario}: {} differences",
            comparison.differences.len()
        )];
        for reason in &comparison.unbased {
            problems.push(format!("no Kafka baseline for {reason}"));
        }
        if !comparison.kafka_compared.contains(RUN) {
            problems.push(format!("the run {RUN} was not compared with its recording"));
        }
        let unexpected = Report::append_differences(
            &mut lines,
            TARGET,
            scenario,
            &comparison.differences,
            &mut expected,
        );
        let mut report = Report::finish(scenario, lines, unexpected, problems, "");
        if !report.passed {
            report
                .lines
                .push(format!("Compared runs in {}", work.display()));
            report.lines.push(format!(
                "Kafka recording in {}",
                self.folder(scenario).display()
            ));
        }
        if unexpected > 0
            && comparison
                .differences
                .iter()
                .all(|difference| ExpectedDifference::allows_key(&difference.key))
        {
            report.lines.push(
                "Fix unexpected differences or list them in expected-diffs.txt with a row in \
                 FINDINGS.md."
                    .to_owned(),
            );
        }
        Ok(report)
    }
}

impl InProcessRun<'_> {
    /// Writes the run into `folder` as `client-diff run` writes a run of `rust`.
    fn write(&self, folder: &Path) -> Result<(), Error> {
        let events: String = self
            .events
            .iter()
            .map(|event| format!("{event}\n"))
            .collect();
        write(&folder.join("events.jsonl"), &events)?;
        copy(self.trace, &folder.join("trace-host.jsonl"))?;
        // A run in another process has no container side: its producer writes to the broker
        // directly. The comparison reads both recordings, and a recording without its header
        // line is one that its proxy did not write.
        write(
            &folder.join("trace-java.jsonl"),
            "{\"format\":1,\"recording\":\"no-container-side\"}\n",
        )?;
        // The caller compares only a run whose actors all ended without a failure.
        write(&folder.join("status"), &format!("{RUN} 0\n"))?;
        write(&folder.join("suffix"), &format!("{}\n", self.suffix))?;
        write(
            &folder.join("consumers"),
            &format!("{}\n", self.consumers.join(" ")),
        )
    }
}

/// The `KEY VALUE` lines of `broker.txt` or `RECORDED`.
struct Recorded(BTreeMap<String, String>);

impl Recorded {
    /// Reads `path`. A missing file holds no key.
    fn read(path: &Path) -> Result<Self, Error> {
        Ok(Self(
            files::read_lines(path)?
                .iter()
                .filter_map(|line| line.split_once(' '))
                .map(|(key, value)| (key.to_owned(), value.trim().to_owned()))
                .collect(),
        ))
    }

    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }
}

/// Fails unless the run in `run` of `scenario` finished, its drivers exited with 0, and each
/// of its polls held.
fn check_recordable(scenario: &str, run: &Path, consumers: &[String]) -> Result<(), Error> {
    let missing = Run::missing_statuses(run, &[RUN])?;
    if !missing.is_empty() {
        return Err(Error::Format(format!(
            "{scenario}: {} lacks the exit status of {}",
            run.display(),
            missing.join(", ")
        )));
    }
    let failed = Run::failed_drivers(run)?;
    if !failed.is_empty() {
        let failed: Vec<&str> = failed.iter().map(|failed| failed.driver.as_str()).collect();
        return Err(Error::Format(format!(
            "{scenario}: {} failed ({})",
            run.display(),
            failed.join(", ")
        )));
    }
    let recorded = Run::read(run)?;
    if recorded.members != consumers {
        return Err(Error::Format(format!(
            "{scenario}: consumers {:?}, expected {consumers:?}",
            recorded.members
        )));
    }
    if !run.join("events.jsonl").is_file() {
        return Err(Error::Format(format!("{scenario}: missing events.jsonl")));
    }
    if recorded.unmet_polls().next().is_some() {
        return Err(Error::Format(format!(
            "{scenario}: a poll did not hold in {}",
            run.display()
        )));
    }
    Ok(())
}

fn sha256(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn io_error(path: &Path) -> impl FnOnce(io::Error) -> Error + '_ {
    move |source| Error::Io {
        path: path.to_owned(),
        source,
    }
}

fn remove_folder(path: &Path) -> Result<(), Error> {
    match fs::remove_dir_all(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(io_error(path)(error)),
        _ => Ok(()),
    }
}

fn create_folder(path: &Path) -> Result<(), Error> {
    fs::create_dir_all(path).map_err(io_error(path))
}

fn copy(from: &Path, to: &Path) -> Result<(), Error> {
    fs::copy(from, to).map(drop).map_err(io_error(from))
}

fn write(path: &Path, text: &str) -> Result<(), Error> {
    fs::write(path, text).map_err(io_error(path))
}
