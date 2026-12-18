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

//! Regenerates `nisshi-sans-io/tests/it/assignor/java-assignments.txt` by running Apache
//! Kafka's client assignors, through `compat/client-diff/assignor/AssignorOracle.java`, on
//! `cases.txt` and on seeded random cases.

use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use crate::runner::{
    self, Error, docker, process,
    settings::{JAVA_IMAGE, Settings},
};

/// The time allowed for the oracle, which took about 10 s on a laptop.
const ORACLE_TIME: Duration = Duration::from_secs(600);

/// The number of lines at the end of the oracle's log that an error shows.
const LOG_LINES: usize = 20;

/// Runs the oracle in the Java image, and returns a line that names the file it wrote, with
/// its number of cases and of cases on which a Kafka assignor threw. The oracle's log, with
/// each case on which a Kafka assignor threw, goes to `assignor-oracle.log` in the work
/// folder.
pub(crate) async fn regenerate(settings: &Settings) -> Result<String, Error> {
    let output = output(settings);
    let part = partial_output(settings);
    let log = settings.work.join("assignor-oracle.log");
    let cases = settings.here.join("assignor/cases.txt");

    let root = settings.root.to_string_lossy().into_owned();
    let container = settings.container("oracle");
    // The oracle reads the cases on its standard input and writes the assignments on its
    // standard output, which this process connects to files, so the container mounts the
    // workspace read-only.
    let arguments = [
        "run".to_owned(),
        "--rm".to_owned(),
        "--init".to_owned(),
        "-i".to_owned(),
        "--name".to_owned(),
        container.clone(),
        "-v".to_owned(),
        format!("{root}:{root}:ro"),
        "-w".to_owned(),
        root,
        JAVA_IMAGE.to_owned(),
        "java".to_owned(),
        "-cp".to_owned(),
        settings.kafka_jars(),
        settings
            .here
            .join("assignor/AssignorOracle.java")
            .to_string_lossy()
            .into_owned(),
    ];
    let mut command = process::command("docker", &arguments);
    _ = command.stdin(fs::File::open(&cases).map_err(|source| Error::Io {
        path: cases.clone(),
        source,
    })?);
    let status = process::run_with_limit(command, ORACLE_TIME, &part, &log).await;
    // A `docker run` that ran out of time leaves its container running.
    match runner::first_error(status, docker::remove(&[&container]).await)? {
        0 => {}
        status => {
            let log_text = fs::read_to_string(&log).unwrap_or_default();
            let lines: Vec<&str> = log_text.lines().collect();
            return Err(Error::Run(format!(
                "AssignorOracle exited with {status}; the end of {}:\n{}",
                log.display(),
                lines[lines.len().saturating_sub(LOG_LINES)..].join("\n")
            )));
        }
    }
    fs::rename(&part, &output).map_err(|source| Error::Io {
        path: output.clone(),
        source,
    })?;
    summary(&output)
}

fn output(settings: &Settings) -> PathBuf {
    settings
        .root
        .join("nisshi-sans-io/tests/it/assignor/java-assignments.txt")
}

/// Returns the file that the oracle writes before the run renames it to the output, so that
/// a failed run leaves the output as it was.
fn partial_output(settings: &Settings) -> PathBuf {
    output(settings).with_extension("txt.part")
}

/// Removes the oracle's partial output of a run that failed or was stopped, which would
/// otherwise stay in the source tree.
pub(crate) fn remove_partial_output(settings: &Settings) {
    _ = fs::remove_file(partial_output(settings));
}

fn summary(output: &Path) -> Result<String, Error> {
    let text = fs::read_to_string(output).map_err(|source| Error::Io {
        path: output.to_owned(),
        source,
    })?;
    let cases = text
        .lines()
        .filter(|line| line.starts_with("case "))
        .count();
    let failed = text.lines().filter(|line| *line == "failed").count();
    Ok(format!(
        "wrote {} ({cases} cases, {failed} on which Kafka threw)",
        output.display()
    ))
}
