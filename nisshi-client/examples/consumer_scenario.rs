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

//! Runs the consumers of a client-diff scenario with [`nisshi_client::Consumer`], and prints
//! what each one sees as JSON lines, as `compat/client-diff/driver/ScenarioDriver.java` does
//! with Kafka's Java consumer.
//!
//! Usage: `consumer_scenario SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...`
//!
//! `compat/client-diff/README.md` describes the scenario format and the output.

use std::{env, fs, path::PathBuf, process::ExitCode, sync::Arc};

use anyhow::{Context as _, Result, bail};
use nisshi_client_scenario::{FileBarriers, Run, StdoutEvents, run_actors};

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let arguments = env::args().collect::<Vec<_>>();
    let [_, scenario, bootstrap, suffix, barriers, members @ ..] = arguments.as_slice() else {
        bail!("usage: consumer_scenario SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...");
    };

    let run = Arc::new(Run::parse(
        &fs::read_to_string(scenario).with_context(|| format!("reading {scenario}"))?,
        bootstrap.clone(),
        suffix.clone(),
        Arc::new(FileBarriers::new(PathBuf::from(barriers))),
        Arc::new(StdoutEvents),
    )?);

    let failures = run_actors(run, members, None).await?;
    for failure in &failures {
        eprintln!("consumer_scenario: {failure:#}");
    }

    Ok(if failures.is_empty() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
