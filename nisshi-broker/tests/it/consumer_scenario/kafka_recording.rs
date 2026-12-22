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

//! Compares each in-process run of a scenario of `compat/client-diff/scenarios/` with the
//! scenario's Kafka 3.9.1 recording in `compat/client-diff/recordings/`, as the trace diff
//! compares a run against Nisshi with the same run against Kafka. A scenario whose text changed
//! since its recording fails its test, and so does a difference from Kafka that
//! `expected-diffs.txt` does not list for the `nisshi` target.

use std::{collections::BTreeSet, fs, path::Path};

use anyhow::{Context as _, Result, ensure};
use nisshi_broker::coordinator::group::Coordinator;
use nisshi_client_diff::recorded::{InProcessRun, Recordings};
use nisshi_storage::ArcDynStorage;

use super::{
    SCENARIO_LIMIT,
    harness::{Cluster, ScenarioRun},
    recording::Recording,
};

const CLIENT_DIFF: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../compat/client-diff");

/// Makes a test of each scenario that runs in process on `$coordinator`, and the test
/// `every_scenario_is_compared`, from one list.
///
/// Each entry names the test, the scenario and the function that runs it, which takes the
/// scenario's name and the coordinator's factory. A scenario without checks of its own runs
/// through [`run_and_compare`].
macro_rules! kafka_scenarios {
    ($coordinator:ident) => {
        $crate::consumer_scenario::kafka_recording::kafka_scenarios!(@tests $coordinator;
            assign_seek_pause = "assign-seek-pause"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            auto_commit = "auto-commit"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            commit_metadata = "commit-metadata"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            commit_restart = "commit-restart"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            cooperative_join = "cooperative-join" => $crate::consumer_scenario::cooperative_join,
            eager_takeover = "eager-takeover"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            max_poll_exceeded = "max-poll-exceeded"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            offset_reset = "offset-reset"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            seek_pause_resume = "seek-pause-resume"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
            static_restart = "static-restart" => $crate::consumer_scenario::static_restart,
            subscription_change = "subscription-change"
                => $crate::consumer_scenario::kafka_recording::run_and_compare,
        );
    };
    (@tests $coordinator:ident; $($test:ident = $name:literal => $run:path),* $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread")]
            async fn $test() -> anyhow::Result<()> {
                $run($name, super::coordinator::$coordinator()).await
            }
        )*

        #[test]
        fn every_scenario_is_compared() -> anyhow::Result<()> {
            $crate::consumer_scenario::kafka_recording::check_compared(&[$($name),*])
        }
    };
}

pub(crate) use kafka_scenarios;

/// Returns the text of the scenario `name` of `compat/client-diff/scenarios/`.
pub(crate) fn scenario_text(name: &str) -> Result<String> {
    let path = Path::new(CLIENT_DIFF)
        .join("scenarios")
        .join(format!("{name}.txt"));
    fs::read_to_string(&path).with_context(|| format!("reading {}", path.display()))
}

/// Runs the scenario `name` on a broker whose group coordinator `coordinator` builds, and
/// compares the run with the scenario's recording.
pub(crate) async fn run_and_compare<F, C>(name: &str, coordinator: F) -> Result<()>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(&scenario_text(name)?)?;
    scenario
        .finish_actors(&mut scenario.start(), SCENARIO_LIMIT)
        .await?;
    compare(name, &scenario, &mut cluster).await.map(drop)
}

/// Stops the proxy of `cluster`, compares the run of `scenario`, the scenario `name` that ran
/// to its end, with the scenario's recording, and returns the proxy's recording for the
/// caller's own checks.
///
/// The run's files go beside the test's log, in a folder whose name ends in `.run`, so that a
/// failed comparison keeps what it compared.
pub(crate) async fn compare(
    name: &str,
    scenario: &ScenarioRun,
    cluster: &mut Cluster,
) -> Result<Recording> {
    let recording = cluster.recording().await?;
    let trace = cluster.recording_path()?;
    let report = Recordings::new(Path::new(CLIENT_DIFF)).compare(
        name,
        &InProcessRun {
            events: &scenario.all_events(),
            trace,
            suffix: scenario.suffix(),
            consumers: &scenario.consumers(),
        },
        &trace.with_extension("run"),
    )?;
    ensure!(report.passed, "{}", report.lines.join("\n"));
    Ok(recording)
}

/// Fails unless `compared` names each scenario that runs in process exactly once, and no
/// other.
pub(crate) fn check_compared(compared: &[&str]) -> Result<()> {
    let names = compared.iter().copied().collect::<BTreeSet<_>>();
    ensure!(names.len() == compared.len(), "a scenario is named twice");
    let in_process = Recordings::new(Path::new(CLIENT_DIFF)).in_process()?;
    let in_process = in_process
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    let untested = in_process.difference(&names).collect::<Vec<_>>();
    let unknown = names.difference(&in_process).collect::<Vec<_>>();
    ensure!(
        untested.is_empty() && unknown.is_empty(),
        "kafka_scenarios! lacks {untested:?}, and names {unknown:?}, which no scenario of \
         compat/client-diff/scenarios/ that runs `rust` against Nisshi matches"
    );
    Ok(())
}
