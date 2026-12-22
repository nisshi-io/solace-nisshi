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

//! Compares consumer events and records with the scenario's Kafka 3.9.1 recording.
//! The comparison excludes request and response traces. A scenario whose text changed
//! since its recording fails its test, and so does a difference from Kafka that
//! `expected-diffs.txt` does not list for the `nisshi` target.

use std::{collections::BTreeSet, fs, path::Path};

use anyhow::{Context as _, Result, ensure};
use nisshi_broker::coordinator::group::Coordinator;
use nisshi_client_diff::recorded::Recordings;
use nisshi_storage::ArcDynStorage;

use super::{SCENARIO_LIMIT, harness::Cluster};

const CLIENT_DIFF: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../compat/client-diff");

/// Makes a test of each scenario that runs in process on `$coordinator`, and the test
/// `every_scenario_is_compared`, from one list.
///
/// Each entry names the test and the scenario. Every test runs its scenario through
/// [`run_and_compare`], so no scenario skips the comparison. An entry with `then CHECK` also
/// passes the matched run to `CHECK` for extra assertions.
macro_rules! kafka_scenarios {
    ($coordinator:ident) => {
        $crate::consumer_scenario::kafka_recording::kafka_scenarios!(@tests $coordinator;
            assign_seek_pause = "assign-seek-pause",
            auto_commit = "auto-commit",
            commit_metadata = "commit-metadata",
            commit_restart = "commit-restart",
            cooperative_join = "cooperative-join" then $crate::consumer_scenario::cooperative_join,
            eager_takeover = "eager-takeover",
            max_poll_exceeded = "max-poll-exceeded",
            offset_reset = "offset-reset",
            seek_pause_resume = "seek-pause-resume",
            static_restart = "static-restart" then $crate::consumer_scenario::static_restart,
            subscription_change = "subscription-change",
        );
    };
    (@tests $coordinator:ident;
        $($test:ident = $name:literal $(then $check:path)?),* $(,)?) => {
        $(
            #[tokio::test(flavor = "multi_thread")]
            async fn $test() -> anyhow::Result<()> {
                let _compared = $crate::consumer_scenario::kafka_recording::run_and_compare(
                    $name,
                    super::coordinator::$coordinator(),
                )
                .await?;
                $($check(&_compared)?;)?
                Ok(())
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

/// Returns the scenario run and its proxy trace if the run matches the Kafka recording.
pub(crate) async fn run_and_compare<F, C>(name: &str, coordinator: F) -> Result<Compared>
where
    F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
    C: Coordinator,
{
    let mut cluster = Cluster::start(coordinator).await?;
    let scenario = cluster.scenario(&scenario_text(name)?)?;
    scenario
        .finish_actors(&mut scenario.start(), SCENARIO_LIMIT)
        .await?;
    comparison::compare(name, scenario, &mut cluster).await
}

pub(crate) use comparison::Compared;

mod comparison {
    use std::path::Path;

    use anyhow::{Result, ensure};
    use nisshi_client_diff::recorded::{InProcessRun, Recordings};

    use super::CLIENT_DIFF;
    use crate::consumer_scenario::{
        harness::{Cluster, ScenarioRun},
        recording::Recording,
        refused_syncs,
    };

    /// Compares the completed run with Kafka. A failed comparison keeps both runs beside
    /// the test log in a folder whose name ends in `.run`.
    pub(super) async fn compare(
        name: &str,
        scenario: ScenarioRun,
        cluster: &mut Cluster,
    ) -> Result<Compared> {
        let recording = cluster.recording().await?;
        let refusals = if name == "cooperative-join" {
            refused_syncs(&recording)?
        } else {
            Vec::new()
        };
        let trace = cluster.recording_path()?;
        let recordings = Recordings::new(Path::new(CLIENT_DIFF));
        let work = trace.with_extension("run");
        let report = recordings.compare(
            name,
            &InProcessRun {
                events: &scenario.all_events(),
                trace,
                suffix: scenario.suffix(),
                consumers: &scenario.consumers(),
                refused_syncs: &refusals,
            },
            &work,
        )?;
        ensure!(
            report.passed,
            "{}\nCompared runs in {}\nKafka recording in {}\nFix the difference or list it in \
         expected-diffs.txt with a row in FINDINGS.md.",
            report.lines.join("\n"),
            work.display(),
            recordings.folder(name).display()
        );
        Ok(Compared {
            recording,
            scenario,
            refusal_count: refusals.len(),
        })
    }

    /// A scenario run and proxy trace that passed [`compare`].
    pub(crate) struct Compared {
        recording: Recording,
        scenario: ScenarioRun,
        refusal_count: usize,
    }

    impl Compared {
        pub(crate) fn refusal_count(&self) -> usize {
            self.refusal_count
        }

        pub(crate) fn recording(&self) -> &Recording {
            &self.recording
        }

        pub(crate) fn scenario(&self) -> &ScenarioRun {
            &self.scenario
        }
    }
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
