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

//! The comparison of the runs of one scenario with each other, and with the same runs against
//! Kafka.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use crate::{
    Drivers, Error,
    difference::Difference,
    drivers::Driver,
    files,
    group::Group,
    json, outcome, python,
    run::{Run, RunPair},
    trace,
};

/// The steps during which a client polls, the only ones in which a rebalance callback may run.
const POLLING_STEPS: [&str; 5] = ["poll", "barrier", "close", "commit-async", "unsubscribe"];

/// The runs of a scenario, their differences, the runs compared with a Kafka run, and why
/// each run that has no Kafka run to compare with has none.
#[derive(Debug)]
pub(crate) struct ScenarioComparison {
    pub(crate) runs: BTreeMap<String, Run>,
    pub(crate) differences: Vec<Difference>,
    pub(crate) kafka_compared: BTreeSet<String>,
    pub(crate) unbased: Vec<String>,
}

/// Compares the runs that `client-diff run` wrote into `folder` with each other and, given a
/// `baseline` folder of the same scenario against Kafka, with the same runs against Kafka.
pub(crate) fn compare(
    folder: &Path,
    baseline: Option<&Path>,
    drivers: &Drivers,
) -> Result<ScenarioComparison, Error> {
    let mut runs = BTreeMap::new();
    for name in files::sorted_names(folder)? {
        let path = folder.join(&name);
        if path.is_dir() {
            _ = runs.insert(name, Run::read(&path)?);
        }
    }
    let unknown: Vec<&String> = runs.keys().filter(|name| !drivers.has_run(name)).collect();
    if !unknown.is_empty() {
        return Err(Error::Format(format!(
            "runs that drivers.json does not name: {}",
            python::repr(&serde_json::json!(unknown))
        )));
    }
    let records_by_group = directives(folder)?
        .iter()
        .any(|words| words == &["group-records"]);
    let groups = Group::read_all(folder)?;

    let mut differences = Vec::new();
    for run in runs.values() {
        check_run(&mut differences, run);
        if !drivers.run(&run.name)?.1.ordered_events {
            check_callbacks(&mut differences, run);
        }
    }

    let java = runs.get("java");
    for run in runs.values() {
        let (definition, driver) = drivers.run(&run.name)?;
        for group in &groups {
            group.check(&mut differences, run, java, definition, driver)?;
        }
    }
    if let Some(java) = java {
        for (name, other) in &runs {
            let (definition, driver) = drivers.run(name)?;
            let Some(prefix) = driver.key_prefix.as_deref() else {
                continue;
            };
            if definition.is_mixed() {
                continue;
            }
            compare_with_java(
                &mut differences,
                prefix,
                java,
                other,
                records_by_group,
                driver,
            )?;
        }
    }

    let mut unbased = Vec::new();
    let mut kafka_compared = BTreeSet::new();
    if let Some(baseline) = baseline {
        for (name, run) in &runs {
            let (definition, driver) = drivers.run(name)?;
            if definition.is_mixed() {
                continue;
            }
            let folder = baseline.join(name);
            if !folder.is_dir() {
                unbased.push(format!(
                    "{name}: the Kafka run has no folder {}",
                    folder.display()
                ));
                continue;
            }
            // A failed driver can leave a damaged recording, so the run's status is read
            // first, and a failed run is not read, which would fail the whole scenario.
            let failed = Run::failed_drivers(&folder)?;
            if !failed.is_empty() {
                let failed: Vec<&str> =
                    failed.iter().map(|failed| failed.driver.as_str()).collect();
                unbased.push(format!(
                    "{name}: the Kafka run failed ({}), see {}",
                    failed.join(", "),
                    folder.display()
                ));
                continue;
            }
            let kafka = Run::read(&folder)?;
            _ = kafka_compared.insert(name.clone());
            compare_with_kafka(
                &mut differences,
                name,
                &kafka,
                run,
                records_by_group,
                driver,
            )?;
        }
    }

    Ok(ScenarioComparison {
        runs,
        differences,
        kafka_compared,
        unbased,
    })
}

/// Compares each member of the run `other` with the same member of the Java run.
fn compare_with_java(
    differences: &mut Vec<Difference>,
    prefix: &str,
    java: &Run,
    other: &Run,
    records_by_group: bool,
    driver: &Driver,
) -> Result<(), Error> {
    let runs = RunPair {
        left_name: "java",
        left: java,
        right_name: &other.name,
        right: other,
    };
    for member in &java.members {
        outcome::compare(differences, prefix, member, runs, records_by_group, driver)?;
        trace::compare(differences, prefix, member, runs, driver.ordered_requests)?;
    }
    if records_by_group || driver.own_assignors {
        outcome::compare_records(
            differences,
            &format!("{prefix}outcome:group"),
            ("java", &java.events),
            (&other.name, &other.events),
            !driver.own_assignors,
        )?;
    }
    Ok(())
}

/// Compares each member of the run `name` against Nisshi with the same member of the same run
/// against Kafka.
fn compare_with_kafka(
    differences: &mut Vec<Difference>,
    name: &str,
    kafka: &Run,
    nisshi: &Run,
    records_by_group: bool,
    driver: &Driver,
) -> Result<(), Error> {
    let prefix = format!("broker:{name}:");
    let runs = RunPair {
        left_name: "kafka",
        left: kafka,
        right_name: "nisshi",
        right: nisshi,
    };
    // Both runs are of one client, so only the order of its events may differ.
    let same_client = Driver {
        own_assignors: false,
        ..driver.clone()
    };
    for member in &kafka.members {
        outcome::compare(
            differences,
            &prefix,
            member,
            runs,
            records_by_group,
            &same_client,
        )?;
        if driver.broker_traced {
            trace::compare(differences, &prefix, member, runs, driver.ordered_requests)?;
        }
    }
    Ok(())
}

/// Reports a driver that failed, and a poll whose condition the run did not meet.
fn check_run(differences: &mut Vec<Difference>, run: &Run) {
    for failed in &run.failed {
        let cause = match failed.status {
            124 => "it timed out after RUN_SECONDS".to_owned(),
            125 => "docker could not start its container".to_owned(),
            status => format!("it exited with {status}"),
        };
        differences.push(Difference {
            key: format!("run:{}:{}:failed", run.name, failed.driver),
            detail: format!(
                "{cause}; see {}/{}.log",
                run.folder.display(),
                failed.driver
            ),
        });
    }
    for event in &run.events {
        if *json::get(event, "event") == "poll" && !python::truthy(json::get(event, "met")) {
            let member = python::text(json::get(event, "member"));
            differences.push(Difference {
                key: format!("run:{}:{member}:unmet", run.name),
                detail: format!(
                    "{member} poll {} did not hold",
                    python::text(json::get(event, "until"))
                ),
            });
        }
    }
}

/// Checks, for a run of a driver without `ordered_events`, that each callback ran inside a
/// session of its member (after `started`, before `closed`) and during a step that polls.
fn check_callbacks(differences: &mut Vec<Difference>, run: &Run) {
    let mut open_members = BTreeSet::new();
    for event in &run.events {
        let member = python::text(json::get(event, "member"));
        let name = json::get(event, "event");
        if *name == "started" {
            _ = open_members.insert(member);
        } else if *name == "closed" {
            _ = open_members.remove(&member);
        } else if outcome::is_callback(event) {
            if !open_members.contains(&member) {
                differences.push(Difference {
                    key: format!("run:{}:{member}:callback-outside-session", run.name),
                    detail: format!("{member} printed {} outside a session", json::brief(event)),
                });
            }
            if let Some(during) = event.get("during") {
                let during = python::text(during);
                if !POLLING_STEPS.contains(&during.as_str()) {
                    differences.push(Difference {
                        key: format!("run:{}:{member}:callback-during-{during}", run.name),
                        detail: format!(
                            "{member} printed {} during a step that does not poll",
                            json::brief(event)
                        ),
                    });
                }
            }
        }
    }
}

/// Returns the words of each `#!` directive of the scenario that `client-diff run` copied into
/// `folder`.
fn directives(folder: &Path) -> Result<Vec<Vec<String>>, Error> {
    Ok(files::read_lines(&folder.join("scenario.txt"))?
        .iter()
        .filter_map(|line| line.strip_prefix("#!"))
        .map(|directive| directive.split_whitespace().map(str::to_owned).collect())
        .collect())
}
