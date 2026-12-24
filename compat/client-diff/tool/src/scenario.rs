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

use serde_json::{Value, json};

use crate::{
    Drivers, Error, consumer_protocol,
    difference::Difference,
    drivers::{self, Driver, Mix},
    files,
    group::Group,
    json, outcome, python,
    recorded::RefusedSync,
    run::{Run, RunPair},
    trace,
};

/// The steps during which a client polls, the only ones in which a rebalance callback may run.
const POLLING_STEPS: [&str; 5] = ["poll", "barrier", "close", "commit-async", "unsubscribe"];

/// The runs of a scenario, their differences, the runs compared with a Kafka run, why each
/// run that has no Kafka run to compare with has none, and each member of a mixed run whose
/// failures were not checked, with the reason.
#[derive(Debug)]
pub(crate) struct ScenarioComparison {
    pub(crate) runs: BTreeMap<String, Run>,
    /// The runs that the comparison compared with the scenario's Java run: each run of a
    /// driver with a key prefix, and each mixed run, when the scenario has a Java run.
    pub(crate) compared_with_java: BTreeSet<String>,
    pub(crate) differences: Vec<Difference>,
    pub(crate) kafka_compared: BTreeSet<String>,
    pub(crate) unbased: Vec<String>,
    pub(crate) unchecked_failures: Vec<String>,
}

/// Compares the runs that `client-diff run` wrote into `scenario_folder` with each other and,
/// given a `baseline` folder of the same scenario against Kafka, with the same runs against
/// Kafka.
pub(crate) fn compare(
    scenario_folder: &Path,
    baseline: Option<&Path>,
    drivers: &Drivers,
    cooperative: Option<&[RefusedSync<'_>]>,
) -> Result<ScenarioComparison, Error> {
    let mut runs = BTreeMap::new();
    for name in files::sorted_names(scenario_folder)? {
        let path = scenario_folder.join(&name);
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
    let records_by_group = directives(scenario_folder)?
        .iter()
        .any(|words| words == &["group-records"]);
    let groups = Group::read_all(scenario_folder)?;

    for run in runs.values() {
        let (definition, _) = drivers.run(&run.name)?;
        let missing = Run::missing_statuses(&run.folder, &definition.drivers())?;
        if !missing.is_empty() {
            return Err(Error::Format(format!(
                "{}/status lacks the exit status of {}",
                run.folder.display(),
                missing.join(", ")
            )));
        }
    }

    let mut differences = Vec::new();
    let mut unchecked_failures = Vec::new();
    for run in runs.values() {
        check_run(&mut differences, run);
        if cooperative.is_some() || !drivers.run(&run.name)?.1.ordered_events {
            check_callbacks(&mut differences, run);
        }
    }

    let java = runs.get("java");
    for run in runs.values() {
        let (definition, driver) = drivers.run(&run.name)?;
        for group in &groups {
            group.check(&mut differences, run, java, definition, driver)?;
        }
        if let Some(mix) = definition.mixed {
            check_failures(
                &mut differences,
                &mut unchecked_failures,
                run,
                &definition.driver,
                mix,
                &runs,
                drivers,
            )?;
        }
    }
    let mut compared_with_java = BTreeSet::new();
    if let Some(java) = java {
        for (name, other) in &runs {
            let (definition, driver) = drivers.run(name)?;
            if definition.is_mixed() {
                _ = compared_with_java.insert(name.clone());
                continue;
            }
            let Some(prefix) = driver.key_prefix.as_deref() else {
                continue;
            };
            _ = compared_with_java.insert(name.clone());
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
            if let Some(problem) = baseline_problem(scenario_folder, baseline, &folder)? {
                unbased.push(format!("{name}: {problem}"));
                continue;
            }
            let missing = Run::missing_statuses(&folder, &definition.drivers())?;
            if !missing.is_empty() {
                unbased.push(format!(
                    "{name}: the Kafka run lacks the exit status of {}, see {}",
                    missing.join(", "),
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
            let mut kafka = Run::read(&folder)?;
            if kafka.unmet_polls().next().is_some() {
                unbased.push(format!(
                    "{name}: a poll of the Kafka run did not hold, see {}",
                    folder.display()
                ));
                continue;
            }
            let mut driver = driver.clone();
            if let Some(refusals) = cooperative {
                // A poll can meet its assignment count before the second rebalance ends.
                // Its callbacks can then follow the next step's output.
                driver.ordered_events = false;
                omit_refused_assignments(&mut kafka, refusals)?;
                if refusals
                    .iter()
                    .any(|sync| sync.member == "m2" && sync.generation == 4)
                {
                    match confirmed_handoff(run, refusals)? {
                        Some(handoff) => expect_sixth_generation(&mut kafka, handoff)?,
                        None => differences.push(Difference {
                            key: format!("run:{name}:unconfirmed-handoff"),
                            detail: "SyncGroup responses for generations 4 to 6 do not confirm \
                                     the handoff after m2 missed generation 4"
                                .into(),
                        }),
                    }
                }
            }
            _ = kafka_compared.insert(name.clone());
            compare_with_kafka(
                &mut differences,
                name,
                &kafka,
                run,
                records_by_group,
                &driver,
            )?;
        }
    }

    Ok(ScenarioComparison {
        runs,
        compared_with_java,
        differences,
        kafka_compared,
        unbased,
        unchecked_failures,
    })
}

/// Omits only the empty Kafka callbacks for generations a follower missed. Each successful
/// sync produces one `assigned` event, in order. A refusal produces none.
fn omit_refused_assignments(kafka: &mut Run, refusals: &[RefusedSync<'_>]) -> Result<(), Error> {
    for member in &kafka.members {
        if !refusals.iter().any(|sync| sync.member == member) {
            continue;
        }
        let generations: Vec<_> = kafka
            .requests(member)?
            .iter()
            .filter(|request| {
                request.api == "SyncGroup"
                    && request
                        .response
                        .is_some_and(|response| response["error_code"] == 0)
            })
            .map(|request| request.body["generation_id"].as_i64())
            .collect();
        let mut generations = generations.into_iter();
        kafka.events.retain(|event| {
            if event["member"] != *member || event["event"] != "assigned" {
                return true;
            }
            let generation = generations.next().flatten();
            !event["partitions"].as_array().is_some_and(Vec::is_empty)
                || !refusals
                    .iter()
                    .any(|sync| sync.member == member && Some(sync.generation) == generation)
        });
    }
    Ok(())
}

enum Handoff {
    Split,
    Together,
}

/// Checks how m3 receives the partitions after m2 misses the revocation of `t-5`.
/// Only `t-2` can move until m2 revokes `t-5` in generation 5 and rejoins.
fn confirmed_handoff(run: &Run, refusals: &[RefusedSync<'_>]) -> Result<Option<Handoff>, Error> {
    const REBALANCE_IN_PROGRESS: i64 = 27;
    let mut handoff = Handoff::Split;
    for (member, assignments) in [
        ("m1", [&[0, 1][..], &[0, 1], &[0, 1]]),
        ("m2", [&[], &[3, 4], &[3, 4]]),
        ("m3", [&[], &[2], &[2, 5]]),
    ] {
        let syncs = run.requests(member)?;
        let mut syncs = syncs.iter().filter(|request| {
            request.api == "SyncGroup"
                && request.body["generation_id"]
                    .as_i64()
                    .is_some_and(|generation| generation >= 4)
        });
        for (generation, partitions) in (4..=6).zip(assignments) {
            let Some(response) = syncs
                .next()
                .filter(|sync| sync.body["generation_id"] == generation)
                .and_then(|sync| sync.response)
            else {
                return Ok(None);
            };
            if refusals
                .iter()
                .any(|refused| refused.member == member && refused.generation == generation)
            {
                if response["error_code"] != REBALANCE_IN_PROGRESS {
                    return Ok(None);
                }
                match (member, generation) {
                    ("m2" | "m3", 4) => (),
                    ("m3", 5) => handoff = Handoff::Together,
                    _ => return Ok(None),
                }
                continue;
            }
            if response["error_code"] != 0 {
                return Ok(None);
            }
            let assignment = consumer_protocol::assignment(&response["assignment"])?;
            let expected = if partitions.is_empty() {
                json!([])
            } else {
                json!([{"topic": "t", "partitions": partitions}])
            };
            if run.normal(&assignment["assigned_partitions"]) != expected {
                return Ok(None);
            }
        }
        if syncs.next().is_some() {
            return Ok(None);
        }
    }
    Ok(Some(handoff))
}

/// Adds the expected callbacks for generation 6. [`onPartitionsAssigned`] reports
/// only new partitions, even when the member gains none.
///
/// [`onPartitionsAssigned`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L378-L425
fn expect_sixth_generation(kafka: &mut Run, handoff: Handoff) -> Result<(), Error> {
    for member in ["m1", "m2", "m3"] {
        let index = kafka
            .events
            .iter()
            .rposition(|event| event["member"] == member && event["event"] == "assigned")
            .ok_or_else(|| Error::Format(format!("missing Kafka assignment for {member}")))?;
        let mut sixth = kafka.events[index].clone();
        if member == "m3" {
            if sixth["partitions"] != json!(["t-2", "t-5"]) {
                return Err(Error::Format(
                    "expected Kafka to assign t-2 and t-5 together to m3".into(),
                ));
            }
            // If m3 missed generation 5, Kafka's combined callback already matches generation 6.
            if let Handoff::Together = handoff {
                continue;
            }
            kafka.events[index]["partitions"] = json!(["t-2"]);
            sixth["partitions"] = json!(["t-5"]);
        } else if sixth["partitions"] != json!([]) {
            return Err(Error::Format(format!(
                "expected an empty Kafka assignment for {member}"
            )));
        }
        kafka.events.insert(index + 1, sixth);
    }
    Ok(())
}

/// Returns why the Kafka results in `baseline` hold no run in `run_folder` to compare a run of
/// the scenario in `scenario_folder` with: they lack the scenario, skipped it, ran another
/// version of it, or lack the run.
fn baseline_problem(
    scenario_folder: &Path,
    baseline: &Path,
    run_folder: &Path,
) -> Result<Option<String>, Error> {
    if !baseline.is_dir() {
        return Ok(Some(format!(
            "the Kafka results have no folder {}",
            baseline.display()
        )));
    }
    let skipped = baseline.join("skipped");
    if skipped.exists() {
        return Ok(Some(format!(
            "the Kafka results skipped the scenario: {}",
            files::read_text(&skipped)?.trim()
        )));
    }
    if files::read_lines(&scenario_folder.join("scenario.txt"))?
        != files::read_lines(&baseline.join("scenario.txt"))?
    {
        return Ok(Some(format!(
            "the Kafka results ran another version of the scenario, see {}",
            baseline.join("scenario.txt").display()
        )));
    }
    if !run_folder.is_dir() {
        return Ok(Some(format!(
            "the Kafka run has no folder {}",
            run_folder.display()
        )));
    }
    Ok(None)
}

/// Checks that each member of the mixed run `run` fails the same steps, and prints the same
/// failed commits, as in the unmixed run of its own driver: `driver` for a member that `mix`
/// gives to it, and Java for any other. A member whose driver has no unmixed run goes into
/// `unchecked`, with the reason.
///
/// A member is compared with its own driver's run, not with the Java run, because a driver
/// may fail a step that Java does not, and a `mixed:` key can't be expected. The comparison of
/// that driver's unmixed run with the Java run reports such a failure under expected rules.
fn check_failures(
    differences: &mut Vec<Difference>,
    unchecked: &mut Vec<String>,
    run: &Run,
    driver: &str,
    mix: Mix,
    runs: &BTreeMap<String, Run>,
    drivers: &Drivers,
) -> Result<(), Error> {
    for (index, member) in run.members.iter().enumerate() {
        let member_driver = if mix.is_java(index) {
            drivers::JAVA_DRIVER
        } else {
            driver
        };
        let mut alone = None;
        for (name, other) in runs {
            let (definition, _) = drivers.run(name)?;
            if definition.driver == member_driver && !definition.is_mixed() {
                alone = Some(other);
                break;
            }
        }
        let Some(alone) = alone else {
            unchecked.push(format!(
                "{} member {member}: no unmixed run of {member_driver}",
                run.name
            ));
            continue;
        };
        let mixed_failures = run.failures(member);
        let alone_failures = alone.failures(member);
        if mixed_failures != alone_failures {
            differences.push(Difference {
                key: format!("mixed:{}:failures:{member}", run.name),
                detail: format!(
                    "{} {}\n    {} {}",
                    run.name,
                    json::brief(&Value::Array(mixed_failures)),
                    alone.name,
                    json::brief(&Value::Array(alone_failures))
                ),
            });
        }
    }
    Ok(())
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
    if records_by_group {
        // A group of a driver with `own_assignors` can divide its partitions differently on
        // each broker, so its records are compared by offset.
        outcome::compare_records(
            differences,
            &format!("{prefix}outcome:group"),
            ("kafka", &kafka.events),
            ("nisshi", &nisshi.events),
            !driver.own_assignors,
        )?;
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
    for event in run.unmet_polls() {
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
