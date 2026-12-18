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
    path::Path,
};

use serde_json::Value;

use crate::{
    Error,
    difference::Difference,
    drivers::{self, Driver, RunDefinition},
    files, json, python,
    record_id::RecordId,
    run::Run,
};

/// A consumer group of a scenario that has more than one consumer: its group id, its members,
/// and the topics that they subscribe to.
#[derive(Debug)]
pub(crate) struct Group {
    id: String,
    members: Vec<String>,
    topics: BTreeSet<String>,
}

/// The partitions that each member of a group printed at one `assignment` step, in the order
/// in which the members first printed one.
type Assignments = Vec<(String, BTreeSet<String>)>;

impl Group {
    /// Returns the groups of the scenario that `client-diff run` copied into `folder`, in the order of
    /// their ids.
    pub(crate) fn read_all(folder: &Path) -> Result<Vec<Self>, Error> {
        let mut members: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut topics: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for line in files::read_lines(&folder.join("scenario.txt"))? {
            let words: Vec<&str> = line.split_whitespace().collect();
            if line.starts_with('#') || words.len() < 2 {
                continue;
            }
            if words[0] == "consumer" {
                let group_id = words[2..]
                    .iter()
                    .filter_map(|word| word.split_once('='))
                    .filter(|(key, _)| *key == "group.id")
                    .map(|(_, value)| value)
                    .next_back();
                if let Some(group_id) = group_id {
                    members
                        .entry(group_id.to_owned())
                        .or_default()
                        .push(words[1].to_owned());
                }
            } else if words.len() > 2 && words[1] == "subscribe" {
                topics
                    .entry(words[0].to_owned())
                    .or_default()
                    .extend(words[2].split(',').map(str::to_owned));
            }
        }
        Ok(members
            .into_iter()
            .filter(|(_, members)| members.len() > 1)
            .map(|(id, members)| Self {
                topics: members
                    .iter()
                    .filter_map(|member| topics.get(member))
                    .flatten()
                    .cloned()
                    .collect(),
                id,
                members,
            })
            .collect())
    }

    /// Checks that the members of the group in `run` consume each committed record of the
    /// group's topics exactly once, and that at each labelled `assignment` step they own
    /// disjoint partitions.
    ///
    /// Given the Java run, and when `run` is another run, it also checks each label that either
    /// run printed: the same members print an assignment at the label in both runs, and their
    /// partitions cover the partitions of the Java run's members, or are as many for a driver
    /// with `own_assignors`.
    pub(crate) fn check(
        &self,
        differences: &mut Vec<Difference>,
        run: &Run,
        java: Option<&Run>,
        definition: &RunDefinition,
        driver: &Driver,
    ) -> Result<(), Error> {
        let key = format!(
            "{}:{}",
            if definition.is_mixed() {
                "mixed"
            } else {
                "group"
            },
            run.name
        );
        let expected = self.produced(run)?;
        let found = self.consumed(run)?;
        let missing: Vec<&RecordId> = expected
            .iter()
            .filter(|record| !found.contains_key(*record))
            .collect();
        let duplicated: Vec<&RecordId> = found
            .iter()
            .filter(|(_, count)| **count > 1)
            .map(|(record, _)| record)
            .collect();
        let unknown: Vec<&RecordId> = found
            .keys()
            .filter(|record| !expected.contains(*record))
            .collect();
        if !missing.is_empty() || !duplicated.is_empty() || !unknown.is_empty() {
            differences.push(Difference {
                key: format!("{key}:records"),
                detail: format!(
                    "group {}: not consumed {}, consumed more than once {}, never produced {}",
                    self.id,
                    RecordId::repr_list(missing.into_iter().take(20)),
                    RecordId::repr_list(duplicated.into_iter().take(20)),
                    RecordId::repr_list(unknown.into_iter().take(20)),
                ),
            });
        }

        let labelled = self.labelled_assignments(run)?;
        let java = java.filter(|_| run.name != drivers::JAVA_DRIVER);
        let java_labelled = match java {
            Some(java) => self.labelled_assignments(java)?,
            None => BTreeMap::new(),
        };
        let labels: BTreeSet<&String> = labelled.keys().chain(java_labelled.keys()).collect();
        let empty = Assignments::new();
        for label in labels {
            let assignments = labelled.get(label).unwrap_or(&empty);
            if java.is_some() {
                let java_assignments = java_labelled.get(label).unwrap_or(&empty);
                let members = assignment_members(assignments);
                let java_members = assignment_members(java_assignments);
                if members != java_members {
                    differences.push(Difference {
                        key: format!("{key}:assignment:{label}"),
                        detail: format!(
                            "printed by {}, in the Java run by {}",
                            repr_strings(members),
                            repr_strings(java_members)
                        ),
                    });
                    continue;
                }
            }
            let owned: Vec<&String> = assignments
                .iter()
                .flat_map(|(_, partitions)| partitions)
                .collect();
            let distinct: BTreeSet<&String> = owned.iter().copied().collect();
            if owned.len() != distinct.len() {
                differences.push(Difference {
                    key: format!("{key}:assignment:{label}"),
                    detail: format!("not disjoint: {}", repr_assignments(assignments)),
                });
            }
            let Some(java_assignments) = java_labelled.get(label) else {
                continue;
            };
            let java_owned: BTreeSet<&String> = java_assignments
                .iter()
                .flat_map(|(_, partitions)| partitions)
                .collect();
            let covered = if driver.own_assignors {
                distinct.len() == java_owned.len()
            } else {
                distinct == java_owned
            };
            if !covered {
                let mut owned = owned;
                owned.sort();
                differences.push(Difference {
                    key: format!("{key}:assignment:{label}"),
                    detail: format!(
                        "the members own {}, Java members own {}",
                        repr_strings(owned),
                        repr_strings(java_owned)
                    ),
                });
            }
        }
        Ok(())
    }

    /// Returns the records of the group's topics that the producers committed.
    fn produced(&self, run: &Run) -> Result<BTreeSet<RecordId>, Error> {
        let mut produced = BTreeSet::new();
        for event in &run.events {
            if *json::get(event, "event") != "produced"
                || *json::field(event, "transaction")? == "abort"
            {
                continue;
            }
            let partition = json::string(json::field(event, "partition")?)?;
            let topic = partition
                .rsplit_once('-')
                .map_or(partition, |(topic, _)| topic);
            if self.topics.contains(topic) {
                _ = produced.insert(RecordId::of_event(event)?);
            }
        }
        Ok(produced)
    }

    /// Returns how many times the group's members consumed each record.
    fn consumed(&self, run: &Run) -> Result<BTreeMap<RecordId, usize>, Error> {
        let mut counts = BTreeMap::new();
        for event in &run.events {
            if *json::get(event, "event") == "record" && self.has_member(json::get(event, "member"))
            {
                *counts.entry(RecordId::of_event(event)?).or_default() += 1;
            }
        }
        Ok(counts)
    }

    /// Returns the partitions that each member of the group printed at each labelled
    /// `assignment` step, by the step's label.
    fn labelled_assignments(&self, run: &Run) -> Result<BTreeMap<String, Assignments>, Error> {
        let mut labelled: BTreeMap<String, Assignments> = BTreeMap::new();
        for event in &run.events {
            let label = json::get(event, "label");
            let member = json::get(event, "member");
            if *json::get(event, "event") != "assignment"
                || !python::truthy(label)
                || !self.has_member(member)
            {
                continue;
            }
            let partitions = json::array(json::field(event, "partitions")?)?
                .iter()
                .map(|partition| json::string(partition).map(str::to_owned))
                .collect::<Result<BTreeSet<_>, _>>()?;
            let member = python::text(member);
            let assignments = labelled.entry(python::text(label)).or_default();
            match assignments.iter_mut().find(|(known, _)| *known == member) {
                Some((_, known)) => *known = partitions,
                None => assignments.push((member, partitions)),
            }
        }
        Ok(labelled)
    }

    fn has_member(&self, member: &Value) -> bool {
        member
            .as_str()
            .is_some_and(|member| self.members.iter().any(|known| known == member))
    }
}

/// Returns the members that printed `assignments`, in order.
fn assignment_members(assignments: &Assignments) -> BTreeSet<&String> {
    assignments.iter().map(|(member, _)| member).collect()
}

/// Returns `strings` as Python's `repr` writes a list of strings.
fn repr_strings<'a>(strings: impl IntoIterator<Item = &'a String>) -> String {
    let strings: Vec<String> = strings
        .into_iter()
        .map(|text| python::repr_str(text))
        .collect();
    format!("[{}]", strings.join(", "))
}

/// Returns `assignments` as Python's `repr` writes a dict of sets, with each set in order.
fn repr_assignments(assignments: &Assignments) -> String {
    let members: Vec<String> = assignments
        .iter()
        .map(|(member, partitions)| {
            let partitions = if partitions.is_empty() {
                "set()".to_owned()
            } else {
                let partitions: Vec<String> = partitions
                    .iter()
                    .map(|text| python::repr_str(text))
                    .collect();
                format!("{{{}}}", partitions.join(", "))
            };
            format!("{}: {partitions}", python::repr_str(member))
        })
        .collect();
    format!("{{{}}}", members.join(", "))
}
