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

//! The comparison of what a member's application saw in two runs: the events that its driver
//! printed, and the records that it received.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::{
    Error,
    difference::{self, Difference, Side},
    drivers::Driver,
    json, python,
    run::RunPair,
};

/// The events of the rebalance listener's callbacks.
pub(crate) const CALLBACK_EVENTS: [&str; 3] = ["assigned", "revoked", "lost"];

/// Returns whether `event` comes from the rebalance listener: a callback, or its commit.
pub(crate) fn is_callback(event: &Value) -> bool {
    json::get(event, "event")
        .as_str()
        .is_some_and(|name| CALLBACK_EVENTS.contains(&name))
        || *json::get(event, "mode") == "on-revoke"
}

/// Returns the sequence of a member's outcome that `event` belongs to, or none for a record.
///
/// A driver with `ordered_events` has one sequence, `events`. A driver without it has three:
/// `callbacks` for the rebalance listener's, `polls` for the end of a `poll` step, and `events`
/// for the other steps'. Its poll returns after each callback, so a `poll` step can end
/// between the callbacks of one cooperative rebalance, and the second rebalance of one can end
/// after the scenario's next steps.
fn sequence_of(event: &Value, ordered_events: bool) -> Result<Option<&'static str>, Error> {
    let name = json::field(event, "event")?;
    if ordered_events {
        return Ok((*name != "record").then_some("events"));
    }
    Ok(if is_callback(event) {
        Some("callbacks")
    } else if *name == "poll" {
        Some("polls")
    } else if *name == "record" {
        None
    } else {
        Some("events")
    })
}

/// Returns `event` with the number of its partitions in place of their names.
fn counted_partitions(event: Value) -> Result<Value, Error> {
    let Value::Object(mut fields) = event else {
        return Ok(event);
    };
    if let Some(partitions) = fields.get("partitions") {
        let count = json::array(partitions)?.len();
        _ = fields.insert("partitions".to_owned(), Value::from(count));
    }
    Ok(Value::Object(fields))
}

/// Compares the outcomes of `member` in two runs, the right one of a run of `driver`.
///
/// For a driver with `own_assignors`, the events name how many partitions they have, not
/// which, and the records are compared for the group, by offset: the records and the requests
/// still show which member read which partition.
pub(crate) fn compare(
    differences: &mut Vec<Difference>,
    prefix: &str,
    member: &str,
    runs: RunPair<'_>,
    records_by_group: bool,
    driver: &Driver,
) -> Result<(), Error> {
    let mut left = numbered_errors(runs.left.member_events(member))?;
    let mut right = numbered_errors(runs.right.member_events(member))?;
    if driver.own_assignors {
        left = left
            .into_iter()
            .map(counted_partitions)
            .collect::<Result<_, _>>()?;
        right = right
            .into_iter()
            .map(counted_partitions)
            .collect::<Result<_, _>>()?;
    }
    let key = format!("{prefix}outcome:{member}");
    let sequences: &[&str] = if driver.ordered_events {
        &["events"]
    } else {
        &["callbacks", "polls", "events"]
    };
    for sequence in sequences {
        let one = in_sequence(&left, sequence, driver.ordered_events)?;
        let other = in_sequence(&right, sequence, driver.ordered_events)?;
        difference::compare_sequences(
            differences,
            &format!("{key}:{sequence}"),
            Side {
                name: runs.left_name,
                entries: &one,
                locations: None,
            },
            Side {
                name: runs.right_name,
                entries: &other,
                locations: None,
            },
            event_label,
        )?;
    }
    if !records_by_group && !driver.own_assignors {
        compare_records(
            differences,
            &key,
            (runs.left_name, &left),
            (runs.right_name, &right),
            true,
        )?;
    }
    Ok(())
}

/// Returns the label of `event` in the key of a difference: `error:STEP:EXCEPTION` for an
/// `error` event, with `:N` after it for the `occurrence` N, and the event's name for any other
/// event.
///
/// The step and the exception are in the key so that a line of `expected-diffs.txt` accepts
/// one error, and an error at another step or of another exception is unexpected.
fn event_label(event: &Value) -> Result<Value, Error> {
    let name = json::field(event, "event")?;
    if *name != "error" {
        return Ok(name.clone());
    }
    let mut label = format!(
        "error:{}:{}",
        python::text(json::field(event, "step")?),
        python::text(json::field(event, "error")?)
    );
    if let Some(occurrence) = event.get("occurrence") {
        label.push_str(&format!(":{}", python::text(occurrence)));
    }
    Ok(Value::String(label))
}

/// Returns `events` with an `occurrence` field on each `error` event that repeats an earlier
/// error of the same step and exception: 2 on the first repeat, 3 on the next, and so on.
///
/// The number puts each repeat of an error under a key of its own, so that a line of
/// `expected-diffs.txt` that accepts one error does not accept a second.
fn numbered_errors(events: Vec<Value>) -> Result<Vec<Value>, Error> {
    let mut seen: BTreeMap<FailedStep, u64> = BTreeMap::new();
    let mut numbered = Vec::with_capacity(events.len());
    for mut event in events {
        if *json::get(&event, "event") == "error" {
            let error = FailedStep {
                step: python::text(json::field(&event, "step")?),
                exception: python::text(json::field(&event, "error")?),
            };
            let count = seen.entry(error).or_default();
            *count += 1;
            if *count > 1
                && let Value::Object(fields) = &mut event
            {
                _ = fields.insert("occurrence".to_owned(), Value::from(*count));
            }
        }
        numbered.push(event);
    }
    Ok(numbered)
}

/// A step that failed, and the exception that the driver printed for it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct FailedStep {
    step: String,
    exception: String,
}

fn in_sequence(
    events: &[Value],
    sequence: &str,
    ordered_events: bool,
) -> Result<Vec<Value>, Error> {
    let mut selected = Vec::new();
    for event in events {
        if sequence_of(event, ordered_events)? == Some(sequence) {
            selected.push(event.clone());
        }
    }
    Ok(selected)
}

/// Compares the records of the events of two sides, partition by partition: in the order of
/// the events, or by offset when `in_order` is false.
pub(crate) fn compare_records(
    differences: &mut Vec<Difference>,
    key: &str,
    left: (&str, &[Value]),
    right: (&str, &[Value]),
    in_order: bool,
) -> Result<(), Error> {
    let left_records = records_by_partition(left.1, in_order)?;
    let right_records = records_by_partition(right.1, in_order)?;
    let mut partitions: Vec<&String> = left_records.keys().chain(right_records.keys()).collect();
    partitions.sort();
    partitions.dedup();
    let none = Vec::new();
    for partition in partitions {
        let one = left_records.get(partition).unwrap_or(&none);
        let other = right_records.get(partition).unwrap_or(&none);
        if one == other {
            continue;
        }
        let one_offsets = offsets(one)?;
        let other_offsets = offsets(other)?;
        let mut detail = format!(
            "{} offsets {}, {} offsets {}",
            left.0,
            python::repr(&one_offsets),
            right.0,
            python::repr(&other_offsets)
        );
        if one_offsets == other_offsets {
            detail.push_str(&format!(
                ": {} vs {}",
                json::brief(&Value::Array(one.clone())),
                json::brief(&Value::Array(other.clone()))
            ));
        }
        differences.push(Difference {
            key: format!("{key}:records:{partition}"),
            detail,
        });
    }
    Ok(())
}

fn offsets(records: &[Value]) -> Result<Value, Error> {
    records
        .iter()
        .map(|record| json::field(record, "offset").cloned())
        .collect::<Result<Vec<_>, _>>()
        .map(Value::Array)
}

/// Returns the records of `events` by partition, each without its event, partition and
/// member: in the order of `events`, or by offset when `in_order` is false.
fn records_by_partition(
    events: &[Value],
    in_order: bool,
) -> Result<BTreeMap<String, Vec<Value>>, Error> {
    let mut partitions: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for event in events {
        if *json::field(event, "event")? != "record" {
            continue;
        }
        let partition = python::text(json::field(event, "partition")?);
        let record = json::without(json::object(event)?, &["event", "partition", "member"]);
        partitions
            .entry(partition)
            .or_default()
            .push(Value::Object(record));
    }
    if !in_order {
        for records in partitions.values_mut() {
            records.sort_by(|left, right| {
                python::compare(json::get(left, "offset"), json::get(right, "offset"))
            });
        }
    }
    Ok(partitions)
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use serde_json::{Value, json};

    use super::*;

    fn error(step: &str, exception: &str) -> Value {
        json!({"event": "error", "step": step, "error": exception})
    }

    fn labels(events: Vec<Value>) -> Vec<Value> {
        numbered_errors(events)
            .unwrap()
            .iter()
            .map(|event| event_label(event).unwrap())
            .collect()
    }

    #[test]
    fn an_error_label_names_its_step_and_exception() {
        assert_eq!(
            labels(vec![
                json!({"event": "commit", "mode": "sync", "error": "TimeoutException"}),
                error("enforce-rebalance", "Unsupported"),
            ]),
            [
                json!("commit"),
                json!("error:enforce-rebalance:Unsupported")
            ]
        );
    }

    #[test]
    fn each_repeat_of_an_error_gets_its_number() {
        assert_eq!(
            labels(vec![
                error("seek", "IllegalStateException"),
                error("seek", "IllegalStateException"),
                error("poll", "IllegalStateException"),
                error("seek", "TimeoutException"),
                error("seek", "IllegalStateException"),
            ]),
            [
                json!("error:seek:IllegalStateException"),
                json!("error:seek:IllegalStateException:2"),
                json!("error:poll:IllegalStateException"),
                json!("error:seek:TimeoutException"),
                json!("error:seek:IllegalStateException:3"),
            ]
        );
    }

    #[test]
    fn an_error_without_its_step_is_a_format_error() {
        assert_matches!(
            numbered_errors(vec![json!({"event": "error", "error": "Unsupported"})]),
            Err(Error::Format(_))
        );
    }
}
