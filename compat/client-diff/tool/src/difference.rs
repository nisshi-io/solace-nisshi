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

//! A difference between two runs, and the comparisons of two sequences, two sets and two sets
//! of fields that find them.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::{
    Error,
    json::{self, NULL},
    python,
    run::Location,
    sequence::{self, Tag},
};

/// A difference: its key, which `expected-diffs.txt` matches, and what each side holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Difference {
    pub(crate) key: String,
    pub(crate) detail: String,
}

/// One side of a comparison of sequences: its name, its entries and, for requests, where
/// each entry went.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Side<'a> {
    pub(crate) name: &'a str,
    pub(crate) entries: &'a [Value],
    pub(crate) locations: Option<&'a [Location]>,
}

impl Side<'_> {
    /// Returns where the entry at `index` is: its side, its index and, for a request, where
    /// it went.
    fn located(&self, index: usize) -> String {
        located(
            self.name,
            index,
            self.locations.and_then(|locations| locations.get(index)),
        )
    }
}

fn located(name: &str, index: usize, location: Option<&Location>) -> String {
    match location {
        Some(location) => format!("{name}[{index}] ({location})"),
        None => format!("{name}[{index}]"),
    }
}

/// Reports each block of the two sides that differs: field by field where both sides hold an
/// entry with the same `label`, and the whole entry otherwise. The key of each difference
/// names the entry's label.
pub(crate) fn compare_sequences(
    differences: &mut Vec<Difference>,
    key: &str,
    left: Side<'_>,
    right: Side<'_>,
    label: impl Fn(&Value) -> Result<Value, Error>,
) -> Result<(), Error> {
    let encoded_left: Vec<String> = left.entries.iter().map(python::dumps).collect();
    let encoded_right: Vec<String> = right.entries.iter().map(python::dumps).collect();
    for opcode in sequence::opcodes(&encoded_left, &encoded_right) {
        if opcode.tag == Tag::Equal {
            continue;
        }
        let paired = opcode.left.len().min(opcode.right.len());
        for (index, other_index) in opcode.left.clone().zip(opcode.right.clone()) {
            let (one, other) = (&left.entries[index], &right.entries[other_index]);
            let here = left.located(index);
            let there = right.located(other_index);
            let (one_label, other_label) = (label(one)?, label(other)?);
            if one_label != other_label {
                differences.push(Difference {
                    key: format!(
                        "{key}:{}/{}",
                        python::text(&one_label),
                        python::text(&other_label)
                    ),
                    detail: format!(
                        "{here} {}\n    {there} {}",
                        json::brief(one),
                        json::brief(other)
                    ),
                });
                continue;
            }
            for path in leaf_differences(one, other) {
                differences.push(Difference {
                    key: format!(
                        "{key}:{}.{}",
                        python::text(&one_label),
                        without_indexes(&path)
                    ),
                    detail: format!(
                        "{here} vs {there} at {path}: {} vs {}",
                        json::brief(pick(one, &path)),
                        json::brief(pick(other, &path))
                    ),
                });
            }
        }
        for (side, range) in [(&left, opcode.left.clone()), (&right, opcode.right.clone())] {
            for index in range.skip(paired) {
                let entry = &side.entries[index];
                differences.push(Difference {
                    key: format!("{key}:only-{}:{}", side.name, python::text(&label(entry)?)),
                    detail: format!("{} {}", side.located(index), json::brief(entry)),
                });
            }
        }
    }
    Ok(())
}

/// Returns the path of each field in which `left` and `right` differ, such as
/// `topics[0].partitions`. Arrays of different lengths differ as a whole.
fn leaf_differences(left: &Value, right: &Value) -> Vec<String> {
    let mut found = Vec::new();
    add_leaf_differences(left, right, "", &mut found);
    found
}

fn add_leaf_differences(left: &Value, right: &Value, path: &str, found: &mut Vec<String>) {
    match (left, right) {
        (Value::Object(left), Value::Object(right)) => {
            let keys: BTreeSet<&String> = left.keys().chain(right.keys()).collect();
            for key in keys {
                let path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                add_leaf_differences(
                    left.get(key).unwrap_or(&NULL),
                    right.get(key).unwrap_or(&NULL),
                    &path,
                    found,
                );
            }
        }
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
            for (index, (one, other)) in left.iter().zip(right).enumerate() {
                add_leaf_differences(one, other, &format!("{path}[{index}]"), found);
            }
        }
        _ if left != right => found.push(path.to_owned()),
        _ => {}
    }
}

/// Returns `path` without the index of each array, as `topics[].partitions`.
fn without_indexes(path: &str) -> String {
    let mut out = String::new();
    let mut depth = 0_usize;
    for character in path.chars() {
        match character {
            '[' => {
                depth += 1;
                out.push_str("[]");
            }
            ']' => depth = depth.saturating_sub(1),
            _ if depth == 0 => out.push(character),
            _ => {}
        }
    }
    out
}

/// Returns the field of `value` at a `path` of [`leaf_differences`], or null when it lacks one.
fn pick<'a>(value: &'a Value, path: &str) -> &'a Value {
    let mut current = value;
    for part in path.replace('[', ".[").split('.') {
        if part.is_empty() {
            continue;
        }
        current = match part.strip_prefix('[') {
            Some(index) => index
                .strip_suffix(']')
                .and_then(|index| index.parse::<usize>().ok())
                .and_then(|index| current.as_array()?.get(index))
                .unwrap_or(&NULL),
            None => json::get(current, part),
        };
    }
    current
}

/// Reports each label of either side that the other lacks, with the label in the key.
pub(crate) fn compare_sets(
    differences: &mut Vec<Difference>,
    key: &str,
    left: (&str, &BTreeMap<String, Location>),
    right: (&str, &BTreeMap<String, Location>),
) {
    for ((name, only), (_, other)) in [(left, right), (right, left)] {
        for (label, location) in only {
            if !other.contains_key(label) {
                differences.push(Difference {
                    key: format!("{key}:only-{name}:{label}"),
                    detail: format!("{} {label}", located(name, 0, Some(location))),
                });
            }
        }
    }
}

/// Reports each field of an API that both sides sent with other values. The key names the
/// field as `API.PATH` without indexes, and the detail lists the distinct values of each side.
pub(crate) fn compare_fields(
    differences: &mut Vec<Difference>,
    key: &str,
    left: (&str, &[Value]),
    right: (&str, &[Value]),
) -> Result<(), Error> {
    let shared: BTreeSet<String> = apis(left.1)?
        .intersection(&apis(right.1)?)
        .cloned()
        .collect();
    let left_values = field_values(left.1, &shared)?;
    let right_values = field_values(right.1, &shared)?;
    // A field that one side never sent holds the word `absent`, which is not JSON, so it never
    // equals a value that the other side sent.
    let absent = BTreeSet::from(["absent".to_owned()]);
    let paths: BTreeSet<&String> = left_values.keys().chain(right_values.keys()).collect();
    for path in paths {
        let one = left_values.get(path).unwrap_or(&absent);
        let other = right_values.get(path).unwrap_or(&absent);
        if one != other {
            differences.push(Difference {
                key: format!("{key}:{path}"),
                detail: format!(
                    "{} {}\n    {} {}",
                    left.0,
                    brief_set(one),
                    right.0,
                    brief_set(other)
                ),
            });
        }
    }
    Ok(())
}

/// Returns the API of each request in `entries`.
fn apis(entries: &[Value]) -> Result<BTreeSet<String>, Error> {
    entries
        .iter()
        .map(|entry| Ok(python::text(json::field(entry, "api")?)))
        .collect()
}

/// Returns each field of the requests of `apis` in `entries`, named `API.PATH` without
/// indexes, with the distinct values that it held, each as JSON.
fn field_values(
    entries: &[Value],
    apis: &BTreeSet<String>,
) -> Result<BTreeMap<String, BTreeSet<String>>, Error> {
    let mut values = BTreeMap::new();
    for entry in entries {
        let api = python::text(json::field(entry, "api")?);
        if apis.contains(&api) {
            let fields = Value::Object(json::without(json::object(entry)?, &["api"]));
            add_field_values(&api, &fields, &mut values);
        }
    }
    Ok(values)
}

fn add_field_values(path: &str, value: &Value, values: &mut BTreeMap<String, BTreeSet<String>>) {
    match value {
        Value::Object(fields) => {
            for (key, field) in fields {
                add_field_values(&format!("{path}.{key}"), field, values);
            }
        }
        Value::Array(items) if !items.is_empty() => {
            for item in items {
                add_field_values(&format!("{path}[]"), item, values);
            }
        }
        other => {
            _ = values
                .entry(path.to_owned())
                .or_default()
                .insert(python::dumps(other));
        }
    }
}

fn brief_set(values: &BTreeSet<String>) -> String {
    json::brief(&Value::Array(
        values.iter().cloned().map(Value::String).collect(),
    ))
}

/// Reports each API of which the two sides sent a different number of requests, after a
/// retry of the same request collapses into one, with both numbers in the key.
pub(crate) fn compare_counts(
    differences: &mut Vec<Difference>,
    key: &str,
    left: (&str, &[Value]),
    right: (&str, &[Value]),
) -> Result<(), Error> {
    let mut counts: BTreeMap<String, [usize; 2]> = BTreeMap::new();
    for (side, entries) in [left.1, right.1].into_iter().enumerate() {
        for entry in entries {
            counts
                .entry(python::text(json::field(entry, "api")?))
                .or_default()[side] += 1;
        }
    }
    let (left_name, right_name) = (left.0, right.0);
    for (api, [one, other]) in counts {
        if one != other {
            differences.push(Difference {
                key: format!("{key}:{api}:{left_name}={one}:{right_name}={other}"),
                detail: format!("{left_name} sent {one} {api} requests, {right_name} {other}"),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event_name(event: &Value) -> Result<Value, Error> {
        json::field(event, "event").cloned()
    }

    fn compared(left: &[Value], right: &[Value]) -> Vec<Difference> {
        let mut differences = Vec::new();
        compare_sequences(
            &mut differences,
            "outcome:m1:events",
            Side {
                name: "java",
                entries: left,
                locations: None,
            },
            Side {
                name: "rust",
                entries: right,
                locations: None,
            },
            event_name,
        )
        .unwrap();
        differences
    }

    #[test]
    fn entries_with_one_label_differ_field_by_field() {
        let left = [json!({"event": "assigned", "partitions": ["t-0", "t-1"]})];
        let right = [json!({"event": "assigned", "partitions": ["t-0", "t-2"]})];
        assert_eq!(
            compared(&left, &right),
            vec![Difference {
                key: "outcome:m1:events:assigned.partitions[]".to_owned(),
                detail: r#"java[0] vs rust[0] at partitions[1]: "t-1" vs "t-2""#.to_owned(),
            }]
        );
    }

    #[test]
    fn an_extra_entry_is_only_on_its_side() {
        let left = [json!({"event": "started"}), json!({"event": "closed"})];
        let right = [
            json!({"event": "started"}),
            json!({"event": "poll"}),
            json!({"event": "closed"}),
        ];
        assert_eq!(
            compared(&left, &right),
            vec![Difference {
                key: "outcome:m1:events:only-rust:poll".to_owned(),
                detail: r#"rust[1] {"event": "poll"}"#.to_owned(),
            }]
        );
    }

    #[test]
    fn entries_with_other_labels_differ_whole() {
        let left = [json!({"event": "revoked"})];
        let right = [json!({"event": "lost"})];
        assert_eq!(
            compared(&left, &right),
            vec![Difference {
                key: "outcome:m1:events:revoked/lost".to_owned(),
                detail: "java[0] {\"event\": \"revoked\"}\n    rust[0] {\"event\": \"lost\"}"
                    .to_owned(),
            }]
        );
    }

    #[test]
    fn fields_differ_by_their_distinct_values() {
        let left = [json!({"api": "JoinGroup", "session_timeout_ms": 45000})];
        let right = [
            json!({"api": "JoinGroup", "session_timeout_ms": 45000}),
            json!({"api": "JoinGroup", "session_timeout_ms": 10000}),
            json!({"api": "LeaveGroup"}),
        ];
        let mut differences = Vec::new();
        compare_fields(
            &mut differences,
            "k",
            ("java", &left),
            ("librdkafka", &right),
        )
        .unwrap();
        assert_eq!(
            differences,
            vec![Difference {
                key: "k:JoinGroup.session_timeout_ms".to_owned(),
                detail: "java [\"45000\"]\n    librdkafka [\"10000\", \"45000\"]".to_owned(),
            }]
        );

        // A field that only one side sent holds the word `absent` on the other side.
        let with_rack = [json!({"api": "JoinGroup", "session_timeout_ms": 45000, "rack": "a"})];
        let mut differences = Vec::new();
        compare_fields(
            &mut differences,
            "k",
            ("java", &left),
            ("librdkafka", &with_rack),
        )
        .unwrap();
        assert_eq!(
            differences,
            vec![Difference {
                key: "k:JoinGroup.rack".to_owned(),
                detail: "java [\"absent\"]\n    librdkafka [\"\\\"a\\\"\"]".to_owned(),
            }]
        );

        let mut differences = Vec::new();
        compare_counts(
            &mut differences,
            "k",
            ("java", &left),
            ("librdkafka", &right),
        )
        .unwrap();
        let keys: Vec<&str> = differences
            .iter()
            .map(|difference| difference.key.as_str())
            .collect();
        assert_eq!(
            keys,
            [
                "k:JoinGroup:java=1:librdkafka=2",
                "k:LeaveGroup:java=0:librdkafka=1"
            ]
        );
    }

    #[test]
    fn paths_lose_their_indexes_and_pick_their_field() {
        assert_eq!(
            without_indexes("topics[0].partitions[12]"),
            "topics[].partitions[]"
        );
        let value = json!({"topics": [{"partitions": [1, 2]}]});
        assert_eq!(pick(&value, "topics[0].partitions[1]"), &json!(2));
        assert_eq!(pick(&value, "topics[3].partitions"), &NULL);
    }
}
