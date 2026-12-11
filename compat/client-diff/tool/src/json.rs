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

//! Reads the fields of a JSON value from a recording or an output, and fails with
//! [`Error::Format`] when a field that the comparison reads is missing or of another type.

use serde_json::{Map, Value};

use crate::{Error, python};

pub(crate) static NULL: Value = Value::Null;

/// Returns the field `key` of the object `value`.
pub(crate) fn field<'a>(value: &'a Value, key: &str) -> Result<&'a Value, Error> {
    value
        .get(key)
        .ok_or_else(|| Error::Format(format!("no field {key:?} in {}", brief(value))))
}

/// Returns the field `key` of `value`, or null when `value` is not an object or lacks it.
pub(crate) fn get<'a>(value: &'a Value, key: &str) -> &'a Value {
    value.get(key).unwrap_or(&NULL)
}

/// Returns the items of the array `value`.
pub(crate) fn array(value: &Value) -> Result<&[Value], Error> {
    value
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| Error::Format(format!("not an array: {}", brief(value))))
}

/// Returns the items of `value`, or none when `value` is null, empty or false: a recording
/// writes a null array, and an empty one, where a client sent either.
pub(crate) fn items(value: &Value) -> Result<&[Value], Error> {
    if python::truthy(value) {
        array(value)
    } else {
        Ok(&[])
    }
}

/// Returns the object `value`.
pub(crate) fn object(value: &Value) -> Result<&Map<String, Value>, Error> {
    value
        .as_object()
        .ok_or_else(|| Error::Format(format!("not an object: {}", brief(value))))
}

/// Returns the integer `value`.
pub(crate) fn integer(value: &Value) -> Result<i64, Error> {
    value
        .as_i64()
        .ok_or_else(|| Error::Format(format!("not an integer: {}", brief(value))))
}

/// Returns the string `value`.
pub(crate) fn string(value: &Value) -> Result<&str, Error> {
    value
        .as_str()
        .ok_or_else(|| Error::Format(format!("not a string: {}", brief(value))))
}

/// Returns `value` with the fields `keys` removed.
pub(crate) fn without(value: &Map<String, Value>, keys: &[&str]) -> Map<String, Value> {
    value
        .iter()
        .filter(|(key, _)| !keys.contains(&key.as_str()))
        .map(|(key, field)| (key.clone(), field.clone()))
        .collect()
}

/// Returns `value` as JSON with its keys in order, cut to 300 characters.
pub(crate) fn brief(value: &Value) -> String {
    const LIMIT: usize = 300;
    let text = python::dumps(value);
    match text.char_indices().nth(LIMIT) {
        Some((end, _)) => format!("{}...", &text[..end]),
        None => text,
    }
}

/// Returns a short label of a flat request or a value, for the key of a difference: the
/// fields of an object as `KEY=LABEL` in the order of their keys, joined with `,`, the items of
/// an array joined with `+`, a string as it is, and any other value as JSON.
pub(crate) fn label(value: &Value) -> String {
    match value {
        Value::Object(fields) => {
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_by(|left, right| left.0.cmp(right.0));
            fields
                .into_iter()
                .map(|(key, field)| format!("{key}={}", label(field)))
                .collect::<Vec<_>>()
                .join(",")
        }
        Value::Array(items) => items.iter().map(label).collect::<Vec<_>>().join("+"),
        Value::String(text) => text.clone(),
        other => python::dumps(other),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn label_orders_fields_and_joins_items() {
        let request = json!({"topics": ["b", "a"], "group_id": "g", "epoch": -1, "rack": null});
        assert_eq!(label(&request), "epoch=-1,group_id=g,rack=null,topics=b+a");
    }

    #[test]
    fn brief_cuts_long_text() {
        let long = Value::String("x".repeat(400));
        let text = brief(&long);
        assert_eq!(text.len(), 303);
        assert!(text.ends_with("xx..."));
        assert_eq!(brief(&json!([1, 2])), "[1, 2]");
    }

    #[test]
    fn items_reads_a_null_or_empty_value_as_no_items() {
        assert!(items(&Value::Null).unwrap().is_empty());
        assert!(items(&json!([])).unwrap().is_empty());
        assert_eq!(items(&json!([1])).unwrap(), &[json!(1)]);
        assert!(items(&json!({"a": 1})).is_err());
    }
}
