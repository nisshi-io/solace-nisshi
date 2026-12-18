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

//! Writes, tests and orders a JSON value as Python does: `json.dumps(value, sort_keys=True)`,
//! `repr`, `str`, truth and `sorted`.
//!
//! The keys and the details of the differences use these forms, and the patterns of
//! `expected-diffs.txt` match the keys, so a change to a form can change which lines of that
//! file match.

use std::{cmp::Ordering, fmt::Write as _};

use serde_json::{Number, Value};

/// Returns `value` as `json.dumps(value, sort_keys=True)` writes it: `, ` and `: ` between
/// items, the keys of each object in order, and each character outside printable ASCII
/// escaped.
pub(crate) fn dumps(value: &Value) -> String {
    let mut out = String::new();
    write_json(value, &mut out);
    out
}

fn write_json(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => out.push_str(&number_text(number)),
        Value::String(text) => write_json_string(text, out),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_json(item, out);
            }
            out.push(']');
        }
        Value::Object(fields) => {
            let mut fields: Vec<_> = fields.iter().collect();
            fields.sort_by(|left, right| left.0.cmp(right.0));
            out.push('{');
            for (index, (key, field)) in fields.into_iter().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }
                write_json_string(key, out);
                out.push_str(": ");
                write_json(field, out);
            }
            out.push('}');
        }
    }
}

fn write_json_string(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            ' '..='~' => out.push(character),
            _ => {
                let mut units = [0; 2];
                for unit in character.encode_utf16(&mut units) {
                    _ = write!(out, "\\u{unit:04x}");
                }
            }
        }
    }
    out.push('"');
}

/// Returns `value` as Python's `repr` writes the value that `json.loads` makes of it.
pub(crate) fn repr(value: &Value) -> String {
    match value {
        Value::Null => "None".to_owned(),
        Value::Bool(true) => "True".to_owned(),
        Value::Bool(false) => "False".to_owned(),
        Value::Number(number) => number_text(number),
        Value::String(text) => repr_str(text),
        Value::Array(items) => format!(
            "[{}]",
            items.iter().map(repr).collect::<Vec<_>>().join(", ")
        ),
        Value::Object(fields) => format!(
            "{{{}}}",
            fields
                .iter()
                .map(|(key, field)| format!("{}: {}", repr_str(key), repr(field)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Returns `text` as Python's `repr` writes a string: in single quotes, or in double quotes
/// when it holds a single quote and no double quote.
pub(crate) fn repr_str(text: &str) -> String {
    let quote = if text.contains('\'') && !text.contains('"') {
        '"'
    } else {
        '\''
    };
    let mut out = String::from(quote);
    for character in text.chars() {
        match character {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ if character == quote => {
                out.push('\\');
                out.push(character);
            }
            '\0'..='\u{1f}' | '\u{7f}'..='\u{9f}' => {
                _ = write!(out, "\\x{:02x}", u32::from(character));
            }
            _ => out.push(character),
        }
    }
    out.push(quote);
    out
}

/// Returns `value` as Python's `str` writes it: a string as it is, and any other value as
/// [`repr`] writes it.
pub(crate) fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => repr(other),
    }
}

/// Returns whether Python counts `value` as true: anything but null, false, zero, an empty
/// string, an empty array and an empty object.
pub(crate) fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().is_some_and(|number| number != 0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(fields) => !fields.is_empty(),
    }
}

/// Orders two values as Python's `sorted` orders two values of one type: numbers and booleans
/// by value, strings by code point, and arrays item by item.
///
/// Python fails to order values of different types, and this function orders them by type
/// instead, so that it is a total order.
pub(crate) fn compare(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::String(left), Value::String(right)) => left.cmp(right),
        (Value::Array(left), Value::Array(right)) => left
            .iter()
            .zip(right)
            .map(|(one, other)| compare(one, other))
            .find(|order| order.is_ne())
            .unwrap_or_else(|| left.len().cmp(&right.len())),
        _ => match (integer(left), integer(right)) {
            (Some(left), Some(right)) => left.cmp(&right),
            _ => match (float(left), float(right)) {
                (Some(left), Some(right)) => left.total_cmp(&right),
                _ => rank(left).cmp(&rank(right)),
            },
        },
    }
}

fn integer(value: &Value) -> Option<i128> {
    match value {
        Value::Bool(flag) => Some(i128::from(*flag)),
        Value::Number(number) => number
            .as_i64()
            .map(i128::from)
            .or_else(|| number.as_u64().map(i128::from)),
        _ => None,
    }
}

fn float(value: &Value) -> Option<f64> {
    match value {
        Value::Bool(flag) => Some(f64::from(u8::from(*flag))),
        Value::Number(number) => number.as_f64(),
        _ => None,
    }
}

fn rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) | Value::Number(_) => 1,
        Value::String(_) => 2,
        Value::Array(_) => 3,
        Value::Object(_) => 4,
    }
}

/// Returns whether Python counts `value` as an `int`: an integer or a boolean.
pub(crate) fn is_int(value: &Value) -> bool {
    integer(value).is_some()
}

fn number_text(number: &Number) -> String {
    match number.as_f64() {
        Some(float) if number.is_f64() => float_repr(float),
        _ => number.to_string(),
    }
}

/// Returns `float` as Python's `repr` writes it: the shortest digits that read back as the
/// same number, in positional notation from 1e-4 up to 1e16, and in scientific notation with
/// a signed exponent of at least two digits outside that range.
fn float_repr(float: f64) -> String {
    if float.is_nan() {
        return "NaN".to_owned();
    }
    if float.is_infinite() {
        return if float > 0.0 { "Infinity" } else { "-Infinity" }.to_owned();
    }
    let scientific = format!("{float:e}");
    let Some((mantissa, exponent)) = scientific.split_once('e') else {
        return scientific;
    };
    let Ok(exponent) = exponent.parse::<i32>() else {
        return scientific;
    };
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(mantissa) => ("-", mantissa),
        None => ("", mantissa),
    };
    let digits: String = mantissa
        .chars()
        .filter(|character| *character != '.')
        .collect();
    let magnitude = exponent.unsigned_abs() as usize;
    if (-4..16).contains(&exponent) {
        if exponent < 0 {
            return format!("{sign}0.{}{digits}", "0".repeat(magnitude - 1));
        }
        let point = magnitude + 1;
        return match digits.get(point..) {
            Some(fraction) if !fraction.is_empty() => {
                format!("{sign}{}.{fraction}", &digits[..point])
            }
            _ => format!(
                "{sign}{digits}{}.0",
                "0".repeat(point.saturating_sub(digits.len()))
            ),
        };
    }
    let (first, rest) = digits.split_at(1);
    let fraction = if rest.is_empty() {
        String::new()
    } else {
        format!(".{rest}")
    };
    let exponent_sign = if exponent < 0 { '-' } else { '+' };
    format!("{sign}{first}{fraction}e{exponent_sign}{magnitude:02}")
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    // Each expected value is what Python 3 writes for the same value.

    #[test]
    fn dumps_sorts_keys_and_escapes_non_ascii() {
        let value = json!({"b": [1, true, null], "a": "é\u{1F600}\"\n\u{7f}"});
        assert_eq!(
            dumps(&value),
            r#"{"a": "\u00e9\ud83d\ude00\"\n\u007f", "b": [1, true, null]}"#
        );
    }

    #[test]
    fn repr_writes_python_literals() {
        let value = json!({"m1": [null, true, false, 3, "it's", "a\"b'c", "\\"]});
        assert_eq!(
            repr(&value),
            r#"{'m1': [None, True, False, 3, "it's", 'a"b\'c', '\\']}"#
        );
    }

    #[test]
    fn floats_read_as_python_writes_them() {
        for (float, written) in [
            (0.0, "0.0"),
            (-0.0, "-0.0"),
            (1.0, "1.0"),
            (123.25, "123.25"),
            (0.0001, "0.0001"),
            (0.00001, "1e-05"),
            (1.5e-7, "1.5e-07"),
            (1e15, "1000000000000000.0"),
            (1e16, "1e+16"),
            (1.2345e20, "1.2345e+20"),
        ] {
            assert_eq!(float_repr(float), written, "{float}");
        }
    }

    #[test]
    fn truthy_counts_empty_values_as_false() {
        for value in [
            json!(null),
            json!(false),
            json!(0),
            json!(""),
            json!([]),
            json!({}),
        ] {
            assert!(!truthy(&value), "{value}");
        }
        for value in [
            json!(true),
            json!(-1),
            json!("x"),
            json!([0]),
            json!({"a": null}),
        ] {
            assert!(truthy(&value), "{value}");
        }
    }

    #[test]
    fn compare_orders_values_of_one_type_as_python() {
        let mut values = vec![json!(10), json!(9), json!(true), json!(-1)];
        values.sort_by(compare);
        assert_eq!(values, vec![json!(-1), json!(true), json!(9), json!(10)]);

        let mut values = vec![json!("b"), json!("B"), json!("a")];
        values.sort_by(compare);
        assert_eq!(values, vec![json!("B"), json!("a"), json!("b")]);

        assert_eq!(compare(&json!([1, 2]), &json!([1, 2, 0])), Ordering::Less);
    }
}
