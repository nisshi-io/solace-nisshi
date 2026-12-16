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

//! Cases for `enum` and `const`, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/enum

use serde_json::json;

use super::{Case, Expected};

/// An `enum` of strings is a string.
pub(crate) fn enum_of_strings_is_a_string() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "color": { "enum": ["red", "amber", "green"] } }
        }),
        vec![vec![json!({"color": "red"})]],
        Expected::Stored {
            data_type: "Struct(\"color\": Utf8)",
            rows: &[
                "+--------------+",
                "| value        |",
                "+--------------+",
                "| {color: red} |",
                "+--------------+",
            ],
        },
    )
}

/// A value that the `enum` does not list is invalid.
pub(crate) fn value_outside_the_enum() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "color": { "enum": ["red", "amber", "green"] } }
        }),
        vec![vec![json!({"color": "blue"})]],
        Expected::InvalidRecord,
    )
}

/// An `enum` of strings, `null` and an integer is JSON text, so a string keeps its quotes.
pub(crate) fn enum_of_mixed_types_is_json_text() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "color": { "enum": ["red", "amber", "green", null, 42] } }
        }),
        vec![vec![
            json!({"color": "red"}),
            json!({"color": null}),
            json!({"color": 42}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"color\": Utf8)",
            rows: &[
                "+----------------+",
                "| value          |",
                "+----------------+",
                "| {color: \"red\"} |",
                "| {color: NULL}  |",
                "| {color: 42}    |",
                "+----------------+",
            ],
        },
    )
}

/// A `const` string is a string column.
pub(crate) fn const_string_is_a_string() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "country": { "const": "United States of America" } }
        }),
        vec![vec![json!({"country": "United States of America"})]],
        Expected::Stored {
            data_type: "Struct(\"country\": Utf8)",
            rows: &[
                "+-------------------------------------+",
                "| value                               |",
                "+-------------------------------------+",
                "| {country: United States of America} |",
                "+-------------------------------------+",
            ],
        },
    )
}

/// A value other than the `const` is invalid.
pub(crate) fn value_other_than_the_const() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "country": { "const": "United States of America" } }
        }),
        vec![vec![json!({"country": "Canada"})]],
        Expected::InvalidRecord,
    )
}
