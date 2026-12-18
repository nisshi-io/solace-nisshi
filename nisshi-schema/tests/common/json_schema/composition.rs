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

//! Cases for `allOf`, `anyOf`, `oneOf` and `not`, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/combining

use serde_json::json;

use super::{Case, Expected};

/// `allOf` of a string and a length is a string.
pub(crate) fn all_of_a_string_and_a_length_is_a_string() -> Case {
    Case::new(
        json!({ "allOf": [{ "type": "string" }, { "maxLength": 5 }] }),
        vec![vec![json!("short")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| short |",
                "+-------+",
            ],
        },
    )
}

/// A value that breaks one schema of `allOf` is invalid.
pub(crate) fn value_that_breaks_one_all_of_schema_is_invalid() -> Case {
    Case::new(
        json!({ "allOf": [{ "type": "string" }, { "maxLength": 5 }] }),
        vec![vec![json!("too long")]],
        Expected::InvalidRecord,
    )
}

/// `allOf` of objects is a struct with the properties of each.
pub(crate) fn all_of_objects_is_a_struct_of_their_properties() -> Case {
    Case::new(
        json!({
            "allOf": [
                { "type": "object", "properties": { "city": { "type": "string" } } },
                { "properties": { "zip": { "type": "integer" } } }
            ]
        }),
        vec![vec![json!({"city": "Washington", "zip": 20500})]],
        Expected::Stored {
            data_type: "Struct(\"city\": Utf8, \"zip\": Int64)",
            rows: &[
                "+--------------------------------+",
                "| value                          |",
                "+--------------------------------+",
                "| {city: Washington, zip: 20500} |",
                "+--------------------------------+",
            ],
        },
    )
}

/// `anyOf` of a string and a number has no single type, so the column holds JSON text.
pub(crate) fn any_of_a_string_or_a_number_is_json_text() -> Case {
    Case::new(
        json!({
            "anyOf": [{ "type": "string", "maxLength": 5 }, { "type": "number", "minimum": 0 }]
        }),
        vec![vec![json!("short"), json!(12)]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+---------+",
                "| value   |",
                "+---------+",
                "| \"short\" |",
                "| 12      |",
                "+---------+",
            ],
        },
    )
}

/// A value that breaks every schema of `anyOf` is invalid.
pub(crate) fn value_that_breaks_every_any_of_schema_is_invalid() -> Case {
    Case::new(
        json!({
            "anyOf": [{ "type": "string", "maxLength": 5 }, { "type": "number", "minimum": 0 }]
        }),
        vec![vec![json!(-5)]],
        Expected::InvalidRecord,
    )
}

/// `oneOf` of two numbers is a number.
pub(crate) fn one_of_numbers_is_a_float() -> Case {
    Case::new(
        json!({
            "oneOf": [{ "type": "number", "multipleOf": 5 }, { "type": "number", "multipleOf": 3 }]
        }),
        vec![vec![json!(10), json!(9)]],
        Expected::Stored {
            data_type: "Float64",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 10.0  |",
                "| 9.0   |",
                "+-------+",
            ],
        },
    )
}

/// A value that matches more than one schema of `oneOf` is invalid.
pub(crate) fn value_that_matches_two_one_of_schemas_is_invalid() -> Case {
    Case::new(
        json!({
            "oneOf": [{ "type": "number", "multipleOf": 5 }, { "type": "number", "multipleOf": 3 }]
        }),
        vec![vec![json!(15)]],
        Expected::InvalidRecord,
    )
}

/// `oneOf` of a type and `null` is that type, as a nullable column.
pub(crate) fn one_of_a_type_or_null_is_that_type() -> Case {
    Case::new(
        json!({ "oneOf": [{ "type": "string" }, { "type": "null" }] }),
        vec![vec![json!("a"), json!(null)]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| a     |",
                "| NULL  |",
                "+-------+",
            ],
        },
    )
}

/// `not` says what a value is not, so the column holds JSON text.
pub(crate) fn not_is_json_text() -> Case {
    Case::new(
        json!({ "not": { "type": "string" } }),
        vec![vec![json!(42), json!({"key": "value"})]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-----------------+",
                "| value           |",
                "+-----------------+",
                "| 42              |",
                "| {\"key\":\"value\"} |",
                "+-----------------+",
            ],
        },
    )
}

/// A value that matches the schema of `not` is invalid.
pub(crate) fn value_that_matches_not_is_invalid() -> Case {
    Case::new(
        json!({ "not": { "type": "string" } }),
        vec![vec![json!("I am a string")]],
        Expected::InvalidRecord,
    )
}

/// Each `anyOf` branch allows the properties that it does not declare, with any value, so the
/// second branch accepts a string `x` that the first declares as an integer. Each property is JSON
/// text.
pub(crate) fn any_of_branches_that_allow_other_properties() -> Case {
    Case::new(
        json!({
            "anyOf": [
                { "type": "object", "properties": { "x": { "type": "integer" } }, "required": ["x"] },
                { "type": "object", "properties": { "y": { "type": "boolean" } }, "required": ["y"] }
            ]
        }),
        vec![vec![json!({ "x": "plain", "y": true }), json!({ "x": 1 })]],
        Expected::Stored {
            data_type: "Struct(\"x\": Utf8, \"y\": Utf8)",
            rows: &[
                "+-----------------------+",
                "| value                 |",
                "+-----------------------+",
                "| {x: \"plain\", y: true} |",
                "| {x: 1, y: NULL}       |",
                "+-----------------------+",
            ],
        },
    )
}

/// Each `anyOf` branch forbids the properties that it does not declare, so `x` is an integer and
/// `y` a boolean wherever they appear.
pub(crate) fn any_of_branches_that_forbid_other_properties() -> Case {
    Case::new(
        json!({
            "anyOf": [
                {
                    "type": "object",
                    "properties": { "x": { "type": "integer" } },
                    "additionalProperties": false
                },
                {
                    "type": "object",
                    "properties": { "y": { "type": "boolean" } },
                    "additionalProperties": false
                }
            ]
        }),
        vec![vec![json!({ "x": 1 }), json!({ "y": true })]],
        Expected::Stored {
            data_type: "Struct(\"x\": Int64, \"y\": Boolean)",
            rows: &[
                "+--------------------+",
                "| value              |",
                "+--------------------+",
                "| {x: 1, y: NULL}    |",
                "| {x: NULL, y: true} |",
                "+--------------------+",
            ],
        },
    )
}

/// `unevaluatedProperties` allows string properties beside those that `allOf` declares, which a
/// struct would drop, so the value is JSON text.
pub(crate) fn unevaluated_properties_beside_all_of() -> Case {
    Case::new(
        json!({
            "allOf": [{ "type": "object", "properties": { "id": { "type": "integer" } } }],
            "unevaluatedProperties": { "type": "string" }
        }),
        vec![vec![json!({ "id": 1, "note": "keep" })]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+------------------------+",
                "| value                  |",
                "+------------------------+",
                "| {\"id\":1,\"note\":\"keep\"} |",
                "+------------------------+",
            ],
        },
    )
}

/// An `allOf` branch without a `type` applies `patternProperties` to an object, which then holds
/// keys that no struct declares, so the object is JSON text with every property.
pub(crate) fn all_of_branch_of_pattern_properties_is_json_text() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "id": { "type": "integer" } },
            "allOf": [{ "patternProperties": { "^x-": { "type": "string" } } }]
        }),
        vec![vec![json!({"id": 1, "x-name": "A"})]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-----------------------+",
                "| value                 |",
                "+-----------------------+",
                "| {\"id\":1,\"x-name\":\"A\"} |",
                "+-----------------------+",
            ],
        },
    )
}
