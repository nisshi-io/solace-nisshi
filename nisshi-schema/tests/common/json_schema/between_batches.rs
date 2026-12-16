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

//! Cases that store several batches, or several schemas, of one topic in one table.

use serde_json::json;

use super::{Case, Expected, Version};

/// A later schema declares a property as a `number` where the table holds it as an integer. The
/// lake refuses the batch, instead of storing a float in an integer column.
pub(crate) fn integer_property_that_becomes_a_number() -> Case {
    let score = |score_type: &str| {
        json!({
            "type": "object",
            "properties": { "score": { "type": score_type } }
        })
    };

    Case {
        versions: vec![
            Version {
                value_schema: score("integer"),
                batches: vec![vec![json!({ "score": 40 })]],
            },
            Version {
                value_schema: score("number"),
                batches: vec![vec![json!({ "score": 40.5 })]],
            },
        ],
        expected: Expected::ColumnTypeMismatch {
            column: "value.score",
        },
    }
}

/// A batch of integers, then a batch with a float, in a `number` property. Both batches store the
/// property as a float, so the second batch matches the table that the first one created.
pub(crate) fn integers_then_floats_in_a_number_property() -> Case {
    Case::new(
        json!({ "type": "object", "properties": { "score": { "type": "number" } } }),
        vec![
            vec![json!({ "score": 40 }), json!({ "score": 41 })],
            vec![json!({ "score": 40.5 })],
        ],
        Expected::Stored {
            data_type: "Struct(\"score\": Float64)",
            rows: &[
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| {score: 40.0} |",
                "| {score: 41.0} |",
                "| {score: 40.5} |",
                "+---------------+",
            ],
        },
    )
}

/// A batch that holds only nulls in a nullable property, then a batch with a string. The first
/// batch already gives the property the string type that its schema declares.
pub(crate) fn null_then_string_in_a_nullable_property() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "name": { "type": ["string", "null"] } }
        }),
        vec![
            vec![json!({ "name": null })],
            vec![json!({ "name": "alice" })],
        ],
        Expected::Stored {
            data_type: "Struct(\"name\": Utf8)",
            rows: &[
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| {name: NULL}  |",
                "| {name: alice} |",
                "+---------------+",
            ],
        },
    )
}

/// A batch whose values leave out an optional property, then a batch that holds it. The first
/// batch already has a column for the property, holding nulls.
pub(crate) fn optional_property_left_out_then_present() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "email": { "type": "string" }
            },
            "required": ["name"]
        }),
        vec![
            vec![json!({ "name": "alice" })],
            vec![json!({ "name": "bob", "email": "bob@example.com" })],
        ],
        Expected::Stored {
            data_type: "Struct(\"email\": Utf8, \"name\": Utf8)",
            rows: &[
                "+-------------------------------------+",
                "| value                               |",
                "+-------------------------------------+",
                "| {email: NULL, name: alice}          |",
                "| {email: bob@example.com, name: bob} |",
                "+-------------------------------------+",
            ],
        },
    )
}
