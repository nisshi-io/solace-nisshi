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

//! Cases for `$ref`, `$defs`, `$anchor` and recursion, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/structuring

use serde_json::json;

use super::{Case, Expected};

/// A `$ref` into `$defs` is the definition.
pub(crate) fn ref_to_defs_is_the_definition() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "first_name": { "$ref": "#/$defs/name" },
                "last_name": { "$ref": "#/$defs/name" }
            },
            "required": ["first_name", "last_name"],
            "$defs": { "name": { "type": "string" } }
        }),
        vec![vec![
            json!({"first_name": "Elizabeth", "last_name": "Windsor"}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"first_name\": Utf8, \"last_name\": Utf8)",
            rows: &[
                "+---------------------------------------------+",
                "| value                                       |",
                "+---------------------------------------------+",
                "| {first_name: Elizabeth, last_name: Windsor} |",
                "+---------------------------------------------+",
            ],
        },
    )
}

/// A `$ref` to an `$anchor` is the anchored schema.
pub(crate) fn ref_to_an_anchor_is_the_anchored_schema() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "street": { "$ref": "#street" } },
            "$defs": { "street": { "$anchor": "street", "type": "string" } }
        }),
        vec![vec![json!({"street": "Sussex Drive"})]],
        Expected::Stored {
            data_type: "Struct(\"street\": Utf8)",
            rows: &[
                "+------------------------+",
                "| value                  |",
                "+------------------------+",
                "| {street: Sussex Drive} |",
                "+------------------------+",
            ],
        },
    )
}

/// A recursive `$ref` is JSON text where it recurses, so the lake keeps the whole tree.
pub(crate) fn recursive_ref_is_json_text_where_it_recurses() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "children": { "type": "array", "items": { "$ref": "#" } }
            }
        }),
        vec![vec![json!({
            "name": "Elizabeth",
            "children": [
                { "name": "Charles", "children": [{ "name": "William" }] },
                { "name": "Anne" }
            ]
        })]],
        Expected::Stored {
            data_type: "Struct(\"children\": List(Utf8, field: 'element'), \"name\": Utf8)",
            rows: &[
                "+----------------------------------------------------------------------------------------------------+",
                "| value                                                                                              |",
                "+----------------------------------------------------------------------------------------------------+",
                "| {children: [{\"children\":[{\"name\":\"William\"}],\"name\":\"Charles\"}, {\"name\":\"Anne\"}], name: Elizabeth} |",
                "+----------------------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// A draft 7 schema keeps its definitions in `definitions`.
pub(crate) fn draft_7_ref_to_definitions_is_the_definition() -> Case {
    Case::new(
        json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": { "first_name": { "$ref": "#/definitions/name" } },
            "definitions": { "name": { "type": "string" } }
        }),
        vec![vec![json!({"first_name": "Elizabeth"})]],
        Expected::Stored {
            data_type: "Struct(\"first_name\": Utf8)",
            rows: &[
                "+-------------------------+",
                "| value                   |",
                "+-------------------------+",
                "| {first_name: Elizabeth} |",
                "+-------------------------+",
            ],
        },
    )
}

/// A draft 7 tuple is an `items` array, and is JSON text.
pub(crate) fn draft_7_tuple_is_json_text() -> Case {
    Case::new(
        json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "array",
            "items": [{ "type": "number" }, { "type": "string" }]
        }),
        vec![vec![json!([1600, "Pennsylvania"])]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-----------------------+",
                "| value                 |",
                "+-----------------------+",
                "| [1600,\"Pennsylvania\"] |",
                "+-----------------------+",
            ],
        },
    )
}

/// `entry` has an `$id` of its own, so its `#/$defs/amount` names its own integer definition, not
/// the root's string one.
pub(crate) fn ref_within_a_nested_resource_names_its_own_definition() -> Case {
    Case::new(
        json!({
            "type": "object",
            "$defs": { "amount": { "type": "string" } },
            "properties": {
                "entry": {
                    "$id": "https://example.com/entry",
                    "type": "object",
                    "$defs": { "amount": { "type": "integer" } },
                    "properties": { "cost": { "$ref": "#/$defs/amount" } }
                }
            }
        }),
        vec![vec![json!({ "entry": { "cost": 4 } })]],
        Expected::Stored {
            data_type: "Struct(\"entry\": Struct(\"cost\": Int64))",
            rows: &[
                "+--------------------+",
                "| value              |",
                "+--------------------+",
                "| {entry: {cost: 4}} |",
                "+--------------------+",
            ],
        },
    )
}

/// Draft 4 has no `const`, so the validator ignores it, and the column holds any value as JSON
/// text.
pub(crate) fn draft_4_ignores_const() -> Case {
    Case::new(
        json!({ "$schema": "http://json-schema.org/draft-04/schema#", "const": "foo" }),
        vec![vec![json!(42), json!("foo")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 42    |",
                "| \"foo\" |",
                "+-------+",
            ],
        },
    )
}
