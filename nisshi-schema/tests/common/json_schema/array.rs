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

//! Cases for array keywords: <https://json-schema.org/understanding-json-schema/reference/array>.

use serde_json::json;

use super::{Case, Expected};

/// `items` declares a list of items of that schema.
pub(crate) fn items() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "number" } }),
        vec![vec![json!([1, 2, 3, 4, 5]), json!([])]],
        Expected::Stored {
            data_type: "List(Float64, field: 'element')",
            rows: &[
                "+---------------------------+",
                "| value                     |",
                "+---------------------------+",
                "| [1.0, 2.0, 3.0, 4.0, 5.0] |",
                "| []                        |",
                "+---------------------------+",
            ],
        },
    )
}

/// An item that breaks `items` is invalid.
pub(crate) fn item_of_the_wrong_type() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "number" } }),
        vec![vec![json!([1, 2, "3", 4, 5])]],
        Expected::InvalidRecord,
    )
}

/// An array without `items` holds any values, so each item is JSON text.
pub(crate) fn any_items() -> Case {
    Case::new(
        json!({ "type": "array" }),
        vec![vec![json!([3, "different", {"types": "of values"}])]],
        Expected::Stored {
            data_type: "List(Utf8, field: 'element')",
            rows: &[
                "+-----------------------------------------+",
                "| value                                   |",
                "+-----------------------------------------+",
                "| [3, \"different\", {\"types\":\"of values\"}] |",
                "+-----------------------------------------+",
            ],
        },
    )
}

/// A tuple gives each position its own schema, so the array is JSON text.
pub(crate) fn prefix_items() -> Case {
    Case::new(
        json!({
            "type": "array",
            "prefixItems": [
                { "type": "number" },
                { "type": "string" },
                { "enum": ["Street", "Avenue", "Boulevard"] },
                { "enum": ["NW", "NE", "SW", "SE"] }
            ]
        }),
        vec![vec![json!([1600, "Pennsylvania", "Avenue", "NW"])]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------------------------------------+",
                "| value                               |",
                "+-------------------------------------+",
                "| [1600,\"Pennsylvania\",\"Avenue\",\"NW\"] |",
                "+-------------------------------------+",
            ],
        },
    )
}

/// `items: false` after `prefixItems` forbids more items, and the tuple is still JSON text.
pub(crate) fn prefix_items_with_items_false() -> Case {
    Case::new(
        json!({
            "type": "array",
            "prefixItems": [
                { "type": "number" },
                { "type": "string" },
                { "enum": ["Street", "Avenue", "Boulevard"] },
                { "enum": ["NW", "NE", "SW", "SE"] }
            ],
            "items": false
        }),
        vec![vec![json!([1600, "Pennsylvania", "Avenue", "NW"])]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------------------------------------+",
                "| value                               |",
                "+-------------------------------------+",
                "| [1600,\"Pennsylvania\",\"Avenue\",\"NW\"] |",
                "+-------------------------------------+",
            ],
        },
    )
}

/// An item after the tuple is invalid under `items: false`.
pub(crate) fn item_beyond_the_tuple() -> Case {
    Case::new(
        json!({
            "type": "array",
            "prefixItems": [
                { "type": "number" },
                { "type": "string" },
                { "enum": ["Street", "Avenue", "Boulevard"] },
                { "enum": ["NW", "NE", "SW", "SE"] }
            ],
            "items": false
        }),
        vec![vec![json!([
            1600,
            "Pennsylvania",
            "Avenue",
            "NW",
            "Washington"
        ])]],
        Expected::InvalidRecord,
    )
}

/// `unevaluatedItems: false` closes a tuple, which is JSON text.
pub(crate) fn unevaluated_items_false() -> Case {
    Case::new(
        json!({
            "prefixItems": [{ "type": "string" }, { "type": "number" }],
            "unevaluatedItems": false
        }),
        vec![vec![json!(["foo", 42])]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+------------+",
                "| value      |",
                "+------------+",
                "| [\"foo\",42] |",
                "+------------+",
            ],
        },
    )
}

/// `contains` constrains some items only, so the items have no single type and each is JSON text.
pub(crate) fn contains() -> Case {
    Case::new(
        json!({ "type": "array", "contains": { "type": "number" } }),
        vec![vec![json!(["life", "universe", "everything", 42])]],
        Expected::Stored {
            data_type: "List(Utf8, field: 'element')",
            rows: &[
                "+----------------------------------------+",
                "| value                                  |",
                "+----------------------------------------+",
                "| [\"life\", \"universe\", \"everything\", 42] |",
                "+----------------------------------------+",
            ],
        },
    )
}

/// An array without an item that matches `contains` is invalid.
pub(crate) fn contains_nothing_that_matches() -> Case {
    Case::new(
        json!({ "type": "array", "contains": { "type": "number" } }),
        vec![vec![json!(["life", "universe", "everything", "forty-two"])]],
        Expected::InvalidRecord,
    )
}

/// `minContains` and `maxContains` count the items that match `contains`.
pub(crate) fn min_and_max_contains() -> Case {
    Case::new(
        json!({
            "type": "array",
            "items": { "type": ["string", "number"] },
            "contains": { "type": "number" },
            "minContains": 2,
            "maxContains": 3
        }),
        vec![vec![json!(["apple", "orange", 2, 4])]],
        Expected::Stored {
            data_type: "List(Utf8, field: 'element')",
            rows: &[
                "+---------------------------+",
                "| value                     |",
                "+---------------------------+",
                "| [\"apple\", \"orange\", 2, 4] |",
                "+---------------------------+",
            ],
        },
    )
}

/// `uniqueItems` constrains a list, and leaves it a list.
pub(crate) fn unique_items() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "integer" }, "uniqueItems": true }),
        vec![vec![json!([1, 2, 3, 4, 5])]],
        Expected::Stored {
            data_type: "List(Int64, field: 'element')",
            rows: &[
                "+-----------------+",
                "| value           |",
                "+-----------------+",
                "| [1, 2, 3, 4, 5] |",
                "+-----------------+",
            ],
        },
    )
}

/// A repeated item is invalid under `uniqueItems`.
pub(crate) fn repeated_item() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "integer" }, "uniqueItems": true }),
        vec![vec![json!([1, 2, 3, 3, 4])]],
        Expected::InvalidRecord,
    )
}

/// `minItems` and `maxItems` constrain a list, and leave it a list.
pub(crate) fn length() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "integer" }, "minItems": 2, "maxItems": 3 }),
        vec![vec![json!([1, 2])]],
        Expected::Stored {
            data_type: "List(Int64, field: 'element')",
            rows: &[
                "+--------+",
                "| value  |",
                "+--------+",
                "| [1, 2] |",
                "+--------+",
            ],
        },
    )
}

pub(crate) fn list_of_lists() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "matrix": {
                    "type": "array",
                    "items": { "type": "array", "items": { "type": "integer" } }
                }
            }
        }),
        vec![vec![json!({ "matrix": [[1, 2], [3]] })]],
        Expected::Stored {
            data_type: "Struct(\"matrix\": List(List(Int64, field: 'element'), field: 'element'))",
            rows: &[
                "+-------------------------+",
                "| value                   |",
                "+-------------------------+",
                "| {matrix: [[1, 2], [3]]} |",
                "+-------------------------+",
            ],
        },
    )
}

/// Items that may be of several types are each the JSON text of the item, so a string keeps its
/// quotes.
pub(crate) fn items_of_several_types() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": ["integer", "string"] } }),
        vec![vec![json!([1, "abc"])]],
        Expected::Stored {
            data_type: "List(Utf8, field: 'element')",
            rows: &[
                "+------------+",
                "| value      |",
                "+------------+",
                "| [1, \"abc\"] |",
                "+------------+",
            ],
        },
    )
}

/// `items` without `"type": "array"` applies to an array only, and accepts any other value, so a
/// batch of a number and an array is JSON text.
pub(crate) fn items_without_a_type_accept_any_value() -> Case {
    Case::new(
        json!({ "items": { "type": "integer" } }),
        vec![vec![json!(42), json!([1, 2])]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 42    |",
                "| [1,2] |",
                "+-------+",
            ],
        },
    )
}
