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

//! Cases for each type, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/type

use serde_json::json;

use super::{Case, Expected};

pub(crate) fn array_of_strings_is_a_list_of_strings() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "string" } }),
        vec![vec![json!(["a", "b"]), json!([])]],
        Expected::Stored {
            data_type: "List(Utf8, field: 'element')",
            rows: &[
                "+--------+",
                "| value  |",
                "+--------+",
                "| [a, b] |",
                "| []     |",
                "+--------+",
            ],
        },
    )
}

pub(crate) fn booleans_are_a_boolean_column() -> Case {
    Case::new(
        json!({ "type": "boolean" }),
        vec![vec![json!(true), json!(false)]],
        Expected::Stored {
            data_type: "Boolean",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| true  |",
                "| false |",
                "+-------+",
            ],
        },
    )
}

pub(crate) fn integers_are_an_integer_column() -> Case {
    Case::new(
        json!({ "type": "integer" }),
        vec![vec![json!(42), json!(-1), json!(i64::MAX)]],
        Expected::Stored {
            data_type: "Int64",
            rows: &[
                "+---------------------+",
                "| value               |",
                "+---------------------+",
                "| 42                  |",
                "| -1                  |",
                "| 9223372036854775807 |",
                "+---------------------+",
            ],
        },
    )
}

pub(crate) fn numbers_with_fractions_are_a_float_column() -> Case {
    Case::new(
        json!({ "type": "number" }),
        vec![vec![json!(5.5), json!(2.99792458e8)]],
        Expected::Stored {
            data_type: "Float64",
            rows: &[
                "+-------------+",
                "| value       |",
                "+-------------+",
                "| 5.5         |",
                "| 299792458.0 |",
                "+-------------+",
            ],
        },
    )
}

pub(crate) fn object_is_a_struct() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "integer" },
                "street_name": { "type": "string" }
            }
        }),
        vec![vec![
            json!({ "number": 1600, "street_name": "Pennsylvania" }),
            json!({ "number": 24, "street_name": "Sussex" }),
        ]],
        Expected::Stored {
            data_type: "Struct(\"number\": Int64, \"street_name\": Utf8)",
            rows: &[
                "+-------------------------------------------+",
                "| value                                     |",
                "+-------------------------------------------+",
                "| {number: 1600, street_name: Pennsylvania} |",
                "| {number: 24, street_name: Sussex}         |",
                "+-------------------------------------------+",
            ],
        },
    )
}

pub(crate) fn objects_in_an_array_are_a_list_of_structs() -> Case {
    Case::new(
        json!({
            "type": "array",
            "items": {
                "type": "object",
                "properties": { "quantity": { "type": "integer" } }
            }
        }),
        vec![vec![json!([{ "quantity": 6 }, { "quantity": 11 }])]],
        Expected::Stored {
            data_type: "List(Struct(\"quantity\": Int64), field: 'element')",
            rows: &[
                "+---------------------------------+",
                "| value                           |",
                "+---------------------------------+",
                "| [{quantity: 6}, {quantity: 11}] |",
                "+---------------------------------+",
            ],
        },
    )
}

pub(crate) fn strings_are_a_string_column() -> Case {
    Case::new(
        json!({ "type": "string" }),
        vec![vec![json!("Déjà vu"), json!("")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+---------+",
                "| value   |",
                "+---------+",
                "| Déjà vu |",
                "|         |",
                "+---------+",
            ],
        },
    )
}

/// A property that is always null is a column of JSON text that holds nulls, because neither lake
/// has a type for nulls alone.
pub(crate) fn property_that_is_always_null_is_json_text() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "nothing": { "type": "null" }, "id": { "type": "integer" } }
        }),
        vec![vec![json!({"nothing": null, "id": 1})]],
        Expected::Stored {
            data_type: "Struct(\"id\": Int64, \"nothing\": Utf8)",
            rows: &[
                "+------------------------+",
                "| value                  |",
                "+------------------------+",
                "| {id: 1, nothing: NULL} |",
                "+------------------------+",
            ],
        },
    )
}

/// JSON Schema counts `1.0` as an integer, so an `integer` column stores it as 1.
pub(crate) fn integer_with_a_zero_fraction_is_an_integer() -> Case {
    Case::new(
        json!({ "type": "integer" }),
        vec![vec![json!(1.0), json!(-1), json!(42)]],
        Expected::Stored {
            data_type: "Int64",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 1     |",
                "| -1    |",
                "| 42    |",
                "+-------+",
            ],
        },
    )
}

/// A number with a fraction is not an integer.
pub(crate) fn float_in_an_integer_property_is_invalid() -> Case {
    Case::new(
        json!({ "type": "integer" }),
        vec![vec![json!(2.5)]],
        Expected::InvalidRecord,
    )
}

/// A string is not a number, even when it holds digits.
pub(crate) fn string_in_a_number_property_is_invalid() -> Case {
    Case::new(
        json!({ "type": "number" }),
        vec![vec![json!("42")]],
        Expected::InvalidRecord,
    )
}

/// A type list of a type and `null` is that type, and a null is stored as a null.
pub(crate) fn nullable_integer_holds_a_null() -> Case {
    Case::new(
        json!({ "type": ["integer", "null"] }),
        vec![vec![json!(7), json!(null)]],
        Expected::Stored {
            data_type: "Int64",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 7     |",
                "| NULL  |",
                "+-------+",
            ],
        },
    )
}

/// A type list of a string and a number has no single type, so the column holds JSON text.
pub(crate) fn string_or_number_is_json_text() -> Case {
    Case::new(
        json!({ "type": ["number", "string"] }),
        vec![vec![json!(42), json!("Life, the universe, and everything")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+--------------------------------------+",
                "| value                                |",
                "+--------------------------------------+",
                "| 42                                   |",
                "| \"Life, the universe, and everything\" |",
                "+--------------------------------------+",
            ],
        },
    )
}

/// An empty schema accepts any value, so the column holds JSON text.
pub(crate) fn empty_schema_is_json_text() -> Case {
    Case::new(
        json!({}),
        vec![vec![
            json!(1),
            json!("two"),
            json!({"three": 3}),
            json!([4]),
            json!(null),
        ]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------------+",
                "| value       |",
                "+-------------+",
                "| 1           |",
                "| \"two\"       |",
                "| {\"three\":3} |",
                "| [4]         |",
                "| NULL        |",
                "+-------------+",
            ],
        },
    )
}

/// The schema `true` accepts any value, as an empty schema does.
pub(crate) fn schema_true_is_json_text() -> Case {
    Case::new(
        json!(true),
        vec![vec![json!(false), json!(0.5)]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| false |",
                "| 0.5   |",
                "+-------+",
            ],
        },
    )
}

/// A string is not a boolean, even `"true"`.
pub(crate) fn string_in_a_boolean_property_is_invalid() -> Case {
    Case::new(
        json!({ "type": "boolean" }),
        vec![vec![json!("true")]],
        Expected::InvalidRecord,
    )
}

/// A list in an object is a list field of the struct.
pub(crate) fn list_in_an_object_is_a_list_field() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "tags": { "type": "array", "items": { "type": "string" } }
            }
        }),
        vec![vec![json!({ "name": "Elizabeth", "tags": ["queen"] })]],
        Expected::Stored {
            data_type: "Struct(\"name\": Utf8, \"tags\": List(Utf8, field: 'element'))",
            rows: &[
                "+----------------------------------+",
                "| value                            |",
                "+----------------------------------+",
                "| {name: Elizabeth, tags: [queen]} |",
                "+----------------------------------+",
            ],
        },
    )
}

/// An empty string, an empty list and `false` are values, so a lake stores them, not a null.
pub(crate) fn null_differs_from_an_empty_value() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": ["string", "null"] },
                "tags": { "type": ["array", "null"], "items": { "type": "string" } },
                "active": { "type": ["boolean", "null"] }
            }
        }),
        vec![vec![
            json!({ "name": "", "tags": [], "active": false }),
            json!({ "name": null, "tags": null, "active": null }),
            json!({}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"active\": Boolean, \"name\": Utf8, \"tags\": List(Utf8, field: 'element'))",
            rows: &[
                "+----------------------------------------+",
                "| value                                  |",
                "+----------------------------------------+",
                "| {active: false, name: , tags: []}      |",
                "| {active: NULL, name: NULL, tags: NULL} |",
                "| {active: NULL, name: NULL, tags: NULL} |",
                "+----------------------------------------+",
            ],
        },
    )
}

/// The schema gives the column its type, so a batch whose records only hold null for a property,
/// or leave it out, still has a string column for it.
pub(crate) fn nullable_property_that_is_only_null_or_left_out() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "name": { "type": ["string", "null"] } }
        }),
        vec![vec![json!({ "name": null }), json!({})]],
        Expected::Stored {
            data_type: "Struct(\"name\": Utf8)",
            rows: &[
                "+--------------+",
                "| value        |",
                "+--------------+",
                "| {name: NULL} |",
                "| {name: NULL} |",
                "+--------------+",
            ],
        },
    )
}

pub(crate) fn nullable_object_holds_a_null() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "address": {
                    "type": ["object", "null"],
                    "properties": { "city": { "type": "string" } }
                }
            }
        }),
        vec![vec![
            json!({ "address": { "city": "Cardiff" } }),
            json!({ "address": null }),
            json!({}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"address\": Struct(\"city\": Utf8))",
            rows: &[
                "+----------------------------+",
                "| value                      |",
                "+----------------------------+",
                "| {address: {city: Cardiff}} |",
                "| {address: NULL}            |",
                "| {address: NULL}            |",
                "+----------------------------+",
            ],
        },
    )
}

/// serde_json reads 40 as an integer and 40.5 as a float, and `number` accepts both, so one batch
/// can hold both in a float column.
pub(crate) fn integer_and_float_in_a_number_property_are_floats() -> Case {
    Case::new(
        json!({ "type": "object", "properties": { "score": { "type": "number" } } }),
        vec![vec![json!({ "score": 40 }), json!({ "score": 40.5 })]],
        Expected::Stored {
            data_type: "Struct(\"score\": Float64)",
            rows: &[
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| {score: 40.0} |",
                "| {score: 40.5} |",
                "+---------------+",
            ],
        },
    )
}
