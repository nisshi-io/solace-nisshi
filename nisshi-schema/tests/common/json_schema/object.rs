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

//! Cases for object keywords, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/object

use serde_json::json;

use super::{Case, Expected};

/// `properties` declares a struct of those properties. An `enum` of strings is a string.
pub(crate) fn properties_declare_a_struct() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "number" },
                "street_name": { "type": "string" },
                "street_type": { "enum": ["Street", "Avenue", "Boulevard"] }
            }
        }),
        vec![vec![
            json!({"number": 1600, "street_name": "Pennsylvania", "street_type": "Avenue"}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"number\": Float64, \"street_name\": Utf8, \"street_type\": Utf8)",
            rows: &[
                "+------------------------------------------------------------------+",
                "| value                                                            |",
                "+------------------------------------------------------------------+",
                "| {number: 1600.0, street_name: Pennsylvania, street_type: Avenue} |",
                "+------------------------------------------------------------------+",
            ],
        },
    )
}

/// A property whose value breaks its schema is invalid.
pub(crate) fn property_of_the_wrong_type_is_invalid() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "number" },
                "street_name": { "type": "string" },
                "street_type": { "enum": ["Street", "Avenue", "Boulevard"] }
            }
        }),
        vec![vec![
            json!({"number": "1600", "street_name": "Pennsylvania", "street_type": "Avenue"}),
        ]],
        Expected::InvalidRecord,
    )
}

/// A struct holds only the properties that the schema declares. The schema allows other keys, and
/// the lake does not store them.
pub(crate) fn undeclared_property_is_dropped() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "number" },
                "street_name": { "type": "string" },
                "street_type": { "enum": ["Street", "Avenue", "Boulevard"] }
            }
        }),
        vec![vec![json!({
            "number": 1600,
            "street_name": "Pennsylvania",
            "street_type": "Avenue",
            "direction": "NW"
        })]],
        Expected::Stored {
            data_type: "Struct(\"number\": Float64, \"street_name\": Utf8, \"street_type\": Utf8)",
            rows: &[
                "+------------------------------------------------------------------+",
                "| value                                                            |",
                "+------------------------------------------------------------------+",
                "| {number: 1600.0, street_name: Pennsylvania, street_type: Avenue} |",
                "+------------------------------------------------------------------+",
            ],
        },
    )
}

/// `additionalProperties: false` keeps the struct, and a key it does not declare is invalid.
pub(crate) fn additional_properties_false_keeps_the_struct() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "number" },
                "street_name": { "type": "string" },
                "street_type": { "enum": ["Street", "Avenue", "Boulevard"] }
            },
            "additionalProperties": false
        }),
        vec![vec![
            json!({"number": 1600, "street_name": "Pennsylvania", "street_type": "Avenue"}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"number\": Float64, \"street_name\": Utf8, \"street_type\": Utf8)",
            rows: &[
                "+------------------------------------------------------------------+",
                "| value                                                            |",
                "+------------------------------------------------------------------+",
                "| {number: 1600.0, street_name: Pennsylvania, street_type: Avenue} |",
                "+------------------------------------------------------------------+",
            ],
        },
    )
}

/// A key that the schema does not declare is invalid under `additionalProperties: false`.
pub(crate) fn forbidden_additional_property_is_invalid() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "number" },
                "street_name": { "type": "string" },
                "street_type": { "enum": ["Street", "Avenue", "Boulevard"] }
            },
            "additionalProperties": false
        }),
        vec![vec![json!({
            "number": 1600,
            "street_name": "Pennsylvania",
            "street_type": "Avenue",
            "direction": "NW"
        })]],
        Expected::InvalidRecord,
    )
}

/// A schema for keys that `properties` does not name makes the object JSON text, so the lake keeps
/// those keys.
pub(crate) fn additional_properties_beside_properties_are_json_text() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "number" },
                "street_name": { "type": "string" },
                "street_type": { "enum": ["Street", "Avenue", "Boulevard"] }
            },
            "additionalProperties": { "type": "string" }
        }),
        vec![vec![json!({
            "number": 1600,
            "street_name": "Pennsylvania",
            "street_type": "Avenue",
            "direction": "NW"
        })]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+--------------------------------------------------------------------------------------+",
                "| value                                                                                |",
                "+--------------------------------------------------------------------------------------+",
                "| {\"direction\":\"NW\",\"number\":1600,\"street_name\":\"Pennsylvania\",\"street_type\":\"Avenue\"} |",
                "+--------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// An object with only `additionalProperties` is a map from each key to a value of that schema.
pub(crate) fn additional_properties_alone_are_a_map() -> Case {
    Case::new(
        json!({ "type": "object", "additionalProperties": { "type": "integer" } }),
        vec![vec![json!({"a": 1, "b": 2}), json!({})]],
        Expected::Stored {
            data_type: "Map(\"key_value\": non-null Struct(\"key\": non-null Utf8, \"value\": Int64), unsorted)",
            rows: &[
                "+--------------+",
                "| value        |",
                "+--------------+",
                "| {a: 1, b: 2} |",
                "| {}           |",
                "+--------------+",
            ],
        },
    )
}

/// `patternProperties` gives each key its own schema, so the object is JSON text.
pub(crate) fn pattern_properties_are_json_text() -> Case {
    Case::new(
        json!({
            "type": "object",
            "patternProperties": { "^S_": { "type": "string" }, "^I_": { "type": "integer" } }
        }),
        vec![vec![json!({"S_25": "This is a string", "I_0": 42})]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+--------------------------------------+",
                "| value                                |",
                "+--------------------------------------+",
                "| {\"I_0\":42,\"S_25\":\"This is a string\"} |",
                "+--------------------------------------+",
            ],
        },
    )
}

/// A key that matches a pattern takes that pattern's schema.
pub(crate) fn pattern_property_of_the_wrong_type_is_invalid() -> Case {
    Case::new(
        json!({
            "type": "object",
            "patternProperties": { "^S_": { "type": "string" }, "^I_": { "type": "integer" } }
        }),
        vec![vec![json!({"S_0": 42})]],
        Expected::InvalidRecord,
    )
}

/// `unevaluatedProperties: false` sees the properties of `allOf`, and the struct holds the
/// properties of both.
pub(crate) fn unevaluated_properties_false_keeps_the_properties_of_all_of() -> Case {
    Case::new(
        json!({
            "allOf": [
                {
                    "type": "object",
                    "properties": {
                        "street_address": { "type": "string" },
                        "city": { "type": "string" },
                        "state": { "type": "string" }
                    },
                    "required": ["street_address", "city", "state"]
                }
            ],
            "properties": { "type": { "enum": ["residential", "business"] } },
            "required": ["type"],
            "unevaluatedProperties": false
        }),
        vec![vec![json!({
            "street_address": "1600 Pennsylvania Avenue NW",
            "city": "Washington",
            "state": "DC",
            "type": "business"
        })]],
        Expected::Stored {
            data_type: "Struct(\"city\": Utf8, \"state\": Utf8, \"street_address\": Utf8, \"type\": Utf8)",
            rows: &[
                "+--------------------------------------------------------------------------------------------+",
                "| value                                                                                      |",
                "+--------------------------------------------------------------------------------------------+",
                "| {city: Washington, state: DC, street_address: 1600 Pennsylvania Avenue NW, type: business} |",
                "+--------------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// A value may leave out a property that is not required, and the column holds a null for it.
pub(crate) fn property_left_out_is_a_null() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "name": { "type": "string" }, "email": { "type": "string" } },
            "required": ["name"]
        }),
        vec![vec![json!({"name": "William Shakespeare"})]],
        Expected::Stored {
            data_type: "Struct(\"email\": Utf8, \"name\": Utf8)",
            rows: &[
                "+------------------------------------------+",
                "| value                                    |",
                "+------------------------------------------+",
                "| {email: NULL, name: William Shakespeare} |",
                "+------------------------------------------+",
            ],
        },
    )
}

/// A value that leaves out a required property is invalid.
pub(crate) fn required_property_left_out_is_invalid() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "name": { "type": "string" }, "email": { "type": "string" } },
            "required": ["name", "email"]
        }),
        vec![vec![json!({"name": "William Shakespeare"})]],
        Expected::InvalidRecord,
    )
}

/// `propertyNames` constrains the keys of an object that declares no properties, so the object is
/// JSON text.
pub(crate) fn property_names_alone_are_json_text() -> Case {
    Case::new(
        json!({ "type": "object", "propertyNames": { "pattern": "^[A-Za-z_][A-Za-z0-9_]*$" } }),
        vec![vec![json!({"_a_proper_token_001": "value"})]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+---------------------------------+",
                "| value                           |",
                "+---------------------------------+",
                "| {\"_a_proper_token_001\":\"value\"} |",
                "+---------------------------------+",
            ],
        },
    )
}

/// A key that breaks `propertyNames` is invalid.
pub(crate) fn property_name_that_breaks_the_pattern_is_invalid() -> Case {
    Case::new(
        json!({ "type": "object", "propertyNames": { "pattern": "^[A-Za-z_][A-Za-z0-9_]*$" } }),
        vec![vec![json!({"001 invalid": "value"})]],
        Expected::InvalidRecord,
    )
}

/// `minProperties` and `maxProperties` constrain the number of keys, and leave a map a map.
pub(crate) fn property_count_limits_leave_a_map_a_map() -> Case {
    Case::new(
        json!({
            "type": "object",
            "additionalProperties": { "type": "integer" },
            "minProperties": 2,
            "maxProperties": 3
        }),
        vec![vec![json!({"a": 0, "b": 1})]],
        Expected::Stored {
            data_type: "Map(\"key_value\": non-null Struct(\"key\": non-null Utf8, \"value\": Int64), unsorted)",
            rows: &[
                "+--------------+",
                "| value        |",
                "+--------------+",
                "| {a: 0, b: 1} |",
                "+--------------+",
            ],
        },
    )
}

/// `properties` without `"type": "object"` applies to an object only, and accepts any other value,
/// so a batch of a string and an object is JSON text.
pub(crate) fn properties_without_a_type_accept_any_value() -> Case {
    Case::new(
        json!({ "properties": { "x": { "type": "integer" } } }),
        vec![vec![json!("hello"), json!({ "x": 1 })]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+---------+",
                "| value   |",
                "+---------+",
                "| \"hello\" |",
                "| {\"x\":1} |",
                "+---------+",
            ],
        },
    )
}
