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

//! Cases for conditional keywords, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/conditionals

use serde_json::json;

use super::{Case, Expected};

/// `dependentRequired` makes a property required when another is present, and leaves the struct as
/// `properties` declares it.
pub(crate) fn dependent_required_leaves_the_struct_as_declared() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "credit_card": { "type": "number" },
                "billing_address": { "type": "string" }
            },
            "required": ["name"],
            "dependentRequired": { "credit_card": ["billing_address"] }
        }),
        vec![vec![
            json!({
                "name": "John Doe",
                "credit_card": 5_555_555_555_555_555_i64,
                "billing_address": "555 Debtor's Lane"
            }),
            json!({"name": "John Doe"}),
        ]],
        Expected::Stored {
            data_type: "Struct(\"billing_address\": Utf8, \"credit_card\": Float64, \"name\": Utf8)",
            rows: &[
                "+---------------------------------------------------------------------------------------+",
                "| value                                                                                 |",
                "+---------------------------------------------------------------------------------------+",
                "| {billing_address: 555 Debtor's Lane, credit_card: 5555555555555555.0, name: John Doe} |",
                "| {billing_address: NULL, credit_card: NULL, name: John Doe}                            |",
                "+---------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// A value with the property and without its dependent property is invalid.
pub(crate) fn value_without_its_dependent_required_property_is_invalid() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "credit_card": { "type": "number" },
                "billing_address": { "type": "string" }
            },
            "required": ["name"],
            "dependentRequired": { "credit_card": ["billing_address"] }
        }),
        vec![vec![
            json!({"name": "John Doe", "credit_card": 5_555_555_555_555_555_i64}),
        ]],
        Expected::InvalidRecord,
    )
}

/// A dependent schema adds its properties to the struct, as JSON text: an object without the
/// property that the schema depends on can hold any value in them.
pub(crate) fn dependent_schema_adds_its_properties_as_json_text() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "name": { "type": "string" }, "credit_card": { "type": "number" } },
            "required": ["name"],
            "dependentSchemas": {
                "credit_card": {
                    "properties": { "billing_address": { "type": "string" } },
                    "required": ["billing_address"]
                }
            }
        }),
        vec![vec![json!({
            "name": "John Doe",
            "credit_card": 5_555_555_555_555_555_i64,
            "billing_address": "555 Debtor's Lane"
        })]],
        Expected::Stored {
            data_type: "Struct(\"billing_address\": Utf8, \"credit_card\": Float64, \"name\": Utf8)",
            rows: &[
                "+-----------------------------------------------------------------------------------------+",
                "| value                                                                                   |",
                "+-----------------------------------------------------------------------------------------+",
                "| {billing_address: \"555 Debtor's Lane\", credit_card: 5555555555555555.0, name: John Doe} |",
                "+-----------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// The `then` and `else` branches add their properties to the struct.
pub(crate) fn then_and_else_add_their_properties_to_the_struct() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "street_address": { "type": "string" },
                "country": {
                    "default": "United States of America",
                    "enum": ["United States of America", "Canada"]
                }
            },
            "if": { "properties": { "country": { "const": "United States of America" } } },
            "then": { "properties": { "postal_code": { "pattern": "[0-9]{5}(-[0-9]{4})?" } } },
            "else": {
                "properties": { "postal_code": { "pattern": "[A-Z][0-9][A-Z] [0-9][A-Z][0-9]" } }
            }
        }),
        vec![vec![json!({
            "street_address": "24 Sussex Drive",
            "country": "Canada",
            "postal_code": "K1M 1M4"
        })]],
        Expected::Stored {
            data_type: "Struct(\"country\": Utf8, \"postal_code\": Utf8, \"street_address\": Utf8)",
            rows: &[
                "+----------------------------------------------------------------------------+",
                "| value                                                                      |",
                "+----------------------------------------------------------------------------+",
                "| {country: Canada, postal_code: \"K1M 1M4\", street_address: 24 Sussex Drive} |",
                "+----------------------------------------------------------------------------+",
            ],
        },
    )
}

/// A value that breaks the branch that applies is invalid.
pub(crate) fn value_that_breaks_the_branch_that_applies_is_invalid() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "street_address": { "type": "string" },
                "country": { "enum": ["United States of America", "Canada"] }
            },
            "if": { "properties": { "country": { "const": "United States of America" } } },
            "then": { "properties": { "postal_code": { "pattern": "[0-9]{5}(-[0-9]{4})?" } } },
            "else": {
                "properties": { "postal_code": { "pattern": "[A-Z][0-9][A-Z] [0-9][A-Z][0-9]" } }
            }
        }),
        vec![vec![json!({
            "street_address": "24 Sussex Drive",
            "country": "Canada",
            "postal_code": "10000"
        })]],
        Expected::InvalidRecord,
    )
}

/// A `then` without an `else` requires an integer `x` only of an object with a `flag`. An object
/// without one holds a float in `x`, so the column stays a float.
pub(crate) fn then_narrows_only_the_values_that_meet_the_condition() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "x": { "type": "number" }, "flag": { "type": "boolean" } },
            "if": { "required": ["flag"] },
            "then": { "properties": { "x": { "type": "integer" } } }
        }),
        vec![vec![json!({ "x": 1.5 }), json!({ "flag": true, "x": 2 })]],
        Expected::Stored {
            data_type: "Struct(\"flag\": Boolean, \"x\": Float64)",
            rows: &[
                "+----------------------+",
                "| value                |",
                "+----------------------+",
                "| {flag: NULL, x: 1.5} |",
                "| {flag: true, x: 2.0} |",
                "+----------------------+",
            ],
        },
    )
}

/// A dependent schema requires an integer `x` only of an object with a `flag`. An object without
/// one holds a float in `x`, so the column stays a float.
pub(crate) fn dependent_schema_narrows_only_the_values_with_its_property() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "x": { "type": "number" }, "flag": { "type": "boolean" } },
            "dependentSchemas": { "flag": { "properties": { "x": { "type": "integer" } } } }
        }),
        vec![vec![json!({ "x": 1.5 }), json!({ "flag": true, "x": 2 })]],
        Expected::Stored {
            data_type: "Struct(\"flag\": Boolean, \"x\": Float64)",
            rows: &[
                "+----------------------+",
                "| value                |",
                "+----------------------+",
                "| {flag: NULL, x: 1.5} |",
                "| {flag: true, x: 2.0} |",
                "+----------------------+",
            ],
        },
    )
}
