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

//! Cases for conditional keywords:
//! <https://json-schema.org/understanding-json-schema/reference/conditionals>.

use serde_json::json;

use super::{Case, Expected};

/// `dependentRequired` makes a property required when another is present, and leaves the struct as
/// `properties` declares it.
pub(crate) fn dependent_required() -> Case {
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
pub(crate) fn dependent_required_left_out() -> Case {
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

/// A dependent schema adds its properties to the struct.
pub(crate) fn dependent_schemas() -> Case {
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
                "+---------------------------------------------------------------------------------------+",
                "| value                                                                                 |",
                "+---------------------------------------------------------------------------------------+",
                "| {billing_address: 555 Debtor's Lane, credit_card: 5555555555555555.0, name: John Doe} |",
                "+---------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// The `then` and `else` branches add their properties to the struct.
pub(crate) fn if_then_else() -> Case {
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
pub(crate) fn else_breaks() -> Case {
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
