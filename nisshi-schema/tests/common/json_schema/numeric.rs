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

//! Cases for numeric keywords, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/numeric

use serde_json::json;

use super::{Case, Expected};

/// `multipleOf` constrains a number, and leaves its column a float.
pub(crate) fn multiple_of_leaves_a_float_column() -> Case {
    Case::new(
        json!({ "type": "number", "multipleOf": 10 }),
        vec![vec![json!(20), json!(30.0)]],
        Expected::Stored {
            data_type: "Float64",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 20.0  |",
                "| 30.0  |",
                "+-------+",
            ],
        },
    )
}

/// A number that is not a multiple of `multipleOf` is invalid.
pub(crate) fn number_that_is_not_a_multiple_is_invalid() -> Case {
    Case::new(
        json!({ "type": "number", "multipleOf": 10 }),
        vec![vec![json!(23)]],
        Expected::InvalidRecord,
    )
}

/// `minimum` and `exclusiveMaximum` constrain a number, and leave its column a float.
pub(crate) fn range_leaves_a_float_column() -> Case {
    Case::new(
        json!({ "type": "number", "minimum": 0, "exclusiveMaximum": 100 }),
        vec![vec![json!(0), json!(99)]],
        Expected::Stored {
            data_type: "Float64",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| 0.0   |",
                "| 99.0  |",
                "+-------+",
            ],
        },
    )
}

/// A number equal to `exclusiveMaximum` is invalid.
pub(crate) fn number_at_the_exclusive_maximum_is_invalid() -> Case {
    Case::new(
        json!({ "type": "number", "minimum": 0, "exclusiveMaximum": 100 }),
        vec![vec![json!(100)]],
        Expected::InvalidRecord,
    )
}
