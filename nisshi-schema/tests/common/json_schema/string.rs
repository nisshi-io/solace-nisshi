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

//! Cases for string keywords, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/string

use serde_json::json;

use super::{Case, Expected};

/// `minLength` and `maxLength` constrain a string, and leave its column a string.
pub(crate) fn length_limits_leave_a_string_a_string() -> Case {
    Case::new(
        json!({ "type": "string", "minLength": 2, "maxLength": 3 }),
        vec![vec![json!("AB"), json!("ABC")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| AB    |",
                "| ABC   |",
                "+-------+",
            ],
        },
    )
}

/// A string shorter than `minLength` is invalid.
pub(crate) fn string_shorter_than_min_length_is_invalid() -> Case {
    Case::new(
        json!({ "type": "string", "minLength": 2, "maxLength": 3 }),
        vec![vec![json!("A")]],
        Expected::InvalidRecord,
    )
}

/// `pattern` constrains a string, and leaves its column a string.
pub(crate) fn pattern_leaves_a_string_a_string() -> Case {
    Case::new(
        json!({ "type": "string", "pattern": "^(\\([0-9]{3}\\))?[0-9]{3}-[0-9]{4}$" }),
        vec![vec![json!("555-1212"), json!("(888)555-1212")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| 555-1212      |",
                "| (888)555-1212 |",
                "+---------------+",
            ],
        },
    )
}

/// A string that does not match `pattern` is invalid.
pub(crate) fn string_that_breaks_the_pattern_is_invalid() -> Case {
    Case::new(
        json!({ "type": "string", "pattern": "^(\\([0-9]{3}\\))?[0-9]{3}-[0-9]{4}$" }),
        vec![vec![json!("(800)FLOWERS")]],
        Expected::InvalidRecord,
    )
}
