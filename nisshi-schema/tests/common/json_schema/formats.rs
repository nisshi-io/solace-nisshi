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

//! Cases for `format`, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/type#format

use serde_json::json;

use super::{Case, Expected};

/// A `date` is a date, also before the epoch.
pub(crate) fn date_is_a_date_column() -> Case {
    Case::new(
        json!({ "type": "string", "format": "date" }),
        vec![vec![json!("2009-02-13"), json!("1969-12-31")]],
        Expected::Stored {
            data_type: "Date32",
            rows: &[
                "+------------+",
                "| value      |",
                "+------------+",
                "| 2009-02-13 |",
                "| 1969-12-31 |",
                "+------------+",
            ],
        },
    )
}

/// A `date-time` is a timestamp in UTC. The lake converts an offset to UTC, drops digits after the
/// microsecond, and carries a leap second into the next minute, its fraction included.
pub(crate) fn date_time_is_a_timestamp_in_utc() -> Case {
    Case::new(
        json!({ "type": "string", "format": "date-time" }),
        vec![vec![
            json!("2009-02-13T23:31:30Z"),
            json!("2009-02-13T23:31:30+05:30"),
            json!("2009-02-13T23:31:30.123456789Z"),
            json!("2016-12-31T23:59:60Z"),
        ]],
        Expected::Stored {
            data_type: "Timestamp(µs, \"UTC\")",
            rows: &[
                "+-----------------------------+",
                "| value                       |",
                "+-----------------------------+",
                "| 2009-02-13T23:31:30Z        |",
                "| 2009-02-13T18:01:30Z        |",
                "| 2009-02-13T23:31:30.123456Z |",
                "| 2017-01-01T00:00:00Z        |",
                "+-----------------------------+",
            ],
        },
    )
}

/// The validator checks every `format`, also one that the lake stores as a string.
pub(crate) fn email_that_is_not_an_email_is_invalid() -> Case {
    Case::new(
        json!({ "type": "string", "format": "email" }),
        vec![vec![json!("not an email")]],
        Expected::InvalidRecord,
    )
}

/// The validator checks `format`, so a `date-time` that is not one fails the produce, instead of
/// the store into the lake.
pub(crate) fn date_time_that_is_not_one_is_invalid() -> Case {
    Case::new(
        json!({ "type": "string", "format": "date-time" }),
        vec![vec![json!("yesterday")]],
        Expected::InvalidRecord,
    )
}

/// Every format but `date-time` and `date` is a string, which the validator checks.
pub(crate) fn other_formats_are_strings() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "email": { "type": "string", "format": "email" },
                "time": { "type": "string", "format": "time" },
                "uuid": { "type": "string", "format": "uuid" }
            }
        }),
        vec![vec![json!({
            "email": "alice@example.com",
            "time": "20:20:39+00:00",
            "uuid": "3e4666bf-d5e5-4aa7-b8ce-cefe41c7568a"
        })]],
        Expected::Stored {
            data_type: "Struct(\"email\": Utf8, \"time\": Utf8, \"uuid\": Utf8)",
            rows: &[
                "+----------------------------------------------------------------------------------------------+",
                "| value                                                                                        |",
                "+----------------------------------------------------------------------------------------------+",
                "| {email: alice@example.com, time: 20:20:39+00:00, uuid: 3e4666bf-d5e5-4aa7-b8ce-cefe41c7568a} |",
                "+----------------------------------------------------------------------------------------------+",
            ],
        },
    )
}

/// A `date-time` that may be null is a timestamp that holds a null.
pub(crate) fn nullable_date_time_holds_a_null() -> Case {
    Case::new(
        json!({ "type": ["string", "null"], "format": "date-time" }),
        vec![vec![json!("2009-02-13T23:31:30Z"), json!(null)]],
        Expected::Stored {
            data_type: "Timestamp(µs, \"UTC\")",
            rows: &[
                "+----------------------+",
                "| value                |",
                "+----------------------+",
                "| 2009-02-13T23:31:30Z |",
                "| NULL                 |",
                "+----------------------+",
            ],
        },
    )
}

/// A `date-time` in `anyOf` with a plain string is a string, because the string need not be a
/// timestamp.
pub(crate) fn date_time_or_any_string_is_a_string() -> Case {
    Case::new(
        json!({ "anyOf": [{ "type": "string", "format": "date-time" }, { "type": "string" }] }),
        vec![vec![json!("2009-02-13T23:31:30Z"), json!("yesterday")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+----------------------+",
                "| value                |",
                "+----------------------+",
                "| 2009-02-13T23:31:30Z |",
                "| yesterday            |",
                "+----------------------+",
            ],
        },
    )
}
