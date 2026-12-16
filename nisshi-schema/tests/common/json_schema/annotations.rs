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

//! Cases for annotations, comments and non-JSON data, as the [reference] describes them.
//!
//! [reference]: https://json-schema.org/understanding-json-schema/reference/annotations

use serde_json::json;

use super::{Case, Expected};

/// Annotations describe a schema and leave its column as it is.
pub(crate) fn annotations_leave_the_column_type_unchanged() -> Case {
    Case::new(
        json!({
            "title": "Match a word",
            "description": "A word.",
            "default": "word",
            "examples": ["Anything"],
            "deprecated": true,
            "readOnly": true,
            "writeOnly": false,
            "$comment": "Created by John Doe",
            "type": "string"
        }),
        vec![vec![json!("word")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| word  |",
                "+-------+",
            ],
        },
    )
}

/// `contentEncoding` and `contentMediaType` describe the data in a string, and leave it a string.
pub(crate) fn encoded_content_is_a_string() -> Case {
    Case::new(
        json!({ "type": "string", "contentEncoding": "base64", "contentMediaType": "image/png" }),
        vec![vec![json!("iVBORw0KGgo=")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+--------------+",
                "| value        |",
                "+--------------+",
                "| iVBORw0KGgo= |",
                "+--------------+",
            ],
        },
    )
}
