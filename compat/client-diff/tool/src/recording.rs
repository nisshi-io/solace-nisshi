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

//! Reads a recording of `nisshi proxy`: a header line, then a line for each request that a
//! client sent, and for each response or error that it received.

use std::path::Path;

use serde::Deserialize;
use serde_json::{Map, Value};

use crate::{Error, files};

/// The version of the recording format that this module reads.
const FORMAT: u64 = 1;

/// One request, response or error of a recording.
#[derive(Debug, Deserialize)]
pub(crate) struct Line {
    pub(crate) connection: i64,
    pub(crate) direction: String,
    pub(crate) time_us: i64,
    pub(crate) api_key: i64,
    pub(crate) api_version: i64,
    pub(crate) correlation_id: i64,
    // `deserialize_with` makes the field required: a line without it is not one that the
    // proxy writes. The value can still be null.
    #[serde(deserialize_with = "Option::deserialize")]
    pub(crate) client_id: Option<String>,
    /// The request or the response, as an object with one field, named for its type, such as
    /// `FetchRequest`. An error line has none.
    #[serde(default)]
    pub(crate) body: Option<Map<String, Value>>,
    /// The first 8 characters of the id of the recording that holds the line, which tells
    /// apart the lines of the two proxies of a run.
    #[serde(skip)]
    pub(crate) recording: String,
}

#[derive(Deserialize)]
struct Header {
    format: Option<u64>,
    recording: Option<String>,
}

/// Returns the lines of the recording at `path`. Each run starts both proxies, and a proxy
/// writes the header line when it starts, so a missing or empty recording means that a proxy
/// failed, and is an error.
pub(crate) fn read(path: &Path) -> Result<Vec<Line>, Error> {
    let lines = files::read_lines(path)?;
    let Some((header, lines)) = lines.split_first() else {
        return Err(Error::Format(format!(
            "{}: no recording, or one without its header line",
            path.display()
        )));
    };
    let Ok(Header {
        format: Some(FORMAT),
        recording: Some(recording),
    }) = serde_json::from_str::<Header>(header)
    else {
        return Err(Error::Format(format!(
            "{}: not a recording of format {FORMAT}: {header}",
            path.display()
        )));
    };
    let recording: String = recording.chars().take(8).collect();

    let mut recorded = Vec::with_capacity(lines.len());
    for text in lines {
        let start: String = text.chars().take(200).collect();
        let mut line: Line = serde_json::from_str(text)
            .map_err(|error| Error::Format(format!("{}: {error}: {start}", path.display())))?;
        if line.direction != "error" && line.body.is_none() {
            return Err(Error::Format(format!(
                "{}: a line without its body: {start}",
                path.display()
            )));
        }
        line.recording.clone_from(&recording);
        recorded.push(line);
    }
    Ok(recorded)
}
