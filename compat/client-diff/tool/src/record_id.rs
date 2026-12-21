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

use serde_json::Value;

use crate::{Error, json, python};

/// A record by its partition, written `TOPIC-INDEX`, and its offset.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct RecordId {
    pub(crate) partition: String,
    pub(crate) offset: i64,
}

impl RecordId {
    /// Returns the record that a `record` or a `produced` event names.
    pub(crate) fn of_event(event: &Value) -> Result<Self, Error> {
        Ok(Self {
            partition: json::string(json::field(event, "partition")?)?.to_owned(),
            offset: json::integer(json::field(event, "offset")?)?,
        })
    }

    /// Returns the record as Python's `repr` writes a `(partition, offset)` tuple.
    pub(crate) fn repr(&self) -> String {
        format!("({}, {})", python::repr_str(&self.partition), self.offset)
    }

    /// Returns `records` as Python's `repr` writes a list of `(partition, offset)` tuples.
    pub(crate) fn repr_list<'a>(records: impl IntoIterator<Item = &'a Self>) -> String {
        let records: Vec<String> = records.into_iter().map(Self::repr).collect();
        format!("[{}]", records.join(", "))
    }
}
