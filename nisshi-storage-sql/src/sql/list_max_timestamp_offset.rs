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

//! The query that answers a ListOffsets request for the record with the largest timestamp of one
//! partition.
//!
//! It takes three parameters: `$1` is the cluster's name, `$2` the topic's name, and `$3` the
//! partition's index. It returns no row for a partition that does not exist.

use nisshi_sans_io::ErrorCode;
use nisshi_storage::{ListOffsetResponse, Result};

use super::{Query, driver::KafkaTimestamp};

/// The query's name in the SQL cache.
pub(crate) const QUERY: Query<Row> = Query::new("list_max_timestamp_offset.sql");

sql_row! {
    /// The record with the largest timestamp of a partition that exists.
    #[derive(Clone, Debug, Eq, PartialEq)]
    pub(crate) struct Row {
        /// The record's offset, or `None` when the partition stores no record at or above its
        /// low watermark.
        offset_id: Option<i64>,
        /// The record's timestamp.
        timestamp: Option<KafkaTimestamp>,
    }
}

impl Row {
    /// Returns the answer for the partition of this row.
    pub(crate) fn response(self) -> Result<ListOffsetResponse> {
        Ok(ListOffsetResponse {
            error_code: ErrorCode::None,
            timestamp: self
                .timestamp
                .filter(|_| self.offset_id.is_some())
                .map(KafkaTimestamp::system_time)
                .transpose()?,
            offset: self.offset_id,
        })
    }

    /// Returns the answer for a partition for which the query returned no row, because it does
    /// not exist.
    pub(crate) fn missing() -> ListOffsetResponse {
        ListOffsetResponse {
            error_code: ErrorCode::UnknownTopicOrPartition,
            ..Default::default()
        }
    }
}
