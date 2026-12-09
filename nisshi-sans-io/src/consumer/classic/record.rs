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

use bytes::Bytes;

use crate::TimestampType;

/// A record that a consumer returns from `poll`, as Kafka's `ConsumerRecord` without its
/// deserialized key and value.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConsumerRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub timestamp: i64,
    pub timestamp_type: TimestampType,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    /// The record's headers, in their order in the record. Kafka decodes a header key as UTF-8,
    /// and replaces each invalid sequence.
    pub headers: Vec<(String, Option<Bytes>)>,
    /// The partition leader epoch of the record's batch, or `None` for a batch without one.
    pub leader_epoch: Option<i32>,
}
