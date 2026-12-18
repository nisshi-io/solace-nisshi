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

use std::fmt;

use bytes::Bytes;

use crate::TimestampType;

/// A record that a consumer returns from `poll`, as Kafka's `ConsumerRecord` without its
/// deserialized key and value.
///
/// `Debug` writes the length of the key, the value and each header value, not their content,
/// as the codec's `Record` does, so that a record in a log line does not expose its payload.
#[derive(Clone, Eq, Hash, PartialEq)]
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

impl fmt::Debug for ConsumerRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConsumerRecord")
            .field("topic", &self.topic)
            .field("partition", &self.partition)
            .field("offset", &self.offset)
            .field("timestamp", &self.timestamp)
            .field("timestamp_type", &self.timestamp_type)
            .field("key_len", &self.key.as_ref().map(Bytes::len))
            .field("value_len", &self.value.as_ref().map(Bytes::len))
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(key, value)| (key, value.as_ref().map(Bytes::len)))
                    .collect::<Vec<_>>(),
            )
            .field("leader_epoch", &self.leader_epoch)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_writes_lengths_instead_of_payloads() {
        let record = ConsumerRecord {
            topic: "topic".into(),
            partition: 0,
            offset: 7,
            timestamp: 0,
            timestamp_type: TimestampType::CreateTime,
            key: Some(Bytes::from_static(b"secret-key")),
            value: Some(Bytes::from_static(b"secret-value")),
            headers: vec![("trace".into(), Some(Bytes::from_static(b"secret-header")))],
            leader_epoch: None,
        };

        let debug = format!("{record:?}");

        assert!(!debug.contains("secret"), "{debug}");
        assert!(debug.contains("key_len: Some(10)"), "{debug}");
        assert!(debug.contains("value_len: Some(12)"), "{debug}");
        assert!(debug.contains("(\"trace\", Some(13))"), "{debug}");
    }
}
