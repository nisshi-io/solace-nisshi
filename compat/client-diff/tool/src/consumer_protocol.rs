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

//! Decodes the subscription and the assignment of Kafka's consumer protocol
//! (`ConsumerProtocolSubscription.json` and `ConsumerProtocolAssignment.json`), which a
//! JoinGroup request and a SyncGroup request carry as bytes.
//!
//! This decoder does not use the consumer's own codec in `nisshi-sans-io`, so that a bug in
//! that codec shows as a difference, instead of decoding back to what the codec wrote.

use serde_json::{Map, Value};

use crate::{Error, json, python};

/// Returns the subscription in a JoinGroup protocol's `metadata`, as an object with the fields
/// of the subscription's version, or as `{"undecodable": HEX}` when the bytes end before its
/// last field.
pub(crate) fn subscription(field: &Value) -> Result<Value, Error> {
    let bytes = recorded_bytes(field)?;
    Ok(decode_subscription(&bytes).unwrap_or_else(|| undecodable(&bytes)))
}

/// Returns the assignment in a SyncGroup request's `assignment`, as an object, or as
/// `{"undecodable": HEX}` when the bytes end before its last field.
pub(crate) fn assignment(field: &Value) -> Result<Value, Error> {
    let bytes = recorded_bytes(field)?;
    Ok(decode_assignment(&bytes).unwrap_or_else(|| undecodable(&bytes)))
}

fn decode_subscription(bytes: &[u8]) -> Option<Value> {
    let mut reader = Reader { bytes, at: 0 };
    let version = reader.int16()?;
    let mut decoded = Map::new();
    _ = decoded.insert("version".to_owned(), version.into());
    _ = decoded.insert("topics".to_owned(), reader.array(Reader::string)?);
    _ = decoded.insert("user_data".to_owned(), reader.bytes()?);
    if version >= 1 {
        _ = decoded.insert(
            "owned_partitions".to_owned(),
            reader.array(Reader::partitions)?,
        );
    }
    if version >= 2 {
        _ = decoded.insert("generation_id".to_owned(), reader.int32()?.into());
    }
    if version >= 3 {
        _ = decoded.insert("rack_id".to_owned(), reader.string()?);
    }
    Some(Value::Object(decoded))
}

fn decode_assignment(bytes: &[u8]) -> Option<Value> {
    let mut reader = Reader { bytes, at: 0 };
    let mut decoded = Map::new();
    _ = decoded.insert("version".to_owned(), reader.int16()?.into());
    _ = decoded.insert(
        "assigned_partitions".to_owned(),
        reader.array(Reader::partitions)?,
    );
    _ = decoded.insert("user_data".to_owned(), reader.bytes()?);
    Some(Value::Object(decoded))
}

fn undecodable(bytes: &[u8]) -> Value {
    let mut decoded = Map::new();
    _ = decoded.insert("undecodable".to_owned(), Value::String(hex(bytes)));
    Value::Object(decoded)
}

/// Returns the bytes of a field that the proxy recorded whole, as `{"len": N, "hex": HEX}`.
fn recorded_bytes(field: &Value) -> Result<Vec<u8>, Error> {
    let Some(hex) = field.get("hex").and_then(Value::as_str) else {
        return Err(Error::Format(format!(
            "a consumer protocol field without its bytes: {}",
            python::repr(field)
        )));
    };
    let digits = hex.as_bytes();
    if digits.len() % 2 != 0 {
        return Err(Error::Format(format!(
            "an odd number of hex digits: {}",
            json::brief(field)
        )));
    }
    digits
        .chunks(2)
        .map(|pair| {
            std::str::from_utf8(pair)
                .ok()
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(|| Error::Format(format!("not hex: {}", json::brief(field))))
        })
        .collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Reads the big-endian fields of the consumer protocol. Each method returns none when the
/// bytes end before the field does.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let taken = self
            .bytes
            .get(self.at..self.at.checked_add(N)?)?
            .try_into()
            .ok()?;
        self.at += N;
        Some(taken)
    }

    fn take_slice(&mut self, count: usize) -> Option<&[u8]> {
        let taken = self.bytes.get(self.at..self.at.checked_add(count)?)?;
        self.at += count;
        Some(taken)
    }

    fn int16(&mut self) -> Option<i16> {
        self.take().map(i16::from_be_bytes)
    }

    fn int32(&mut self) -> Option<i32> {
        self.take().map(i32::from_be_bytes)
    }

    /// Reads a string, or null for a negative length.
    fn string(&mut self) -> Option<Value> {
        let Ok(length) = usize::try_from(self.int16()?) else {
            return Some(Value::Null);
        };
        let text = String::from_utf8_lossy(self.take_slice(length)?).into_owned();
        Some(Value::String(text))
    }

    /// Reads bytes as hex, or null for a negative length.
    fn bytes(&mut self) -> Option<Value> {
        let Ok(length) = usize::try_from(self.int32()?) else {
            return Some(Value::Null);
        };
        Some(Value::String(hex(self.take_slice(length)?)))
    }

    /// Reads an array of `item`, or null for a negative length.
    fn array(&mut self, item: fn(&mut Self) -> Option<Value>) -> Option<Value> {
        let Ok(length) = usize::try_from(self.int32()?) else {
            return Some(Value::Null);
        };
        // The length comes from the recording, so the array grows only as its items decode,
        // and a length larger than the bytes ends at the first item that the bytes lack.
        let mut items = Vec::new();
        for _ in 0..length {
            items.push(item(self)?);
        }
        Some(Value::Array(items))
    }

    fn partition_index(&mut self) -> Option<Value> {
        self.int32().map(Value::from)
    }

    fn partitions(&mut self) -> Option<Value> {
        let mut decoded = Map::new();
        _ = decoded.insert("topic".to_owned(), self.string()?);
        _ = decoded.insert("partitions".to_owned(), self.array(Self::partition_index)?);
        Some(Value::Object(decoded))
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use serde_json::json;

    use super::*;

    fn recorded(hex: &str) -> Value {
        json!({"len": hex.len() / 2, "hex": hex})
    }

    #[test]
    fn subscription_decodes_each_field_of_its_version() {
        // A version 3 subscription to t-r1285320367 that the Java consumer sent: 4 bytes of
        // user data, no owned partitions, generation -1 and a null rack.
        let decoded = subscription(&recorded(
            "000300000001000d742d723132383533323033363700000004ffffffff00000000ffffffffffff",
        ))
        .unwrap();
        assert_eq!(
            decoded,
            json!({
                "version": 3,
                "topics": ["t-r1285320367"],
                "user_data": "ffffffff",
                "owned_partitions": [],
                "generation_id": -1,
                "rack_id": null,
            })
        );
    }

    #[test]
    fn subscription_of_version_3_decodes_its_rack_generation_and_owned_partitions() {
        let decoded = subscription(&recorded(concat!(
            "0003", "00000001", "0001", "74", "ffffffff", "00000001", "0001", "74", "00000001",
            "00000002", "00000005", "0002", "7231"
        )))
        .unwrap();
        assert_eq!(
            decoded,
            json!({
                "version": 3,
                "topics": ["t"],
                "user_data": null,
                "owned_partitions": [{"topic": "t", "partitions": [2]}],
                "generation_id": 5,
                "rack_id": "r1",
            })
        );
    }

    #[test]
    fn subscription_of_version_0_has_no_later_fields() {
        let decoded = subscription(&recorded(concat!(
            "0000", "00000001", "0001", "74", "ffffffff"
        )))
        .unwrap();
        assert_eq!(
            decoded,
            json!({"version": 0, "topics": ["t"], "user_data": null})
        );
    }

    #[test]
    fn short_bytes_are_undecodable() {
        // The array claims a million topics, and the bytes end after the first.
        let hex = "0000000f42400001740000";
        assert_eq!(
            subscription(&recorded(hex)).unwrap(),
            json!({"undecodable": hex})
        );
    }

    #[test]
    fn assignment_decodes_its_partitions() {
        let hex = concat!(
            "0001", "00000001", "0001", "74", "00000002", "00000000", "00000003", "00000000"
        );
        assert_eq!(
            assignment(&recorded(hex)).unwrap(),
            json!({
                "version": 1,
                "assigned_partitions": [{"topic": "t", "partitions": [0, 3]}],
                "user_data": "",
            })
        );
    }

    #[test]
    fn a_field_without_its_bytes_is_a_format_error() {
        assert_matches!(subscription(&json!({"len": 3})), Err(Error::Format(_)));
        assert_matches!(subscription(&recorded("0g")), Err(Error::Format(_)));
    }
}
