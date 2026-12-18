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

use super::*;

fn record() -> ConsumerRecord {
    ConsumerRecord {
        topic: "orders".into(),
        partition: 2,
        offset: 41,
        timestamp: 1_700_000_000_000,
        timestamp_type: TimestampType::LogAppendTime,
        key: Some(Bytes::from_static(b"key")),
        value: Some(Bytes::from_static(b"value")),
        headers: vec![
            ("trace".into(), Some(Bytes::from_static(b"abc"))),
            ("empty".into(), None),
        ],
        leader_epoch: Some(7),
    }
}

#[test]
fn borrowed_message_reads_its_record() {
    let message = BorrowedMessage::new(record());

    assert_eq!("orders", message.topic());
    assert_eq!(2, message.partition());
    assert_eq!(41, message.offset());
    assert_eq!(Some(&b"key"[..]), message.key());
    assert_eq!(Some(Ok("value")), message.payload_view::<str>());
    assert_eq!(3, message.key_len());
    assert_eq!(5, message.payload_len());
    assert_eq!(
        Timestamp::LogAppendTime(1_700_000_000_000),
        message.timestamp()
    );

    let headers = message.headers().unwrap();
    assert_eq!(2, headers.count());
    assert_eq!(
        vec![
            Header {
                key: "trace",
                value: Some(&b"abc"[..])
            },
            Header {
                key: "empty",
                value: None
            },
        ],
        headers.iter().collect::<Vec<_>>()
    );
    assert_eq!(
        Some(Ok("abc")),
        headers
            .try_get_as::<str>(0)
            .map(|header| header.map(|header| header.value.unwrap()))
    );
    assert!(headers.try_get(2).is_none());
}

#[test]
fn message_without_headers_has_none() {
    let mut record = record();
    record.headers.clear();
    record.timestamp_type = TimestampType::CreateTime;
    record.key = None;

    let message = BorrowedMessage::new(record);
    assert!(message.headers().is_none());
    assert_eq!(None, message.key());
    assert_eq!(0, message.key_len());
    assert_eq!(
        Timestamp::CreateTime(1_700_000_000_000),
        message.timestamp()
    );
}

#[test]
fn detached_message_keeps_the_content() {
    let message = BorrowedMessage::new(record());
    let owned = message.detach();

    assert_eq!(
        OwnedMessage::new(
            Some(b"value".to_vec()),
            Some(b"key".to_vec()),
            "orders".into(),
            Timestamp::LogAppendTime(1_700_000_000_000),
            2,
            41,
            Some(
                OwnedHeaders::new()
                    .insert(Header {
                        key: "trace",
                        value: Some("abc"),
                    })
                    .insert::<str>(Header {
                        key: "empty",
                        value: None,
                    })
            ),
        ),
        owned
    );
}

#[test]
fn commit_of_a_message_stores_the_next_offset_with_its_epoch() {
    let next = BorrowedMessage::new(record()).next_offset();
    assert_eq!(42, next.offset);
    assert_eq!(Some(7), next.leader_epoch);
    assert!(next.metadata.is_empty());
}

#[test]
#[should_panic(expected = "out of bounds")]
fn header_out_of_bounds_panics() {
    _ = OwnedHeaders::new().get(0);
}

#[test]
fn timestamp_without_a_time_has_no_millis() {
    assert_eq!(None, Timestamp::NotAvailable.to_millis());
    assert_eq!(None, Timestamp::CreateTime(-1).to_millis());
    assert_eq!(Some(5), Timestamp::LogAppendTime(5).to_millis());
    assert_eq!(Timestamp::CreateTime(9), Timestamp::from(9));
}

#[test]
fn owned_message_setters_replace_the_content() {
    let mut message = BorrowedMessage::new(record())
        .detach()
        .set_payload(None)
        .set_key(Some(b"k".to_vec()))
        .set_topic("payments".into())
        .set_partition(0)
        .set_offset(1)
        .set_timestamp(Timestamp::NotAvailable);

    assert!(message.detach_headers().is_some());
    assert!(message.headers().is_none());
    assert_eq!(None, message.payload());
    assert_eq!(Some(&b"k"[..]), message.key());
    assert_eq!(
        ("payments", 0, 1),
        (message.topic(), message.partition(), message.offset())
    );
    assert_eq!(Timestamp::NotAvailable, message.timestamp());
}

#[test]
fn debug_of_headers_shows_their_count_but_not_their_values() {
    let headers = OwnedHeaders::new()
        .insert(Header {
            key: "token",
            value: Some("HEADER-SENTINEL"),
        })
        .insert(Header {
            key: "trace",
            value: None::<&str>,
        });
    let message = OwnedMessage::new(
        None,
        None,
        "orders".into(),
        Timestamp::NotAvailable,
        0,
        0,
        Some(headers),
    );

    let debug = format!("{message:?}");
    assert!(!debug.contains("HEADER-SENTINEL"), "{debug}");
    assert!(debug.contains("count: 2"), "{debug}");
}
