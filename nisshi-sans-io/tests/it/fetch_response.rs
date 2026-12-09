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

use crate::common::init_tracing;
use nisshi_model::{MessageKind, VersionRange};
use nisshi_sans_io::MESSAGE_META;
use std::collections::BTreeMap;

const FETCH_RESPONSE: &str = "FetchResponse";

#[test]
fn check_message_meta() {
    let _guard = init_tracing().unwrap();

    assert!(BTreeMap::from(MESSAGE_META).contains_key(FETCH_RESPONSE));

    let meta = BTreeMap::from(MESSAGE_META);

    let message = meta.get(FETCH_RESPONSE).unwrap();
    assert_eq!(1, message.api_key);
    assert_eq!(MessageKind::Response, message.message_kind);
    assert_eq!(VersionRange { start: 0, end: 17 }, message.version.valid);
    assert_eq!(
        VersionRange {
            start: 12,
            end: i16::MAX
        },
        message.version.flexible
    );
}

#[test]
fn throttle_time_ms() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());

    let throttle_time_ms = message_fields["throttle_time_ms"];
    assert_eq!(
        VersionRange {
            start: 1,
            end: i16::MAX
        },
        throttle_time_ms.version
    );
    assert!(!throttle_time_ms.is_mandatory(None));
}

#[test]
fn responses() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        responses.version
    );
    assert!(responses.is_mandatory(None));
}

#[test]
fn responses_topic() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());

    let topic = responses_fields["topic"];
    assert_eq!(VersionRange { start: 0, end: 12 }, topic.version);
    assert!(!topic.is_mandatory(Some(responses.version)));
}

#[test]
fn responses_partitions() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());
    let partitions = responses_fields["partitions"];

    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        partitions.version
    );
    assert!(partitions.is_mandatory(Some(responses.version)));
}

#[test]
fn responses_partitions_partition_index() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());

    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());

    let partitions = responses_fields["partitions"];
    let partitions_fields = BTreeMap::from_iter(partitions.fields.iter().copied());

    let partition_index = partitions_fields["partition_index"];
    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        partition_index.version
    );
    assert!(partition_index.is_mandatory(Some(partitions.version)));
}

#[test]
fn responses_partitions_error_code() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());

    let partitions = responses_fields["partitions"];
    let partitions_fields = BTreeMap::from_iter(partitions.fields.iter().copied());

    let error_code = partitions_fields["error_code"];
    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        error_code.version
    );
    assert!(error_code.is_mandatory(Some(partitions.version)));
}

#[test]
fn responses_partitions_high_watermark() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());

    let partitions = responses_fields["partitions"];
    let partitions_fields = BTreeMap::from_iter(partitions.fields.iter().copied());

    let high_watermark = partitions_fields["high_watermark"];
    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        high_watermark.version
    );
    assert!(high_watermark.is_mandatory(Some(partitions.version)));
}

#[test]
fn responses_partitions_last_stable_offset() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());

    let partitions = responses_fields["partitions"];
    let partitions_fields = BTreeMap::from_iter(partitions.fields.iter().copied());

    let last_stable_offset = partitions_fields["last_stable_offset"];
    assert_eq!(
        VersionRange {
            start: 4,
            end: i16::MAX
        },
        last_stable_offset.version
    );
    assert!(!last_stable_offset.is_mandatory(Some(partitions.version)));
}

#[test]
fn responses_partitions_diverging_epoch() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());
    let partitions = responses_fields["partitions"];
    let partitions_fields = BTreeMap::from_iter(partitions.fields.iter().copied());

    let diverging_epoch = partitions_fields["diverging_epoch"];
    assert_eq!(
        VersionRange {
            start: 12,
            end: i16::MAX
        },
        diverging_epoch.version
    );
    assert!(!diverging_epoch.is_mandatory(Some(partitions.version)));

    let diverging_epoch_fields = BTreeMap::from_iter(diverging_epoch.fields.iter().copied());
    let epoch = diverging_epoch_fields["epoch"];
    assert_eq!(
        VersionRange {
            start: 12,
            end: i16::MAX
        },
        epoch.version
    );
    assert!(epoch.is_mandatory(Some(diverging_epoch.version)));

    let end_offset = diverging_epoch_fields["end_offset"];
    assert_eq!(
        VersionRange {
            start: 12,
            end: i16::MAX
        },
        end_offset.version
    );
    assert!(end_offset.is_mandatory(Some(diverging_epoch.version)));
}

#[test]
fn responses_partitions_snapshot_id() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());
    let responses = message_fields["responses"];
    let responses_fields = BTreeMap::from_iter(responses.fields.iter().copied());
    let partitions = responses_fields["partitions"];
    let partitions_fields = BTreeMap::from_iter(partitions.fields.iter().copied());

    let snapshot_id = partitions_fields["snapshot_id"];
    assert_eq!(
        VersionRange {
            start: 12,
            end: i16::MAX
        },
        snapshot_id.version
    );
    assert!(!snapshot_id.is_mandatory(Some(partitions.version)));

    let snapshot_id_fields = BTreeMap::from_iter(snapshot_id.fields.iter().copied());
    let end_offset = snapshot_id_fields["end_offset"];
    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        end_offset.version
    );
    assert!(end_offset.is_mandatory(Some(snapshot_id.version)));

    let epoch = snapshot_id_fields["epoch"];
    assert_eq!(
        VersionRange {
            start: 0,
            end: i16::MAX
        },
        epoch.version
    );
    assert!(epoch.is_mandatory(Some(snapshot_id.version)));
}

#[test]
fn node_endpoints() {
    let meta = BTreeMap::from(MESSAGE_META);
    let message = meta.get(FETCH_RESPONSE).unwrap();
    let message_fields = BTreeMap::from_iter(message.fields.iter().copied());

    let node_endpoints = message_fields["node_endpoints"];
    assert_eq!(
        VersionRange {
            start: 16,
            end: i16::MAX
        },
        node_endpoints.version
    );
}

/// Kafka's broker cuts the last batch of a partition at the size limit of a fetch, and Kafka's
/// consumer reads the complete batches before it. A response decodes with the complete batches,
/// and without the incomplete last one.
#[test]
fn records_keep_their_complete_batches_and_drop_an_incomplete_last_one()
-> Result<(), nisshi_sans_io::Error> {
    use bytes::{Bytes, BytesMut};
    use nisshi_sans_io::{
        ApiKey as _, FetchResponse, Frame, Header,
        fetch_response::{FetchableTopicResponse, PartitionData},
        record::{Record, deflated, inflated},
    };

    const VERSION: i16 = 11;
    const CUT: usize = 20;

    let batch = inflated::Batch::builder()
        .record(Record::builder().value(Some(Bytes::from_static(b"value"))))
        .build()
        .and_then(deflated::Batch::try_from)?;
    let batch_bytes = Bytes::from(batch.clone());

    let response = FetchResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(Some(0))
        .session_id(Some(0))
        .responses(Some(vec![
            FetchableTopicResponse::default()
                .topic(Some("topic".into()))
                .partitions(Some(vec![
                    PartitionData::default()
                        .records(Some(deflated::Frame {
                            batches: vec![batch],
                        }))
                        .last_stable_offset(Some(1))
                        .log_start_offset(Some(0))
                        .preferred_read_replica(Some(-1))
                        .aborted_transactions(Some(Vec::new())),
                ])),
        ]));

    let encoded = Frame::response(
        Header::Response { correlation_id: 7 },
        response.into(),
        FetchResponse::KEY,
        VERSION,
    )?;

    // The records end the frame of this response: the batch follows its 4 byte length, which
    // grows by the bytes of the cut batch, as the frame's own length does.
    let at = encoded
        .windows(batch_bytes.len())
        .position(|window| window == &batch_bytes[..])
        .ok_or_else(|| nisshi_sans_io::Error::Message("no batch in the frame".into()))?;

    let mut cut = BytesMut::from(&encoded[..at + batch_bytes.len()]);
    cut.extend_from_slice(&batch_bytes[..CUT]);
    cut.extend_from_slice(&encoded[at + batch_bytes.len()..]);
    for prefix in [0, at - 4] {
        let length = i32::from_be_bytes(cut[prefix..prefix + 4].try_into()?) + i32::try_from(CUT)?;
        cut[prefix..prefix + 4].copy_from_slice(&length.to_be_bytes());
    }

    let decoded = Frame::response_from_bytes(&cut[..], FetchResponse::KEY, VERSION)
        .and_then(|frame| FetchResponse::try_from(frame.body))?;

    let batches = decoded
        .responses
        .as_deref()
        .and_then(|topics| topics.first())
        .and_then(|topic| topic.partitions.as_deref())
        .and_then(|partitions| partitions.first())
        .and_then(|partition| partition.records.as_ref())
        .map(|records| records.batches.len());
    assert_eq!(Some(1), batches);
    Ok(())
}
