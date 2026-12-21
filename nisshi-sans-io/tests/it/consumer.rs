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

use std::{assert_matches, collections::BTreeMap, io, sync::Arc};

use crate::common::init_tracing;
use bytes::{BufMut, Bytes, BytesMut};
use nisshi_sans_io::{
    Body, Error, ErrorCode, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    MetadataResponse, Result, SyncGroupResponse,
    consumer::{
        Assignor, CONSUMER, ConsumerProtocolAssignment, ConsumerProtocolSubscription,
        MemberAssignment, MemberMetadata, TopicPartition,
    },
    join_group_response::JoinGroupResponseMember,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
};
use tracing::debug;

#[allow(deprecated)]
use nisshi_sans_io::consumer::GroupConsumer;

#[test]
fn decode_range_metadata_001() -> Result<()> {
    let _guard = init_tracing()?;

    let encoded =
        Bytes::from_static(b"\0\x03\0\0\0\x01\0\tbenchmark\0\0\0\0\0\0\0\0\xff\xff\xff\xff\0\0");

    let decoded = MemberMetadata::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(vec![String::from("benchmark")], decoded.subscription.topics);
    assert_eq!(
        Some(Bytes::from_static(b"")),
        decoded.subscription.user_data
    );
    assert!(
        decoded
            .subscription
            .owned_partitions
            .as_ref()
            .is_some_and(|owned_partitions| owned_partitions.is_empty())
    );

    assert_eq!(Some(-1), decoded.subscription.generation_id);
    assert_eq!(Some(""), decoded.subscription.rack_id.as_deref());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn decode_range_metadata_002() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x04test\xff\xff\xff\xff\0\0\0\0\xff\xff\xff\xff\xff\xff",
    );

    let decoded = MemberMetadata::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(vec![String::from("test")], decoded.subscription.topics);
    assert_eq!(None, decoded.subscription.user_data);
    assert!(
        decoded
            .subscription
            .owned_partitions
            .as_ref()
            .is_some_and(|owned_partitions| owned_partitions.is_empty())
    );

    assert_eq!(Some(-1), decoded.subscription.generation_id);
    assert_eq!(None, decoded.subscription.rack_id.as_deref());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn decode_range_metadata_003() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x14telemetry/\"PL20 UXA\"\xff\xff\xff\xff\0\0\0\0\xff\xff\xff\xff\xff\xff"
    );

    let decoded = MemberMetadata::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(
        vec![String::from("telemetry/\"PL20 UXA\"")],
        decoded.subscription.topics
    );
    assert_eq!(None, decoded.subscription.user_data);
    assert!(
        decoded
            .subscription
            .owned_partitions
            .as_ref()
            .is_some_and(|owned_partitions| owned_partitions.is_empty())
    );

    assert_eq!(Some(-1), decoded.subscription.generation_id);
    assert_eq!(None, decoded.subscription.rack_id.as_deref());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn cooperative_sticky_001() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x04test\0\0\0\x04\xff\xff\xff\xff\0\0\0\0\xff\xff\xff\xff\xff\xff",
    );

    let decoded = MemberMetadata::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(vec![String::from("test")], decoded.subscription.topics);
    assert_eq!(
        Some(Bytes::from_static(b"\xff\xff\xff\xff")),
        decoded.subscription.user_data
    );
    assert!(
        decoded
            .subscription
            .owned_partitions
            .as_ref()
            .is_some_and(|owned_partitions| owned_partitions.is_empty())
    );

    assert_eq!(Some(-1), decoded.subscription.generation_id);
    assert_eq!(None, decoded.subscription.rack_id.as_deref());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn cooperative_sticky_002() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x14telemetry/\"PL20 UXA\"\0\0\0\x04\xff\xff\xff\xff\0\0\0\0\xff\xff\xff\xff\xff\xff"
    );

    let decoded = MemberMetadata::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(
        vec![String::from("telemetry/\"PL20 UXA\"")],
        decoded.subscription.topics
    );
    assert_eq!(
        Some(Bytes::from_static(b"\xff\xff\xff\xff")),
        decoded.subscription.user_data
    );
    assert!(
        decoded
            .subscription
            .owned_partitions
            .as_ref()
            .is_some_and(|owned_partitions| owned_partitions.is_empty())
    );

    assert_eq!(Some(-1), decoded.subscription.generation_id);
    assert_eq!(None, decoded.subscription.rack_id.as_deref());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn member_assignment_001() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x04test\0\0\0\x03\0\0\0\0\0\0\0\x01\0\0\0\x02\xff\xff\xff\xff",
    );

    let decoded = MemberAssignment::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(1, decoded.assignment.assigned_partitions.len());
    assert_eq!(
        Some(TopicPartition {
            topic: "test".into(),
            partitions: vec![0, 1, 2]
        }),
        decoded.assignment.assigned_partitions.first().cloned()
    );
    assert!(decoded.assignment.user_data.is_none());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn member_assignment_002() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x04test\0\0\0\x03\0\0\0\0\0\0\0\x01\0\0\0\x02\xff\xff\xff\xff",
    );

    let decoded = MemberAssignment::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(1, decoded.assignment.assigned_partitions.len());
    assert_eq!(
        Some(TopicPartition {
            topic: "test".into(),
            partitions: vec![0, 1, 2]
        }),
        decoded.assignment.assigned_partitions.first().cloned()
    );
    assert!(decoded.assignment.user_data.is_none());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn member_assignment_003() -> Result<()> {
    let _guard = init_tracing().unwrap();

    let encoded = Bytes::from_static(
        b"\0\x03\0\0\0\x01\0\x14telemetry/\"PL20 UXA\"\0\0\0\x03\0\0\0\0\0\0\0\x01\0\0\0\x02\xff\xff\xff\xff"
    );

    let decoded = MemberAssignment::try_from(encoded.clone())?;

    assert_eq!(3, decoded.version);
    assert_eq!(1, decoded.assignment.assigned_partitions.len());
    assert_eq!(
        Some(TopicPartition {
            topic: "telemetry/\"PL20 UXA\"".into(),
            partitions: vec![0, 1, 2]
        }),
        decoded.assignment.assigned_partitions.first().cloned()
    );
    assert!(decoded.assignment.user_data.is_none());

    assert_eq!(encoded, Bytes::try_from(&decoded)?);

    Ok(())
}

#[test]
fn empty_assignment() -> Result<(), Error> {
    let assignment =
        MemberAssignment::try_from(Bytes::from_static(b"\0\x03\0\0\0\0\xff\xff\xff\xff"))?;

    assert_eq!(
        MemberAssignment::default().version(ConsumerProtocolSubscription::V3),
        assignment
    );

    Ok(())
}

#[test]
fn build_cpa() -> Result<(), Error> {
    let user_data = Bytes::from_static(b"abc");

    let abc = TopicPartition::default().topic("pqr").partitions(0..3);

    let cpa = ConsumerProtocolAssignment::default().user_data(Some(user_data.clone()));

    assert_eq!(Some(user_data), cpa.user_data);

    Ok(())
}

#[test]
fn metadata_from_bytes_001() -> Result<(), Error> {
    let expected = MemberMetadata {
        version: 3,
        subscription: ConsumerProtocolSubscription {
            topics: ["test-topic".into()].into(),
            user_data: Some(Bytes::from_static(
                b"\0\0\0\x01\0\ntest-topic\0\0\0\x01\0\0\0\x02\0\0\0\x11",
            )),
            owned_partitions: Some(
                [TopicPartition {
                    topic: "test-topic".into(),
                    partitions: [2].into(),
                }]
                .into(),
            ),
            generation_id: Some(17),
            rack_id: None,
        },
    };

    let decoded = MemberMetadata::try_from(Bytes::from_static(b"\0\x03\0\0\0\x01\0\ntest-topic\0\0\0\x1c\0\0\0\x01\0\ntest-topic\0\0\0\x01\0\0\0\x02\0\0\0\x11\0\0\0\x01\0\ntest-topic\0\0\0\x01\0\0\0\x02\0\0\0\x11\xff\xff"))?;

    assert_eq!(expected, decoded);
    Ok(())
}

#[test]
fn metadata_from_bytes_002() -> Result<(), Error> {
    let expected = MemberMetadata {
        version: 3,
        subscription: ConsumerProtocolSubscription {
            topics: ["test-topic".into()].into(),
            user_data: Some(Bytes::from_static(
                b"\0\0\0\x01\0\ntest-topic\0\0\0\x01\0\0\0\x02\0\0\0\x0e",
            )),
            owned_partitions: Some(
                [TopicPartition {
                    topic: "test-topic".into(),
                    partitions: [2].into(),
                }]
                .into(),
            ),
            generation_id: Some(14),
            rack_id: None,
        },
    };

    let decoded = MemberMetadata::try_from(Bytes::from_static(b"\0\x03\0\0\0\x01\0\ntest-topic\0\0\0\x1c\0\0\0\x01\0\ntest-topic\0\0\0\x01\0\0\0\x02\0\0\0\x0e\0\0\0\x01\0\ntest-topic\0\0\0\x01\0\0\0\x02\0\0\0\x0e\xff\xff"))?;

    assert_eq!(expected, decoded);
    Ok(())
}

fn make_metadata(topics: &[(&str, i32)]) -> MetadataResponse {
    MetadataResponse::default().topics(Some(
        topics
            .iter()
            .map(|(name, count)| {
                MetadataResponseTopic::default()
                    .name(Some((*name).to_string()))
                    .partitions(Some(
                        (0..*count)
                            .map(|p| MetadataResponsePartition::default().partition_index(p))
                            .collect(),
                    ))
            })
            .collect(),
    ))
}

fn member_meta(topics: &[&str]) -> Result<Bytes, Error> {
    Bytes::try_from(
        &MemberMetadata::default()
            .version(ConsumerProtocolSubscription::V3)
            .subscription(
                ConsumerProtocolSubscription::default()
                    .topics(topics.iter().map(|t| t.to_string())),
            ),
    )
}

#[allow(deprecated)]
#[test]
fn initial_state() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let group = "g1";
    let topic = "t";
    let consumer = GroupConsumer::builder(group)
        .topics([topic])
        .metadata(make_metadata(&[(topic, 3)]))
        .build();

    assert_eq!(group, consumer.group_id);

    assert!(consumer.is_outsider());

    assert_eq!(1, consumer.topics.len());
    assert!(consumer.topics.contains(&topic.into()));

    Ok(())
}

#[allow(deprecated)]
#[test]
fn outsider_sends_join_request() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 3)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    let Body::JoinGroupRequest(req) = consumer.next_action(None)? else {
        panic!("expected JoinGroupRequest");
    };

    assert_eq!("g1", req.group_id);
    assert_eq!("", req.member_id);
    assert_eq!(CONSUMER, req.protocol_type);

    let names: Vec<&str> = req
        .protocols
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|p| p.name.as_str())
        .collect();
    assert_eq!(4, names.len(), "all four assignors must be advertised");
    assert!(names.contains(&Assignor::RANGE));
    assert!(names.contains(&Assignor::ROUND_ROBIN));
    assert!(names.contains(&Assignor::UNIFORM));
    assert!(names.contains(&Assignor::COOPERATIVE_STICKY));

    Ok(())
}

#[allow(deprecated)]
#[test]
fn outsider_member_id_required_rejoins_with_assigned_id() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 1)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::MemberIdRequired))
            .member_id("consumer-abc-123".into()),
    )))?
    else {
        panic!("expected JoinGroupRequest");
    };

    assert_eq!("consumer-abc-123", req.member_id);

    Ok(())
}

#[allow(deprecated)]
#[test]
fn outsider_becomes_follower() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 2)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    let Body::SyncGroupRequest(req) = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(3)
            .member_id("me".into())
            .leader("leader".into())
            .protocol_name(Some(Assignor::RANGE.into()))
            .protocol_type(Some(CONSUMER.into())),
    )))?
    else {
        panic!("expected SyncGroupRequest");
    };

    assert_eq!("g1", req.group_id);
    assert_eq!("me", req.member_id);
    assert_eq!(3, req.generation_id);
    assert_eq!(Some(vec![]), req.assignments);

    Ok(())
}

#[allow(deprecated)]
#[test]
fn outsider_becomes_leader_range() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 4)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    let meta = member_meta(&["t"])?;
    let Body::SyncGroupRequest(req) = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(2)
            .member_id("C0".into())
            .leader("C0".into())
            .protocol_name(Some(Assignor::RANGE.into()))
            .protocol_type(Some(CONSUMER.into()))
            .members(Some(vec![
                JoinGroupResponseMember::default()
                    .member_id("C0".into())
                    .metadata(meta.clone()),
                JoinGroupResponseMember::default()
                    .member_id("C1".into())
                    .metadata(meta),
            ])),
    )))?
    else {
        panic!("expected SyncGroupRequest");
    };

    assert_eq!("C0", req.member_id);
    assert_eq!(2, req.generation_id);
    assert_eq!(Some(Assignor::RANGE.to_string()), req.protocol_name);

    let assignments = req.assignments.unwrap();
    assert_eq!(2, assignments.len());

    let c0 = MemberAssignment::try_from(
        assignments
            .iter()
            .find(|a| a.member_id == "C0")
            .unwrap()
            .assignment
            .clone(),
    )?;
    assert_eq!(
        vec![TopicPartition {
            topic: "t".into(),
            partitions: vec![0, 1],
        }],
        c0.assignment.assigned_partitions
    );

    let c1 = MemberAssignment::try_from(
        assignments
            .iter()
            .find(|a| a.member_id == "C1")
            .unwrap()
            .assignment
            .clone(),
    )?;
    assert_eq!(
        vec![TopicPartition {
            topic: "t".into(),
            partitions: vec![2, 3],
        }],
        c1.assignment.assigned_partitions
    );

    Ok(())
}

#[allow(deprecated)]
#[test]
fn leader_uses_protocol_from_join_response() -> Result<(), Error> {
    let _guard = init_tracing()?;

    // With 2 members and topic "t" with 4 partitions:
    // range    → C0:[0,1], C1:[2,3]
    // roundrobin → C0:[0,2], C1:[1,3]
    // Passing protocol_name="roundrobin" verifies dispatch ignores self.assignor.
    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 4)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    let meta = member_meta(&["t"])?;
    let Body::SyncGroupRequest(req) = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(1)
            .member_id("C0".into())
            .leader("C0".into())
            .protocol_name(Some(Assignor::ROUND_ROBIN.into()))
            .protocol_type(Some(CONSUMER.into()))
            .members(Some(vec![
                JoinGroupResponseMember::default()
                    .member_id("C0".into())
                    .metadata(meta.clone()),
                JoinGroupResponseMember::default()
                    .member_id("C1".into())
                    .metadata(meta),
            ])),
    )))?
    else {
        panic!("expected SyncGroupRequest");
    };

    let assignments = req.assignments.unwrap();
    let c0 = MemberAssignment::try_from(
        assignments
            .iter()
            .find(|a| a.member_id == "C0")
            .unwrap()
            .assignment
            .clone(),
    )?;
    // roundrobin: t/0→C0, t/1→C1, t/2→C0, t/3→C1 → C0 gets [0,2]
    assert_eq!(
        vec![TopicPartition {
            topic: "t".into(),
            partitions: vec![0, 2],
        }],
        c0.assignment.assigned_partitions
    );

    Ok(())
}

#[allow(deprecated)]
#[test]
fn leader_sync_response_yields_heartbeat() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 1)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    let meta = member_meta(&["t"])?;
    _ = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(5)
            .member_id("me".into())
            .leader("me".into())
            .protocol_name(Some(Assignor::RANGE.into()))
            .protocol_type(Some(CONSUMER.into()))
            .members(Some(vec![
                JoinGroupResponseMember::default()
                    .member_id("me".into())
                    .metadata(meta),
            ])),
    )))?;

    let assignment = Bytes::try_from(
        &MemberAssignment::default()
            .version(ConsumerProtocolSubscription::V3)
            .assignment(ConsumerProtocolAssignment::default().assigned_partitions([
                TopicPartition {
                    topic: "t".into(),
                    partitions: vec![0],
                },
            ])),
    )?;

    let Body::HeartbeatRequest(req) = consumer.next_action(Some(Body::SyncGroupResponse(
        SyncGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .assignment(assignment),
    )))?
    else {
        panic!("expected HeartbeatRequest");
    };

    assert_eq!("g1", req.group_id);
    assert_eq!("me", req.member_id);
    assert_eq!(5, req.generation_id);

    Ok(())
}

#[allow(deprecated)]
#[test]
fn follower_heartbeat_ok_yields_heartbeat() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 2)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    _ = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(3)
            .member_id("me".into())
            .leader("leader".into())
            .protocol_name(Some(Assignor::RANGE.into()))
            .protocol_type(Some(CONSUMER.into())),
    )))?;

    let Body::HeartbeatRequest(req) = consumer.next_action(Some(Body::HeartbeatResponse(
        HeartbeatResponse::default().error_code(i16::from(ErrorCode::None)),
    )))?
    else {
        panic!("expected HeartbeatRequest");
    };

    assert_eq!("me", req.member_id);
    assert_eq!(3, req.generation_id);

    Ok(())
}

#[allow(deprecated)]
#[test]
fn follower_rebalance_in_progress_yields_join() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder("g1")
        .topics(["t"])
        .metadata(make_metadata(&[("t", 2)]))
        .on_assignment(Some(Arc::new(
            |group: String, assignment: MemberAssignment| debug!(group, %assignment),
        )))
        .build();

    _ = consumer
        .next_action(Some(Body::JoinGroupResponse(
            JoinGroupResponse::default()
                .error_code(i16::from(ErrorCode::None))
                .generation_id(4)
                .member_id("me".into())
                .leader("leader".into())
                .protocol_name(Some(Assignor::RANGE.into()))
                .protocol_type(Some(CONSUMER.into())),
        )))
        .inspect(|req| debug!(?req))?;

    let Body::JoinGroupRequest(req) = consumer
        .next_action(Some(Body::HeartbeatResponse(
            HeartbeatResponse::default().error_code(i16::from(ErrorCode::RebalanceInProgress)),
        )))
        .inspect(|req| debug!(?req))?
    else {
        panic!("expected HeartbeatRequest");
    };

    assert_eq!("me", req.member_id);

    Ok(())
}

/// Characterization test: a `user_data` length claim far beyond the
/// encoded metadata fails at the end of the input. The consumer codec reads
/// `user_data` byte by byte, so it never reserves a buffer of the claimed
/// size, with or without a bound on the decoder.
#[test]
fn member_metadata_user_data_claim_beyond_the_input_fails() -> Result<()> {
    let _guard = init_tracing()?;

    let mut encoded = BytesMut::new();
    encoded.put_i16(0); // version
    encoded.put_i32(0); // topics: none
    encoded.put_i32(100_000_000); // user_data length, no bytes behind it

    let err = MemberMetadata::try_from(encoded.freeze())
        .expect_err("a claimed length beyond the input must be rejected");

    assert_matches!(err, Error::Io(ref io) if io.kind() == io::ErrorKind::UnexpectedEof);
    Ok(())
}

/// Characterization test: as for `MemberMetadata`, a `user_data` length
/// claim beyond the encoded assignment fails at the end of the input.
#[test]
fn member_assignment_user_data_claim_beyond_the_input_fails() -> Result<()> {
    let _guard = init_tracing()?;

    let mut encoded = BytesMut::new();
    encoded.put_i16(0); // version
    encoded.put_i32(0); // assigned_partitions: none
    encoded.put_i32(100_000_000); // user_data length, no bytes behind it

    let err = MemberAssignment::try_from(encoded.freeze())
        .expect_err("a claimed length beyond the input must be rejected");

    assert_matches!(err, Error::Io(ref io) if io.kind() == io::ErrorKind::UnexpectedEof);
    Ok(())
}

const GROUP_ID: &str = "g1";
const TOPIC: &str = "t";
const MEMBER_ID: &str = "me";
const OTHER_MEMBER_ID: &str = "other";
const GENERATION_ID: i32 = 1;

/// The member id that a JoinGroup request carries when the consumer joins as a new member.
const NO_MEMBER_ID: &str = "";

/// The generation that a JoinGroup request's subscription carries when the consumer has none.
const NO_GENERATION_ID: i32 = -1;

/// The leader ids that make the consumer under test the group's leader, and then a follower.
const LEADER_IDS: [&str; 2] = [MEMBER_ID, OTHER_MEMBER_ID];

/// Returns a consumer that joined generation [`GENERATION_ID`] as [`MEMBER_ID`], in a group
/// that `leader_id` leads, and that waits for its SyncGroup response.
#[allow(deprecated)]
fn awaiting_sync(leader_id: &str) -> Result<GroupConsumer, Error> {
    let mut consumer = GroupConsumer::builder(GROUP_ID)
        .topics([TOPIC])
        .metadata(make_metadata(&[(TOPIC, 1)]))
        .build();

    _ = consumer.next_action(Some(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(GENERATION_ID)
            .member_id(MEMBER_ID.into())
            .leader(leader_id.into())
            .protocol_name(Some(Assignor::RANGE.into()))
            .protocol_type(Some(CONSUMER.into()))
            .members(Some(vec![
                JoinGroupResponseMember::default()
                    .member_id(MEMBER_ID.into())
                    .metadata(member_meta(&[TOPIC])?),
            ])),
    )))?;

    Ok(consumer)
}

/// Returns a consumer like [`awaiting_sync`] that also received partition 0 of [`TOPIC`] in its
/// SyncGroup response, and that waits for its Heartbeat response.
#[allow(deprecated)]
fn assigned(leader_id: &str) -> Result<GroupConsumer, Error> {
    let mut consumer = awaiting_sync(leader_id)?;

    let assignment = Bytes::try_from(
        &MemberAssignment::default()
            .version(ConsumerProtocolSubscription::V3)
            .assignment(ConsumerProtocolAssignment::default().assigned_partitions([
                TopicPartition {
                    topic: TOPIC.into(),
                    partitions: vec![0],
                },
            ])),
    )?;

    _ = consumer.next_action(Some(Body::SyncGroupResponse(
        SyncGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .assignment(assignment),
    )))?;

    Ok(consumer)
}

/// Asserts that each protocol of `request` subscribes with no generation and no owned
/// partitions, so the coordinator does not count a partition that the consumer gave up.
fn assert_joins_owning_nothing(request: &JoinGroupRequest) -> Result<(), Error> {
    for protocol in request.protocols.as_deref().unwrap_or_default() {
        let metadata = MemberMetadata::try_from(protocol.metadata.clone())?;

        assert_eq!(
            Some(NO_GENERATION_ID),
            metadata.subscription.generation_id,
            "protocol: {}",
            protocol.name
        );
        assert!(
            metadata
                .subscription
                .owned_partitions
                .as_ref()
                .is_none_or(|owned_partitions| owned_partitions.is_empty()),
            "protocol: {}",
            protocol.name
        );
    }

    Ok(())
}

#[test]
fn sync_unknown_member_id_rejoins_without_member_id() -> Result<(), Error> {
    let _guard = init_tracing()?;

    for leader_id in LEADER_IDS {
        let mut consumer = awaiting_sync(leader_id)?;

        let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::SyncGroupResponse(
            SyncGroupResponse::default().error_code(i16::from(ErrorCode::UnknownMemberId)),
        )))?
        else {
            panic!("expected JoinGroupRequest, leader: {leader_id}");
        };

        assert_eq!(NO_MEMBER_ID, req.member_id, "leader: {leader_id}");
        assert_joins_owning_nothing(&req)?;
        assert!(consumer.is_outsider(), "leader: {leader_id}");
        assert_eq!(None, consumer.member_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.generation_id(), "leader: {leader_id}");
        assert_eq!(
            Some(&1),
            consumer.errors()?.get(&ErrorCode::UnknownMemberId),
            "leader: {leader_id}"
        );
    }

    Ok(())
}

#[test]
fn sync_illegal_generation_rejoins_with_member_id() -> Result<(), Error> {
    let _guard = init_tracing()?;

    for leader_id in LEADER_IDS {
        let mut consumer = awaiting_sync(leader_id)?;

        let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::SyncGroupResponse(
            SyncGroupResponse::default().error_code(i16::from(ErrorCode::IllegalGeneration)),
        )))?
        else {
            panic!("expected JoinGroupRequest, leader: {leader_id}");
        };

        assert_eq!(MEMBER_ID, req.member_id, "leader: {leader_id}");
        assert_joins_owning_nothing(&req)?;
        assert!(consumer.is_outsider(), "leader: {leader_id}");
        assert_eq!(Some(MEMBER_ID), consumer.member_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.generation_id(), "leader: {leader_id}");
        assert_eq!(
            Some(&1),
            consumer.errors()?.get(&ErrorCode::IllegalGeneration),
            "leader: {leader_id}"
        );
    }

    Ok(())
}

#[test]
fn heartbeat_illegal_generation_rejoins_with_member_id_and_drops_assignment() -> Result<(), Error> {
    let _guard = init_tracing()?;

    for leader_id in LEADER_IDS {
        let mut consumer = assigned(leader_id)?;

        // The rejoin must give up an assignment that the consumer holds, so the setup must
        // hold one.
        assert!(
            consumer.member_assignment().is_some(),
            "leader: {leader_id}"
        );

        let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::HeartbeatResponse(
            HeartbeatResponse::default().error_code(i16::from(ErrorCode::IllegalGeneration)),
        )))?
        else {
            panic!("expected JoinGroupRequest, leader: {leader_id}");
        };

        assert_eq!(MEMBER_ID, req.member_id, "leader: {leader_id}");
        assert_joins_owning_nothing(&req)?;
        assert!(consumer.is_outsider(), "leader: {leader_id}");
        assert_eq!(None, consumer.generation_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.member_assignment(), "leader: {leader_id}");
        assert_eq!(
            Some(&1),
            consumer.errors()?.get(&ErrorCode::IllegalGeneration),
            "leader: {leader_id}"
        );
    }

    Ok(())
}

#[test]
fn join_unknown_member_id_after_illegal_generation_rejoins_without_member_id() -> Result<(), Error>
{
    let _guard = init_tracing()?;

    for leader_id in LEADER_IDS {
        let mut consumer = assigned(leader_id)?;

        // The illegal generation makes the consumer rejoin with its member id, which the
        // coordinator can then reject as unknown.
        let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::HeartbeatResponse(
            HeartbeatResponse::default().error_code(i16::from(ErrorCode::IllegalGeneration)),
        )))?
        else {
            panic!("expected JoinGroupRequest, leader: {leader_id}");
        };
        assert_eq!(MEMBER_ID, req.member_id, "leader: {leader_id}");

        let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::JoinGroupResponse(
            JoinGroupResponse::default().error_code(i16::from(ErrorCode::UnknownMemberId)),
        )))?
        else {
            panic!("expected JoinGroupRequest, leader: {leader_id}");
        };

        assert_eq!(NO_MEMBER_ID, req.member_id, "leader: {leader_id}");
        assert_joins_owning_nothing(&req)?;
        assert!(consumer.is_outsider(), "leader: {leader_id}");
        assert_eq!(None, consumer.member_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.generation_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.member_assignment(), "leader: {leader_id}");
        assert_eq!(
            Some(&1),
            consumer.errors()?.get(&ErrorCode::UnknownMemberId),
            "leader: {leader_id}"
        );
    }

    Ok(())
}

#[test]
fn heartbeat_unknown_member_id_rejoins_without_member_id_and_drops_assignment() -> Result<(), Error>
{
    let _guard = init_tracing()?;

    for leader_id in LEADER_IDS {
        let mut consumer = assigned(leader_id)?;

        // The rejoin must give up an assignment that the consumer holds, so the setup must
        // hold one.
        assert!(
            consumer.member_assignment().is_some(),
            "leader: {leader_id}"
        );

        let Body::JoinGroupRequest(req) = consumer.next_action(Some(Body::HeartbeatResponse(
            HeartbeatResponse::default().error_code(i16::from(ErrorCode::UnknownMemberId)),
        )))?
        else {
            panic!("expected JoinGroupRequest, leader: {leader_id}");
        };

        assert_eq!(NO_MEMBER_ID, req.member_id, "leader: {leader_id}");
        assert_joins_owning_nothing(&req)?;
        assert!(consumer.is_outsider(), "leader: {leader_id}");
        assert_eq!(None, consumer.member_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.generation_id(), "leader: {leader_id}");
        assert_eq!(None, consumer.member_assignment(), "leader: {leader_id}");
        assert_eq!(
            Some(&1),
            consumer.errors()?.get(&ErrorCode::UnknownMemberId),
            "leader: {leader_id}"
        );
    }

    Ok(())
}

/// Kafka reads a subscription of a later version as the highest version it knows, and ignores
/// the fields that the later version adds.
///
/// [`ConsumerProtocolTest.deserializeFutureSubscriptionVersion`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerProtocolTest.java#L184-L195
#[test]
fn future_subscription_version_decodes_as_version_3() -> Result<()> {
    let mut encoded = BytesMut::new();
    encoded.put_i16(100);
    encoded.put_i32(1);
    encoded.put_i16(5);
    encoded.put_slice(b"topic");
    encoded.put_i32(0);
    encoded.put_i32(1);
    encoded.put_i16(3);
    encoded.put_slice(b"foo");
    encoded.put_i32(1);
    encoded.put_i32(2);
    encoded.put_i32(7);
    encoded.put_i16(4);
    encoded.put_slice(b"rack");
    // A field that only version 100 has.
    encoded.put_i16(3);
    encoded.put_slice(b"bar");

    let decoded = MemberMetadata::try_from(encoded.freeze())?;

    assert_eq!(ConsumerProtocolSubscription::V3, decoded.version);
    assert_eq!(vec!["topic".to_owned()], decoded.subscription.topics);
    assert_eq!(
        Some(vec![TopicPartition {
            topic: "foo".into(),
            partitions: vec![2],
        }]),
        decoded.subscription.owned_partitions
    );
    assert_eq!(Some(7), decoded.subscription.generation_id);
    assert_eq!(Some("rack".into()), decoded.subscription.rack_id);
    Ok(())
}

#[test]
fn future_subscription_version_encodes_as_version_3() -> Result<()> {
    let encoded = Bytes::try_from(
        &MemberMetadata::default().version(100).subscription(
            ConsumerProtocolSubscription::default()
                .topics(["topic".to_owned()])
                .generation_id(Some(7)),
        ),
    )?;

    assert_eq!(&[0, 3], &encoded[..2]);
    assert_eq!(
        Some(7),
        MemberMetadata::try_from(encoded)?
            .subscription
            .generation_id
    );
    Ok(())
}

#[test]
fn negative_subscription_version_does_not_encode() {
    assert!(Bytes::try_from(&MemberMetadata::default().version(-1)).is_err());
}

/// A Kafka consumer that owns more than 1024 partitions of one topic sends them in one array,
/// and Kafka limits only the size of the whole message.
#[test]
fn subscription_with_many_owned_partitions_round_trips() -> Result<()> {
    let owned = TopicPartition {
        topic: "topic".into(),
        partitions: (0..5_000).collect(),
    };

    let encoded = Bytes::try_from(
        &MemberMetadata::default().version(3).subscription(
            ConsumerProtocolSubscription::default()
                .topics(["topic".to_owned()])
                .owned_partitions([owned.clone()].into_iter()),
        ),
    )?;

    assert_eq!(
        Some(vec![owned]),
        MemberMetadata::try_from(encoded)?
            .subscription
            .owned_partitions
    );
    Ok(())
}

/// An array whose length runs past the end of the message fails to decode, instead of
/// allocating for the length.
#[test]
fn subscription_with_an_array_longer_than_the_message_fails() {
    let mut encoded = BytesMut::new();
    encoded.put_i16(3);
    encoded.put_i32(i32::MAX);
    encoded.put_i16(5);
    encoded.put_slice(b"topic");

    assert!(MemberMetadata::try_from(encoded.freeze()).is_err());
}

/// Returns the `cooperative-sticky` metadata of `request`, which the test sends back in a
/// JoinGroup response as the member's subscription.
fn cooperative_metadata(request: &JoinGroupRequest) -> Bytes {
    request
        .protocols
        .as_deref()
        .unwrap_or_default()
        .iter()
        .find(|protocol| protocol.name == Assignor::COOPERATIVE_STICKY)
        .map(|protocol| protocol.metadata.clone())
        .expect("the consumer offers cooperative-sticky")
}

/// Returns the JoinGroup response that makes [`MEMBER_ID`] lead a `cooperative-sticky` group
/// of `generation_id`, with `members` and their metadata.
fn cooperative_join(generation_id: i32, members: &[(&str, Bytes)]) -> Body {
    Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(generation_id)
            .member_id(MEMBER_ID.into())
            .leader(MEMBER_ID.into())
            .protocol_name(Some(Assignor::COOPERATIVE_STICKY.into()))
            .protocol_type(Some(CONSUMER.into()))
            .members(Some(
                members
                    .iter()
                    .map(|(member_id, metadata)| {
                        JoinGroupResponseMember::default()
                            .member_id((*member_id).into())
                            .metadata(metadata.clone())
                    })
                    .collect(),
            )),
    )
}

/// Returns the partitions of [`TOPIC`] that a SyncGroup request assigns to each member.
fn assigned_partitions(body: Body) -> Result<BTreeMap<String, Vec<i32>>, Error> {
    let Body::SyncGroupRequest(request) = body else {
        panic!("expected a SyncGroup request, got {body:?}");
    };
    request
        .assignments
        .unwrap_or_default()
        .into_iter()
        .map(|assignment| {
            let partitions = MemberAssignment::try_from(assignment.assignment)?
                .assignment
                .assigned_partitions
                .into_iter()
                .flat_map(|topic| topic.partitions)
                .collect();
            Ok((assignment.member_id, partitions))
        })
        .collect()
}

/// Returns the SyncGroup response that gives the consumer `partitions` of [`TOPIC`].
fn sync_with(partitions: &[i32]) -> Result<Body, Error> {
    sync_with_version(ConsumerProtocolSubscription::V3, partitions)
}

/// Returns the SyncGroup response that gives the consumer `partitions` of [`TOPIC`] in an
/// assignment of `version`.
fn sync_with_version(version: i16, partitions: &[i32]) -> Result<Body, Error> {
    let assignment = Bytes::try_from(&MemberAssignment::default().version(version).assignment(
        ConsumerProtocolAssignment::default().assigned_partitions([TopicPartition {
            topic: TOPIC.into(),
            partitions: partitions.to_vec(),
        }]),
    ))?;
    Ok(Body::SyncGroupResponse(
        SyncGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .assignment(assignment),
    ))
}

/// A leader that gives up a partition in a `cooperative-sticky` rebalance rejoins at once, as
/// Kafka's consumer does, so that the next rebalance assigns the partition to the member that
/// joined. Without the rejoin, the partition stays unassigned until the group changes again.
#[allow(deprecated)]
#[test]
fn cooperative_leader_rejoins_after_giving_up_a_partition() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let mut consumer = GroupConsumer::builder(GROUP_ID)
        .topics([TOPIC])
        .metadata(make_metadata(&[(TOPIC, 2)]))
        .build();
    let Body::JoinGroupRequest(join) = consumer.next_action(None)? else {
        panic!("expected a JoinGroup request");
    };

    // Alone, the leader takes both partitions and keeps them.
    let assignments = assigned_partitions(consumer.next_action(Some(cooperative_join(
        1,
        &[(MEMBER_ID, cooperative_metadata(&join))],
    )))?)?;
    assert_eq!(vec![0, 1], assignments[MEMBER_ID]);
    assert_matches!(
        consumer.next_action(Some(sync_with(&[0, 1])?))?,
        Body::HeartbeatRequest(_)
    );

    // Another member joins: the leader keeps one partition, and withholds the other from the
    // newcomer until the leader has given it up.
    let Body::JoinGroupRequest(rejoin) = consumer.next_action(Some(Body::HeartbeatResponse(
        HeartbeatResponse::default().error_code(i16::from(ErrorCode::RebalanceInProgress)),
    )))?
    else {
        panic!("expected a JoinGroup request");
    };
    let assignments = assigned_partitions(consumer.next_action(Some(cooperative_join(
        2,
        &[
            (MEMBER_ID, cooperative_metadata(&rejoin)),
            (OTHER_MEMBER_ID, member_meta(&[TOPIC])?),
        ],
    )))?)?;
    let kept = assignments[MEMBER_ID].clone();
    assert_eq!(1, kept.len());
    assert!(assignments[OTHER_MEMBER_ID].is_empty());

    // The leader gave a partition up, so it rejoins, with the generation and the partition
    // that it kept.
    let Body::JoinGroupRequest(second) = consumer.next_action(Some(sync_with(&kept)?))? else {
        panic!("expected the leader to rejoin after it gave up a partition");
    };
    let metadata = MemberMetadata::try_from(cooperative_metadata(&second))?;
    assert_eq!(Some(2), metadata.subscription.generation_id);
    assert_eq!(
        Some(vec![TopicPartition {
            topic: TOPIC.into(),
            partitions: kept.clone(),
        }]),
        metadata.subscription.owned_partitions
    );

    // The second rebalance gives the newcomer the partition that the leader gave up, and the
    // leader, which gives up nothing this time, heartbeats.
    let assignments = assigned_partitions(consumer.next_action(Some(cooperative_join(
        3,
        &[
            (MEMBER_ID, cooperative_metadata(&second)),
            (OTHER_MEMBER_ID, member_meta(&[TOPIC])?),
        ],
    )))?)?;
    assert_eq!(kept, assignments[MEMBER_ID]);
    assert_eq!(1, assignments[OTHER_MEMBER_ID].len());
    assert_ne!(kept, assignments[OTHER_MEMBER_ID]);
    assert_matches!(
        consumer.next_action(Some(sync_with(&kept)?))?,
        Body::HeartbeatRequest(_)
    );

    Ok(())
}

/// Returns the metadata that `request` sends for the protocol `name`.
fn protocol_metadata(request: &JoinGroupRequest, name: &str) -> Bytes {
    request
        .protocols
        .as_deref()
        .unwrap_or_default()
        .iter()
        .find(|protocol| protocol.name == name)
        .map(|protocol| protocol.metadata.clone())
        .expect("the consumer offers the protocol")
}

/// Returns the JoinGroup response of `generation_id` that chose `protocol`, in a group that
/// `leader_id` leads. When the consumer under test leads, the response lists it, with the
/// subscription of `join`, and [`OTHER_MEMBER_ID`].
fn join_response(
    protocol: &str,
    generation_id: i32,
    leader_id: &str,
    join: &JoinGroupRequest,
) -> Result<Body, Error> {
    let members = (leader_id == MEMBER_ID)
        .then(|| -> Result<_, Error> {
            Ok(vec![
                JoinGroupResponseMember::default()
                    .member_id(MEMBER_ID.into())
                    .metadata(protocol_metadata(join, protocol)),
                JoinGroupResponseMember::default()
                    .member_id(OTHER_MEMBER_ID.into())
                    .metadata(member_meta(&[TOPIC])?),
            ])
        })
        .transpose()?;

    Ok(Body::JoinGroupResponse(
        JoinGroupResponse::default()
            .error_code(i16::from(ErrorCode::None))
            .generation_id(generation_id)
            .member_id(MEMBER_ID.into())
            .leader(leader_id.into())
            .protocol_name(Some(protocol.into()))
            .protocol_type(Some(CONSUMER.into()))
            .members(members),
    ))
}

/// Returns a consumer that owns partitions 0 and 1 of [`TOPIC`] in generation 1 of a group
/// that chose `protocol`, and the JoinGroup request that it sends when the group rebalances.
#[allow(deprecated)]
fn owning_both(protocol: &str) -> Result<(GroupConsumer, JoinGroupRequest), Error> {
    let mut consumer = GroupConsumer::builder(GROUP_ID)
        .topics([TOPIC])
        .metadata(make_metadata(&[(TOPIC, 2)]))
        .build();
    let Body::JoinGroupRequest(join) = consumer.next_action(None)? else {
        panic!("expected a JoinGroup request");
    };
    _ = consumer.next_action(Some(join_response(protocol, 1, OTHER_MEMBER_ID, &join)?))?;
    assert_matches!(
        consumer.next_action(Some(sync_with(&[0, 1])?))?,
        Body::HeartbeatRequest(_)
    );

    let Body::JoinGroupRequest(rejoin) = consumer.next_action(Some(Body::HeartbeatResponse(
        HeartbeatResponse::default().error_code(i16::from(ErrorCode::RebalanceInProgress)),
    )))?
    else {
        panic!("expected a JoinGroup request");
    };
    Ok((consumer, rejoin))
}

/// A member that an assignment takes partitions from rejoins at once only when the group chose a
/// cooperative assignor, as a leader or as a follower. In an eager group it gave up every
/// partition before it joined, as Kafka's consumer does, so it heartbeats.
#[allow(deprecated)]
#[test]
fn losing_a_partition_rejoins_only_in_a_cooperative_group() -> Result<(), Error> {
    let _guard = init_tracing()?;

    for protocol in [
        Assignor::COOPERATIVE_STICKY,
        Assignor::RANGE,
        Assignor::ROUND_ROBIN,
    ] {
        for leader_id in LEADER_IDS {
            let (mut consumer, rejoin) = owning_both(protocol)?;
            _ = consumer.next_action(Some(join_response(protocol, 2, leader_id, &rejoin)?))?;

            let next = consumer.next_action(Some(sync_with(&[0])?))?;
            if protocol == Assignor::COOPERATIVE_STICKY {
                assert_matches!(next, Body::JoinGroupRequest(_), "leader: {leader_id}");
            } else {
                assert_matches!(
                    next,
                    Body::HeartbeatRequest(_),
                    "{protocol}, leader: {leader_id}"
                );
            }
        }
    }

    Ok(())
}

/// A SyncGroup that fails because the group began another rebalance gives the member no
/// assignment, so it rejoins with the partitions that it owned when it joined and the generation
/// that it joined, as Kafka's consumer does. A cooperative leader then withholds them from the
/// other members until this one gives them up.
#[allow(deprecated)]
#[test]
fn a_failed_sync_rejoins_with_the_owned_partitions() -> Result<(), Error> {
    let _guard = init_tracing()?;

    for leader_id in LEADER_IDS {
        let (mut consumer, rejoin) = owning_both(Assignor::COOPERATIVE_STICKY)?;
        _ = consumer.next_action(Some(join_response(
            Assignor::COOPERATIVE_STICKY,
            2,
            leader_id,
            &rejoin,
        )?))?;

        let Body::JoinGroupRequest(again) = consumer.next_action(Some(Body::SyncGroupResponse(
            SyncGroupResponse::default()
                .error_code(i16::from(ErrorCode::RebalanceInProgress))
                .assignment(Bytes::new()),
        )))?
        else {
            panic!("expected a JoinGroup request, leader: {leader_id}");
        };

        let metadata = MemberMetadata::try_from(cooperative_metadata(&again))?;
        assert_eq!(
            Some(2),
            metadata.subscription.generation_id,
            "leader: {leader_id}"
        );
        assert_eq!(
            Some(vec![TopicPartition {
                topic: TOPIC.into(),
                partitions: vec![0, 1],
            }]),
            metadata.subscription.owned_partitions,
            "leader: {leader_id}"
        );
    }

    Ok(())
}

/// A member assigned partition 1 in generation 2, by an assignment of version 0, 1 or 2,
/// rejoins with a version 3 subscription that claims partition 1. After a heartbeat it claims
/// it in generation 2, and after the SyncGroup of generation 3 fails, in generation 3.
#[allow(deprecated)]
#[test]
fn rejoin_after_an_older_assignment_carries_ownership() -> Result<(), Error> {
    let _guard = init_tracing()?;

    for version in [0, 1, 2] {
        let mut consumer = GroupConsumer::builder(GROUP_ID)
            .topics([TOPIC])
            .metadata(make_metadata(&[(TOPIC, 2)]))
            .build();
        let Body::JoinGroupRequest(join) = consumer.next_action(None)? else {
            panic!("expected a JoinGroup request");
        };
        _ = consumer.next_action(Some(join_response(
            Assignor::COOPERATIVE_STICKY,
            2,
            OTHER_MEMBER_ID,
            &join,
        )?))?;
        assert_matches!(
            consumer.next_action(Some(sync_with_version(version, &[1])?))?,
            Body::HeartbeatRequest(_)
        );

        let Body::JoinGroupRequest(rejoin) =
            consumer.next_action(Some(Body::HeartbeatResponse(
                HeartbeatResponse::default().error_code(i16::from(ErrorCode::RebalanceInProgress)),
            )))?
        else {
            panic!("expected a JoinGroup request, version: {version}");
        };
        let owned = Some(vec![TopicPartition {
            topic: TOPIC.into(),
            partitions: vec![1],
        }]);
        let metadata = MemberMetadata::try_from(cooperative_metadata(&rejoin))?;
        assert_eq!(
            ConsumerProtocolSubscription::V3,
            metadata.version,
            "version: {version}"
        );
        assert_eq!(
            Some(2),
            metadata.subscription.generation_id,
            "version: {version}"
        );
        assert_eq!(
            owned, metadata.subscription.owned_partitions,
            "version: {version}"
        );

        _ = consumer.next_action(Some(join_response(
            Assignor::COOPERATIVE_STICKY,
            3,
            OTHER_MEMBER_ID,
            &rejoin,
        )?))?;
        let Body::JoinGroupRequest(again) = consumer.next_action(Some(Body::SyncGroupResponse(
            SyncGroupResponse::default()
                .error_code(i16::from(ErrorCode::RebalanceInProgress))
                .assignment(Bytes::new()),
        )))?
        else {
            panic!("expected a JoinGroup request, version: {version}");
        };
        let metadata = MemberMetadata::try_from(cooperative_metadata(&again))?;
        assert_eq!(
            ConsumerProtocolSubscription::V3,
            metadata.version,
            "version: {version}"
        );
        assert_eq!(
            Some(3),
            metadata.subscription.generation_id,
            "version: {version}"
        );
        assert_eq!(
            owned, metadata.subscription.owned_partitions,
            "version: {version}"
        );
    }

    Ok(())
}
