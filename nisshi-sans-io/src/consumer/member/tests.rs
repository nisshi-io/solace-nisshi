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

//! Tests of the member, most of them ports of Kafka 3.9.1's `AbstractCoordinatorTest` and
//! `ConsumerCoordinatorTest`. Each port names its Java test.

use std::{assert_matches, collections::BTreeSet, time::Instant};

use bytes::Bytes;

use super::*;
use crate::{
    consumer::ConsumerProtocolAssignment,
    find_coordinator_response::Coordinator as FoundCoordinator,
    join_group_response::JoinGroupResponseMember,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
};

mod configuration;
mod discovery;
mod heartbeat;
mod join;
mod leader_metadata;
mod leave;
mod rebalance_cooperative;
mod rebalance_eager;
mod static_member;
mod sync;

const GROUP_ID: &str = "group-id";
const TOPIC1: &str = "topic1";
const TOPIC2: &str = "topic2";
const MEMBER_ID: &str = "consumer-1";
const LEADER_ID: &str = "leader-id";
const COORDINATOR_NODE_ID: i32 = 1;

/// The configuration of an eager member, with `range` as its only assignor.
fn eager() -> MemberConfig {
    MemberConfig {
        assignors: vec![Assignor::Range],
        ..MemberConfig::new(GROUP_ID)
    }
}

/// The configuration of a cooperative member, with `cooperative-sticky` as its only assignor.
fn cooperative() -> MemberConfig {
    MemberConfig {
        assignors: vec![Assignor::CooperativeSticky],
        ..MemberConfig::new(GROUP_ID)
    }
}

/// Returns a member of `config` that subscribes to `topics`, and whose application polled at
/// `now`.
fn subscribed_member(
    config: MemberConfig,
    topics: &[&str],
    now: Instant,
) -> Result<ClassicGroupMember, Error> {
    let mut member = ClassicGroupMember::new(config)?;
    member.subscribe(topics.iter().map(|topic| (*topic).to_owned()), now)?;
    member.poll(now);
    Ok(member)
}

/// Returns the next request of `member`, and an error when it has none.
fn next_request(member: &mut ClassicGroupMember, now: Instant) -> Result<OutboundRequest, Error> {
    member
        .next_request(now)
        .ok_or_else(|| Error::Message("the member has no request to send".into()))
}

/// Returns the next request of `member`. When it has none, the application first completes
/// the revocation that the member may wait for.
fn next_request_after_revocation(
    member: &mut ClassicGroupMember,
    now: Instant,
) -> Result<OutboundRequest, Error> {
    match member.next_request(now) {
        Some(request) => Ok(request),
        None => {
            member.revocation_complete();
            next_request(member, now)
        }
    }
}

/// Returns the body of `request` as a `T`, and an error for a body of another type.
fn body<T>(request: &OutboundRequest) -> Result<T, Error>
where
    T: TryFrom<Body, Error = Error>,
{
    T::try_from(request.body.clone())
}

/// Returns the subscription that `request` sends to its first assignor.
fn first_subscription(request: &OutboundRequest) -> Result<ConsumerProtocolSubscription, Error> {
    let join = body::<JoinGroupRequest>(request)?;
    let protocol = join
        .protocols
        .as_deref()
        .unwrap_or_default()
        .first()
        .cloned()
        .ok_or_else(|| Error::Message("no protocol".into()))?;
    MemberMetadata::try_from(protocol.metadata).map(|metadata| metadata.subscription)
}

/// Returns every event that `member` raised since the last call.
fn events(member: &mut ClassicGroupMember) -> Vec<MemberEvent> {
    std::iter::from_fn(|| member.next_event()).collect()
}

fn partitions(partitions: &[(&str, i32)]) -> BTreeSet<Partition> {
    partitions
        .iter()
        .map(|(topic, index)| Partition::new(*topic, *index))
        .collect()
}

fn protocol_name(member: &ClassicGroupMember) -> &'static str {
    match member.rebalance_protocol() {
        RebalanceProtocol::Eager => Assignor::RANGE,
        RebalanceProtocol::Cooperative => Assignor::COOPERATIVE_STICKY,
    }
}

fn found_coordinator(error: ErrorCode) -> Body {
    FindCoordinatorResponse::default()
        .coordinators(Some(vec![
            FoundCoordinator::default()
                .key(GROUP_ID.into())
                .node_id(COORDINATOR_NODE_ID)
                .host("localhost".into())
                .port(9092)
                .error_code(error.into()),
        ]))
        .into()
}

/// Answers the FindCoordinator request of `member` with a coordinator.
fn discover(member: &mut ClassicGroupMember, now: Instant) -> Result<(), Error> {
    let request = next_request(member, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    member.on_response(request.id, Ok(found_coordinator(ErrorCode::None)), now);
    Ok(())
}

/// A JoinGroup response that makes `member_id` a member of `generation_id`, led by `leader`,
/// with `protocol` as the group's assignor.
fn joined(generation_id: i32, member_id: &str, leader: &str, protocol: &str) -> Body {
    JoinGroupResponse::default()
        .generation_id(generation_id)
        .protocol_type(Some(CONSUMER.into()))
        .protocol_name(Some(protocol.into()))
        .leader(leader.into())
        .member_id(member_id.into())
        .members(Some(Vec::new()))
        .into()
}

fn join_error(error: ErrorCode, member_id: &str) -> Body {
    JoinGroupResponse::default()
        .error_code(error.into())
        .generation_id(-1)
        .member_id(member_id.into())
        .into()
}

/// The bytes of an assignment of `assigned`.
fn assignment(assigned: &[(&str, i32)]) -> Result<Bytes, Error> {
    let grouped = Partition::group(&partitions(assigned));
    Bytes::try_from(
        &MemberAssignment::default()
            .version(ConsumerProtocolSubscription::V3)
            .assignment(ConsumerProtocolAssignment::default().assigned_partitions(grouped)),
    )
}

/// A SyncGroup response that assigns `assigned`.
fn synced(assigned: &[(&str, i32)]) -> Result<Body, Error> {
    Ok(SyncGroupResponse::default()
        .protocol_type(Some(CONSUMER.into()))
        .assignment(assignment(assigned)?)
        .into())
}

fn sync_error(error: ErrorCode) -> Body {
    SyncGroupResponse::default().error_code(error.into()).into()
}

fn heartbeat_response(error: ErrorCode) -> Body {
    HeartbeatResponse::default().error_code(error.into()).into()
}

fn metadata(topics: &[(&str, i32)]) -> MetadataResponse {
    MetadataResponse::default().topics(Some(
        topics
            .iter()
            .map(|(topic, count)| {
                MetadataResponseTopic::default()
                    .name(Some((*topic).into()))
                    .partitions(Some(
                        (0..*count)
                            .map(|index| {
                                MetadataResponsePartition::default().partition_index(index)
                            })
                            .collect(),
                    ))
            })
            .collect(),
    ))
}

/// Passes `metadata` to `member` as the response to a Metadata request that the driver sent
/// itself, at this point.
fn driver_metadata(member: &mut ClassicGroupMember, metadata: &MetadataResponse) {
    let id = member.new_request_id();
    member.update_metadata(id, metadata);
}

/// The metadata of a member that subscribes to `topics`, as a JoinGroup response lists it.
fn subscription(member_id: &str, topics: &[&str]) -> Result<JoinGroupResponseMember, Error> {
    Bytes::try_from(
        &MemberMetadata::default()
            .version(ConsumerProtocolSubscription::V3)
            .subscription(
                ConsumerProtocolSubscription::default()
                    .topics(topics.iter().map(|topic| (*topic).to_owned())),
            ),
    )
    .map(|metadata| {
        JoinGroupResponseMember::default()
            .member_id(member_id.into())
            .metadata(metadata)
    })
}

/// Sends the JoinGroup and SyncGroup requests of `member`, and answers them so that it joins
/// `generation_id` as `member_id`, a follower, with `assigned`.
fn join_as_follower(
    member: &mut ClassicGroupMember,
    now: Instant,
    generation_id: i32,
    member_id: &str,
    assigned: &[(&str, i32)],
) -> Result<(), Error> {
    let join = next_request(member, now)?;
    _ = body::<JoinGroupRequest>(&join)?;
    let protocol = protocol_name(member);
    member.on_response(
        join.id,
        Ok(joined(generation_id, member_id, LEADER_ID, protocol)),
        now,
    );

    let sync = next_request(member, now)?;
    _ = body::<SyncGroupRequest>(&sync)?;
    member.on_response(sync.id, Ok(synced(assigned)?), now);
    Ok(())
}

/// Returns a member of `config` that subscribes to `topics`, and that is stable in generation 1
/// as [`MEMBER_ID`] with `assigned`, with its events read.
fn stable_member(
    config: MemberConfig,
    topics: &[&str],
    assigned: &[(&str, i32)],
    now: Instant,
) -> Result<ClassicGroupMember, Error> {
    let mut member = subscribed_member(config, topics, now)?;
    discover(&mut member, now)?;
    join_as_follower(&mut member, now, 1, MEMBER_ID, assigned)?;
    assert_eq!(MemberState::Stable, member.state());
    _ = events(&mut member);
    Ok(member)
}

#[test]
fn member_does_nothing_before_the_application_polls() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = ClassicGroupMember::new(eager())?;
    member.subscribe([TOPIC1.to_owned()], now)?;

    assert_matches!(member.next_request(now), None);
    Ok(())
}

#[test]
fn member_does_nothing_without_a_subscription() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = ClassicGroupMember::new(eager())?;
    member.poll(now);

    assert_matches!(member.next_request(now), None);
    assert_eq!(None, member.next_deadline());
    Ok(())
}

#[test]
fn outcome_of_an_unknown_request_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    member.on_response(RequestId(99), Ok(found_coordinator(ErrorCode::None)), now);

    assert_eq!(None, member.coordinator());
    Ok(())
}

/// A driver that answers a request with the response of another API has a bug. The member
/// raises it, and treats the request as disconnected.
#[test]
fn response_of_another_api_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    let request = next_request(&mut member, now)?;

    member.on_response(request.id, Ok(heartbeat_response(ErrorCode::None)), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(
            MemberError::UnexpectedResponse {
                expected: "FindCoordinatorResponse",
                received: "HeartbeatResponse",
            }
        ))]
    );
    assert_eq!(None, member.coordinator());
    Ok(())
}

#[test]
fn fatal_error_names_the_api_and_the_error_code() {
    assert_eq!(
        "Heartbeat response: FencedInstanceId (82): The broker rejected this static consumer \
         since another consumer with the same group.instance.id has registered with a \
         different member.id.",
        Error::from(MemberError::Response {
            api: "Heartbeat",
            error: ErrorCode::FencedInstanceId,
        })
        .to_string()
    );
    assert!(
        Error::ApiError(ErrorCode::NotCoordinator)
            .to_string()
            .starts_with("NotCoordinator (16): ")
    );
}
