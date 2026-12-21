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

//! How a static member, with a group instance id, differs from a dynamic one.

use super::*;

const INSTANCE_ID: &str = "instance-1";

fn static_member() -> MemberConfig {
    MemberConfig {
        group_instance_id: Some(INSTANCE_ID.into()),
        ..eager()
    }
}

/// A static member sends its group instance id in each JoinGroup, SyncGroup and Heartbeat
/// request.
#[test]
fn static_member_sends_its_instance_id() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(static_member(), &[TOPIC1], now)?;
    discover(&mut member, now)?;

    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Some(INSTANCE_ID.to_owned()),
        body::<JoinGroupRequest>(&join)?.group_instance_id
    );
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );

    let sync = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Some(INSTANCE_ID.to_owned()),
        body::<SyncGroupRequest>(&sync)?.group_instance_id
    );
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    let due = now + Duration::from_secs(3);
    let heartbeat = next_request_after_revocation(&mut member, due)?;
    assert_eq!(
        Some(INSTANCE_ID.to_owned()),
        body::<HeartbeatRequest>(&heartbeat)?.group_instance_id
    );
    Ok(())
}

/// Kafka's [`maybeLeaveGroup`] sends no LeaveGroup request for a static member, also when it
/// unsubscribes or stops polling, and resets the generation.
///
/// [`maybeLeaveGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1164-L1188
#[test]
fn static_member_never_sends_leave_group() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(static_member(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.unsubscribe(now);
    member.revocation_complete();
    assert_matches!(member.next_request(now), None);
    assert_eq!(&Generation::NONE, member.generation());

    let now = Instant::now();
    let mut member = stable_member(
        MemberConfig {
            max_poll_interval: Duration::from_secs(4),
            ..static_member()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;
    let due = now + Duration::from_secs(3);
    let heartbeat = next_request_after_revocation(&mut member, due)?;
    member.on_response(heartbeat.id, Ok(heartbeat_response(ErrorCode::None)), due);

    let expired = now + Duration::from_secs(4);
    assert_matches!(member.next_request(expired), None);
    assert_eq!(MemberState::Unjoined, member.state());
    assert_eq!(&Generation::NONE, member.generation());
    Ok(())
}

/// A JoinGroup response that makes a returning static member the leader, and tells it to skip
/// the assignment.
fn skip_assignment_joined() -> Result<Body, Error> {
    Ok(JoinGroupResponse::default()
        .generation_id(2)
        .protocol_type(Some(CONSUMER.into()))
        .protocol_name(Some(Assignor::RANGE.into()))
        .leader(MEMBER_ID.into())
        .member_id(MEMBER_ID.into())
        .skip_assignment(Some(true))
        .members(Some(vec![
            subscription(MEMBER_ID, &[TOPIC1])?,
            subscription("consumer-2", &[TOPIC2])?,
        ]))
        .into())
}

/// Kafka's [`testOnLeaderElectedShouldSkipAssignment`]: a returning static leader that the
/// coordinator tells to skip the assignment sends an empty SyncGroup request, after it fetched
/// the metadata of the group's topics.
///
/// [`testOnLeaderElectedShouldSkipAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L412-L437
#[test]
fn skipped_assignment_sends_an_empty_sync_group_request() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(static_member(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(join.id, Ok(skip_assignment_joined()?), now);

    let request = next_request_after_revocation(&mut member, now)?;
    _ = body::<MetadataRequest>(&request)?;
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 1), (TOPIC2, 1)]).into()),
        now,
    );

    let sync = body::<SyncGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(Some(Vec::new()), sync.assignments);
    Ok(())
}

/// Kafka's [`testStaticLeaderRejoinsGroupAndCanTriggersRebalance`] and
/// [`testStaticLeaderRejoinsGroupAndCanDetectMetadataChangesForOtherMembers`]: a static leader
/// that skipped the assignment still rejoins when the metadata of a member's topic changes.
///
/// [`testStaticLeaderRejoinsGroupAndCanTriggersRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1976-L2003
/// [`testStaticLeaderRejoinsGroupAndCanDetectMetadataChangesForOtherMembers`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2005-L2035
#[test]
fn static_leader_that_skipped_the_assignment_watches_the_metadata() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(static_member(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(join.id, Ok(skip_assignment_joined()?), now);
    let request = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 1), (TOPIC2, 1)]).into()),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    driver_metadata(&mut member, &metadata(&[(TOPIC2, 2)]));

    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(Some("cached metadata has changed".into()), join.reason);
    Ok(())
}
