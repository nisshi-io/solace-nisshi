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

//! How a member heartbeats, and what each Heartbeat response does to it.

use super::*;

const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(3);

/// Returns a stable member that owns `topic1-0`, and the time at which its first heartbeat is
/// due.
fn heartbeating(config: MemberConfig) -> Result<(ClassicGroupMember, Instant), Error> {
    let now = Instant::now();
    let member = stable_member(config, &[TOPIC1], &[(TOPIC1, 0)], now)?;
    Ok((member, now + HEARTBEAT_INTERVAL))
}

fn send_heartbeat(member: &mut ClassicGroupMember, now: Instant) -> Result<OutboundRequest, Error> {
    let request = next_request(member, now)?;
    _ = body::<HeartbeatRequest>(&request)?;
    Ok(request)
}

/// Kafka's [`testNormalHeartbeat`]: a stable member heartbeats once per interval with its
/// generation.
///
/// [`testNormalHeartbeat`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L485-L507
#[test]
fn stable_member_heartbeats_once_per_interval() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;

    assert_eq!(Some(due), member.next_deadline());
    assert_matches!(member.next_request(due - Duration::from_millis(1)), None);

    let request = send_heartbeat(&mut member, due)?;
    let heartbeat = body::<HeartbeatRequest>(&request)?;
    assert_eq!(GROUP_ID, heartbeat.group_id);
    assert_eq!(1, heartbeat.generation_id);
    assert_eq!(MEMBER_ID, heartbeat.member_id);
    assert_eq!(None, heartbeat.group_instance_id);
    assert_eq!(Duration::from_secs(30), request.timeout);

    member.on_response(request.id, Ok(heartbeat_response(ErrorCode::None)), due);
    assert_eq!(MemberState::Stable, member.state());
    assert_matches!(member.next_request(due), None);
    assert_eq!(Some(due + HEARTBEAT_INTERVAL), member.next_deadline());
    Ok(())
}

/// Kafka restarts the heartbeat timer when it sends a heartbeat, and sends the next one when
/// the timer expires, also without a response to the previous one.
#[test]
fn heartbeat_follows_the_interval_without_a_response() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;

    _ = send_heartbeat(&mut member, due)?;
    _ = send_heartbeat(&mut member, due + HEARTBEAT_INTERVAL)?;
    Ok(())
}

/// Kafka's [`testHeartbeatSentWhenCompletingRebalance`]: a member heartbeats while it waits for
/// its assignment, and a rebalance in progress then keeps its generation.
///
/// [`testHeartbeatSentWhenCompletingRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L865-L882
#[test]
fn completing_member_heartbeats() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    _ = body::<SyncGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    let generation = member.generation().clone();

    let due = now + HEARTBEAT_INTERVAL;
    let heartbeat = send_heartbeat(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::RebalanceInProgress)),
        due,
    );

    assert_eq!(&generation, member.generation());
    assert_eq!(MemberState::CompletingRebalance, member.state());
    assert_matches!(member.next_request(due), None);
    Ok(())
}

#[test]
fn member_does_not_heartbeat_before_it_joins() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    _ = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;

    assert_eq!(MemberState::PreparingRebalance, member.state());
    assert_matches!(member.next_request(now + Duration::from_secs(10)), None);
    Ok(())
}

/// Kafka's heartbeat thread stops while a member rejoins, also after its heartbeat is due.
#[test]
fn rejoining_member_does_not_heartbeat() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;
    member.enforce_rebalance(None);
    _ = body::<JoinGroupRequest>(&next_request_after_revocation(
        &mut member,
        due - Duration::from_secs(1),
    )?)?;

    assert_matches!(member.next_request(due), None);
    Ok(())
}

/// Kafka's [`HeartbeatResponseHandler`] asks for a rejoin on a rebalance in progress only in a
/// stable member. The response to an earlier heartbeat that arrives after a reset keeps the
/// reason of the reset.
///
/// [`HeartbeatResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1251-L1261
#[test]
fn rebalance_in_progress_after_a_reset_keeps_the_reason() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;
    let first = send_heartbeat(&mut member, due)?;
    let second = send_heartbeat(&mut member, due + HEARTBEAT_INTERVAL)?;
    let now = due + HEARTBEAT_INTERVAL;

    member.on_response(
        second.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        now,
    );
    member.on_response(
        first.id,
        Ok(heartbeat_response(ErrorCode::RebalanceInProgress)),
        now,
    );

    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(
        Some("encountered UNKNOWN_MEMBER_ID from HEARTBEAT response".into()),
        join.reason
    );
    Ok(())
}

/// Kafka's [`HeartbeatResponseHandler`] asks a stable member to rejoin on a rebalance in
/// progress, and keeps its generation.
///
/// [`HeartbeatResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1251-L1257
#[test]
fn rebalance_in_progress_rejoins_a_stable_member() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;
    let heartbeat = send_heartbeat(&mut member, due)?;

    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::RebalanceInProgress)),
        due,
    );

    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, due)?)?;
    assert_eq!(Some("group is already rebalancing".into()), join.reason);
    assert_eq!(MEMBER_ID, join.member_id);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(revoked)] if *revoked == partitions(&[(TOPIC1, 0)])
    );
    Ok(())
}

/// Kafka's [`testHeartbeatRebalanceInProgressResponseDuringRebalancing`]: a rebalance in
/// progress during a rebalance keeps the generation.
///
/// [`testHeartbeatRebalanceInProgressResponseDuringRebalancing`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L952-L986
#[test]
fn rebalance_in_progress_during_a_rebalance_keeps_the_generation() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;
    let heartbeat = send_heartbeat(&mut member, due)?;
    member.enforce_rebalance(Some("test".into()));
    let join = next_request_after_revocation(&mut member, due)?;
    let generation = member.generation().clone();

    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::RebalanceInProgress)),
        due,
    );
    assert_eq!(&generation, member.generation());

    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        due,
    );
    let sync = next_request_after_revocation(&mut member, due)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), due);
    assert_eq!(&generation, member.generation());
    assert_eq!(MemberState::Stable, member.state());
    Ok(())
}

/// Kafka's [`testIllegalGeneration`]: the member resets its generation, keeps its member id,
/// and loses its partitions when it rejoins.
///
/// [`testIllegalGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L729-L756
#[test]
fn illegal_generation_rejoins_with_the_member_id_and_loses_the_partitions() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;
    let heartbeat = send_heartbeat(&mut member, due)?;

    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::IllegalGeneration)),
        due,
    );

    assert_eq!(MemberState::Unjoined, member.state());
    assert_eq!(None, member.generation_if_stable());
    assert_eq!(&partitions(&[(TOPIC1, 0)]), member.assignment());
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, due)?)?;
    assert_eq!(MEMBER_ID, join.member_id);
    assert_eq!(
        Some("encountered ILLEGAL_GENERATION from HEARTBEAT response".into()),
        join.reason
    );
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)])
    );
    assert!(member.assignment().is_empty());
    Ok(())
}

/// The member waits for the application to acknowledge a loss as it waits for a revocation,
/// and names the lost partition in [`MemberEvent::RevocationTimedOut`] when the wait ends.
#[test]
fn loss_that_the_application_does_not_acknowledge_times_out() -> Result<(), Error> {
    let rebalance_timeout = Duration::from_secs(10);
    let (mut member, due) = heartbeating(MemberConfig {
        max_poll_interval: rebalance_timeout,
        ..eager()
    })?;
    let heartbeat = send_heartbeat(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::IllegalGeneration)),
        due,
    );
    assert_matches!(member.next_request(due), None);

    let timeout = due + rebalance_timeout;
    member.poll(timeout);
    _ = body::<JoinGroupRequest>(&next_request(&mut member, timeout)?)?;
    let lost = partitions(&[(TOPIC1, 0)]);
    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::PartitionsLost(_),
            MemberEvent::RevocationTimedOut(timed_out),
        ] if *timed_out == lost
    );
    Ok(())
}

/// Kafka's [`testUnknownMemberId`]: the member resets its generation and its member id, and
/// loses its partitions when it rejoins.
///
/// [`testUnknownMemberId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L913-L940
#[test]
fn unknown_member_id_rejoins_without_a_member_id_and_loses_the_partitions() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;
    let heartbeat = send_heartbeat(&mut member, due)?;

    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        due,
    );

    assert_eq!(&Generation::NONE, member.generation());
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, due)?)?;
    assert_eq!("", join.member_id);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)])
    );
    Ok(())
}

/// Kafka's [`testHeartbeatRequestWithFencedInstanceIdException`]: a fenced static member
/// resets its generation, and the error is raised out of `poll`. This test also checks that,
/// once the application polls again, the member reports its partitions lost and joins.
///
/// [`testHeartbeatRequestWithFencedInstanceIdException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L1022-L1044
#[test]
fn fenced_instance_id_is_fatal() -> Result<(), Error> {
    let (mut member, due) = heartbeating(MemberConfig {
        group_instance_id: Some("instance-1".into()),
        ..eager()
    })?;
    let heartbeat = send_heartbeat(&mut member, due)?;

    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::FencedInstanceId)),
        due,
    );

    assert_eq!(&Generation::NONE, member.generation());
    // The member keeps its partitions until the application polls again after the error.
    assert_eq!(&partitions(&[(TOPIC1, 0)]), member.assignment());
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(MemberError::Response {
            error: ErrorCode::FencedInstanceId,
            ..
        }))]
    );
    assert_matches!(member.next_request(due), None);

    // The next poll goes on with the join, which reports the partitions lost first.
    member.poll(due);
    assert_matches!(member.next_request(due), None);
    assert!(member.assignment().is_empty());
    let lost = partitions(&[(TOPIC1, 0)]);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(partitions)] if *partitions == lost
    );

    member.revocation_complete();
    _ = body::<JoinGroupRequest>(&next_request(&mut member, due)?)?;
    Ok(())
}

/// Kafka's [`testHeartbeatIllegalGenerationResponseWithOldGeneration`],
/// [`testHeartbeatUnknownMemberResponseWithOldGeneration`] and
/// [`testHeartbeatInstanceFencedResponseWithOldGeneration`]: the member ignores each of these
/// errors in the response to a heartbeat of an earlier generation.
///
/// [`testHeartbeatIllegalGenerationResponseWithOldGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L884-L916
/// [`testHeartbeatUnknownMemberResponseWithOldGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L918-L950
/// [`testHeartbeatInstanceFencedResponseWithOldGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L988-L1020
#[test]
fn error_of_an_earlier_generation_is_ignored() -> Result<(), Error> {
    for error in [
        ErrorCode::IllegalGeneration,
        ErrorCode::UnknownMemberId,
        ErrorCode::FencedInstanceId,
    ] {
        let (mut member, due) = heartbeating(eager())?;
        let heartbeat = send_heartbeat(&mut member, due)?;
        member.enforce_rebalance(None);
        let join = next_request_after_revocation(&mut member, due)?;
        member.on_response(
            join.id,
            Ok(joined(2, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
            due,
        );
        let generation = member.generation().clone();
        _ = events(&mut member);

        member.on_response(heartbeat.id, Ok(heartbeat_response(error)), due);

        assert_eq!(&generation, member.generation(), "{error:?}");
        assert_eq!(
            MemberState::CompletingRebalance,
            member.state(),
            "{error:?}"
        );
        assert!(events(&mut member).is_empty(), "{error:?}");
    }
    Ok(())
}

/// Kafka's [`testCoordinatorNotAvailable`], [`testNotCoordinator`] and
/// [`testCoordinatorDisconnect`]: the member forgets the coordinator, and keeps its generation
/// and its assignment.
///
/// [`testCoordinatorNotAvailable`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L590-L606
/// [`testNotCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L708-L727
/// [`testCoordinatorDisconnect`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L942-L961
#[test]
fn coordinator_failure_forgets_the_coordinator() -> Result<(), Error> {
    for response in [
        Ok(heartbeat_response(ErrorCode::CoordinatorNotAvailable)),
        Ok(heartbeat_response(ErrorCode::NotCoordinator)),
        Err(RequestFailure::Disconnected),
    ] {
        let (mut member, due) = heartbeating(eager())?;
        let heartbeat = send_heartbeat(&mut member, due)?;

        member.on_response(heartbeat.id, response, due);

        assert_eq!(None, member.coordinator());
        assert_eq!(MemberState::Stable, member.state());
        assert_eq!(1, member.generation().generation_id);
        assert_eq!(&partitions(&[(TOPIC1, 0)]), member.assignment());

        discover(&mut member, due)?;
        let retry_at = member
            .next_deadline()
            .ok_or_else(|| Error::Message("no heartbeat".into()))?;
        _ = send_heartbeat(&mut member, retry_at)?;
    }
    Ok(())
}

/// Kafka's heartbeat thread schedules the next heartbeat after an exponential backoff when a
/// heartbeat fails, instead of after the interval.
///
/// [heartbeat thread]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1540-L1556
#[test]
fn failed_heartbeat_is_retried_after_the_backoff() -> Result<(), Error> {
    for error in [
        ErrorCode::UnknownServerError,
        ErrorCode::GroupAuthorizationFailed,
        ErrorCode::CoordinatorLoadInProgress,
    ] {
        let (mut member, due) = heartbeating(eager())?;
        let heartbeat = send_heartbeat(&mut member, due)?;

        member.on_response(heartbeat.id, Ok(heartbeat_response(error)), due);

        let retry_at = member
            .next_deadline()
            .ok_or_else(|| Error::Message("no retry".into()))?;
        assert!(retry_at >= due + Duration::from_millis(80), "{error:?}");
        assert!(retry_at <= due + Duration::from_millis(120), "{error:?}");
        assert!(events(&mut member).is_empty(), "{error:?}");
        assert_eq!(MemberState::Stable, member.state(), "{error:?}");
    }
    Ok(())
}

/// Kafka's heartbeat thread forgets the coordinator when the session times out without a
/// heartbeat response, and keeps the generation: it does not leave the group.
///
/// [heartbeat thread]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1514-L1518
#[test]
fn session_timeout_forgets_the_coordinator() -> Result<(), Error> {
    let (mut member, due) = heartbeating(MemberConfig {
        request_timeout: Duration::from_secs(60),
        ..eager()
    })?;

    let mut now = due;
    while now < due + Duration::from_secs(42) {
        member.poll(now);
        _ = send_heartbeat(&mut member, now)?;
        now += HEARTBEAT_INTERVAL;
    }

    let session_end = due - HEARTBEAT_INTERVAL + Duration::from_secs(45);
    member.poll(session_end);
    let find = next_request(&mut member, session_end)?;
    _ = body::<FindCoordinatorRequest>(&find)?;

    assert_eq!(None, member.coordinator());
    assert_eq!(MemberState::Stable, member.state());
    assert_eq!(1, member.generation().generation_id);
    assert!(events(&mut member).is_empty());

    // The member finds the coordinator again, which restarts the session, and heartbeats in
    // its generation.
    member.on_response(find.id, Ok(found_coordinator(ErrorCode::None)), session_end);
    assert!(member.coordinator().is_some());
    // The heartbeats that were in flight failed with the coordinator, so the next one waits
    // for the backoff.
    let retry_at = member
        .next_deadline()
        .ok_or_else(|| Error::Message("no heartbeat".into()))?;
    let heartbeat = body::<HeartbeatRequest>(&next_request(&mut member, retry_at)?)?;
    assert_eq!(1, heartbeat.generation_id);
    assert_eq!(MemberState::Stable, member.state());
    Ok(())
}

/// Kafka's heartbeat thread leaves the group when the application has not polled within the
/// maximum poll interval. The member gives up its partitions as lost when it rejoins, after
/// the application polls again.
///
/// [heartbeat thread]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1519-L1522
#[test]
fn poll_timeout_leaves_the_group() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(
        MemberConfig {
            max_poll_interval: Duration::from_secs(10),
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;

    let mut heartbeat_at = now + HEARTBEAT_INTERVAL;
    while heartbeat_at < now + Duration::from_secs(10) {
        let heartbeat = send_heartbeat(&mut member, heartbeat_at)?;
        member.on_response(
            heartbeat.id,
            Ok(heartbeat_response(ErrorCode::None)),
            heartbeat_at,
        );
        heartbeat_at += HEARTBEAT_INTERVAL;
    }

    let expired = now + Duration::from_secs(10);
    assert_eq!(Some(expired), member.next_deadline());
    let leave = body::<LeaveGroupRequest>(&next_request_after_revocation(&mut member, expired)?)?;
    assert_eq!(
        Some("consumer poll timeout has expired.".into()),
        leave.members.as_deref().unwrap_or_default()[0].reason
    );
    assert_eq!(MemberState::Unjoined, member.state());
    // The member keeps its partitions, for the application to stop processing, until the
    // next join reports them lost.
    assert_eq!(&partitions(&[(TOPIC1, 0)]), member.assignment());
    assert!(events(&mut member).is_empty());
    assert_matches!(member.next_request(expired), None);

    // Only the LeaveGroup request waits, until its timeout.
    assert_eq!(
        Some(expired + Duration::from_secs(30)),
        member.next_deadline()
    );

    member.poll(expired);
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, expired)?)?;
    assert_eq!("", join.member_id);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)])
    );
    assert!(member.assignment().is_empty());
    Ok(())
}

/// Kafka's [`testUpdateLastHeartbeatPollWhenCoordinatorUnknown`]: the application's polls
/// restart the poll timer while the member has no coordinator.
///
/// [`testUpdateLastHeartbeatPollWhenCoordinatorUnknown`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1723-L1748
#[test]
fn poll_restarts_the_poll_timer_without_a_coordinator() -> Result<(), Error> {
    let (mut member, due) = heartbeating(MemberConfig {
        max_poll_interval: Duration::from_secs(10),
        session_timeout: Duration::from_secs(60),
        request_timeout: Duration::from_secs(60),
        ..eager()
    })?;
    let heartbeat = send_heartbeat(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::NotCoordinator)),
        due,
    );
    let find = next_request_after_revocation(&mut member, due)?;

    let polled = due + Duration::from_secs(5);
    member.poll(polled);

    let rediscovered = due + Duration::from_secs(9);
    member.on_response(
        find.id,
        Ok(found_coordinator(ErrorCode::None)),
        rediscovered,
    );

    _ = send_heartbeat(&mut member, rediscovered)?;
    assert_eq!(MemberState::Stable, member.state());
    Ok(())
}

/// Kafka's [`Heartbeat`] doubles the backoff with each failed heartbeat, and a heartbeat
/// response starts it again from the retry backoff.
///
/// [`Heartbeat`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Heartbeat.java#L90-L103
#[test]
fn heartbeat_backoff_starts_again_after_a_response() -> Result<(), Error> {
    let (mut member, due) = heartbeating(eager())?;

    let mut at = due;
    for (failure, low, high) in [(0, 80, 120), (1, 160, 240)] {
        let heartbeat = send_heartbeat(&mut member, at)?;
        member.on_response(
            heartbeat.id,
            Ok(heartbeat_response(ErrorCode::UnknownServerError)),
            at,
        );
        let retry_at = member
            .next_deadline()
            .ok_or_else(|| Error::Message("no retry".into()))?;
        assert!(retry_at >= at + Duration::from_millis(low), "{failure}");
        assert!(retry_at <= at + Duration::from_millis(high), "{failure}");
        at = retry_at;
    }

    let heartbeat = send_heartbeat(&mut member, at)?;
    member.on_response(heartbeat.id, Ok(heartbeat_response(ErrorCode::None)), at);

    at += HEARTBEAT_INTERVAL;
    let heartbeat = send_heartbeat(&mut member, at)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownServerError)),
        at,
    );
    let retry_at = member
        .next_deadline()
        .ok_or_else(|| Error::Message("no retry".into()))?;
    assert!(retry_at <= at + Duration::from_millis(120));
    Ok(())
}
