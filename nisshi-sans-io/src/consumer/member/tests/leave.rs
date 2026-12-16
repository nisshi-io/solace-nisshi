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

//! How a member leaves its group: when it closes, and when it unsubscribes.

use super::*;

fn leave_reason(request: &OutboundRequest) -> Result<Option<String>, Error> {
    let leave = body::<LeaveGroupRequest>(request)?;
    Ok(leave
        .members
        .as_deref()
        .unwrap_or_default()
        .first()
        .and_then(|member| member.reason.clone()))
}

/// Kafka's [`testLeaveGroupOnClose`] and [`testMaybeLeaveGroup`]: a dynamic member revokes its
/// partitions and sends a LeaveGroup request when it closes, and has no generation afterwards.
///
/// [`testLeaveGroupOnClose`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1789-L1804
/// [`testMaybeLeaveGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1806-L1838
#[test]
fn close_revokes_the_partitions_and_leaves() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    member.close(now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(revoked)] if *revoked == partitions(&[(TOPIC1, 0)])
    );

    // The member waits for the application to complete the revocation before it leaves.
    assert_matches!(member.next_request(now), None);
    assert_eq!(1, member.generation().generation_id);

    member.revocation_complete();
    assert_eq!(None, member.generation_if_stable());
    assert_eq!(&Generation::NONE, member.generation());

    let request = next_request(&mut member, now)?;
    assert_matches!(&request.destination, Destination::Coordinator(_));
    let leave = body::<LeaveGroupRequest>(&request)?;
    assert_eq!(GROUP_ID, leave.group_id);
    assert_eq!(Some(MEMBER_ID.to_owned()), leave.member_id);
    assert_matches!(
        leave.members.as_deref(),
        Some([identity]) if identity.member_id == MEMBER_ID
            && identity.group_instance_id.is_none()
            && identity.reason.as_deref() == Some("the consumer is being closed")
    );

    assert_matches!(member.next_request(now + Duration::from_secs(60)), None);
    assert_eq!(None, member.next_deadline());
    Ok(())
}

/// Kafka's [`testLeaveGroupSentWithGroupInstanceIdUnSet`]: a static member does not leave when
/// it closes.
///
/// [`testLeaveGroupSentWithGroupInstanceIdUnSet`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L1091-L1126
#[test]
fn static_member_does_not_leave_when_it_closes() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(
        MemberConfig {
            group_instance_id: Some("instance-1".into()),
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;

    member.close(now);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(_)]
    );
    member.revocation_complete();

    assert_matches!(member.next_request(now), None);
    assert_eq!(&Generation::NONE, member.generation());
    Ok(())
}

/// Kafka's `internal.leave.group.on.close` turns off both the revocation and the LeaveGroup
/// request.
#[test]
fn close_without_leave_group_on_close_sends_nothing() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(
        MemberConfig {
            leave_group_on_close: false,
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;

    member.close(now);

    assert_matches!(member.next_request(now), None);
    assert!(events(&mut member).is_empty());
    Ok(())
}

/// Kafka's [`testPendingMemberShouldLeaveGroup`]: a member with the member id of a
/// MEMBER_ID_REQUIRED response leaves with it.
///
/// [`testPendingMemberShouldLeaveGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1840-L1863
#[test]
fn pending_member_leaves_with_its_member_id() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(join_error(ErrorCode::MemberIdRequired, MEMBER_ID)),
        now,
    );

    member.close(now);

    let leave = body::<LeaveGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(Some(MEMBER_ID.to_owned()), leave.member_id);
    Ok(())
}

/// Kafka's `unsubscribe` runs `onPartitionsRevoked` before it leaves, and an empty
/// subscription unsubscribes. The member waits for the end of the revocation, and keeps its
/// subscription until it leaves.
#[test]
fn unsubscribe_revokes_the_partitions_and_leaves() -> Result<(), Error> {
    for unsubscribe in [
        ClassicGroupMember::unsubscribe as fn(&mut ClassicGroupMember, Instant),
        |member: &mut ClassicGroupMember, now| {
            member
                .subscribe([], now)
                .expect("an empty subscription unsubscribes");
        },
    ] {
        let now = Instant::now();
        let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

        unsubscribe(&mut member, now);

        assert_matches!(
            events(&mut member).as_slice(),
            [MemberEvent::PartitionsRevoked(revoked)] if *revoked == partitions(&[(TOPIC1, 0)])
        );
        assert_matches!(member.next_request(now), None);
        assert_eq!(&BTreeSet::from([TOPIC1.to_owned()]), member.subscription());

        member.revocation_complete();
        let leave = next_request(&mut member, now)?;
        assert_eq!(
            Some("the consumer unsubscribed from all topics".into()),
            leave_reason(&leave)?
        );
        assert!(member.subscription().is_empty());
        assert!(member.assignment().is_empty());
        assert_matches!(member.next_request(now + Duration::from_secs(10)), None);
    }
    Ok(())
}

/// The member bounds the wait for the revocation of an unsubscribe as it bounds the one of a
/// close.
#[test]
fn unsubscribe_leaves_after_the_close_timeout_without_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(
        MemberConfig {
            request_timeout: Duration::from_secs(5),
            // A heartbeat after the close timeout keeps the timeout the next deadline.
            heartbeat_interval: Duration::from_secs(10),
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;

    member.unsubscribe(now);

    let timeout = now + Duration::from_secs(5);
    assert_eq!(Some(timeout), member.next_deadline());
    assert_matches!(
        member.next_request(timeout - Duration::from_millis(1)),
        None
    );
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, timeout)?)?;
    assert!(member.subscription().is_empty());
    let revoked = partitions(&[(TOPIC1, 0)]);
    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::PartitionsRevoked(_),
            MemberEvent::RevocationTimedOut(timed_out),
        ] if *timed_out == revoked
    );
    Ok(())
}

/// Kafka's `unsubscribe` returns only after its rebalance listener, so the next `subscribe`
/// starts after the member left. A member that still waits for the revocation refuses the
/// subscription and keeps its state; once it has left, the caller subscribes again, and the
/// member joins with the new subscription.
#[test]
fn subscribe_during_an_unsubscribe_is_refused_until_the_member_left() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.unsubscribe(now);

    assert_matches!(
        member.subscribe([TOPIC2.to_owned()], now),
        Err(Error::Member(MemberError::Leaving))
    );
    assert_matches!(member.next_request(now), None);
    assert_eq!(&BTreeSet::from([TOPIC1.to_owned()]), member.subscription());

    member.revocation_complete();
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    assert!(member.subscription().is_empty());

    member.subscribe([TOPIC2.to_owned()], now)?;
    let join = body::<JoinGroupRequest>(&next_request(&mut member, now)?)?;
    assert_eq!("", join.member_id);
    Ok(())
}

/// A member that closes while it waits for the revocation of an unsubscribe leaves once, and
/// closes.
#[test]
fn close_during_an_unsubscribe_closes_after_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.unsubscribe(now);

    member.close(now);
    member.revocation_complete();

    let leave = next_request(&mut member, now)?;
    _ = body::<LeaveGroupRequest>(&leave)?;
    assert_matches!(member.next_request(now + Duration::from_secs(10)), None);
    // The member waits only for its LeaveGroup request.
    assert_eq!(Some(now + leave.timeout), member.next_deadline());
    Ok(())
}

/// Kafka's [`testUnsubscribeWithInvalidGeneration`]: a member without a generation loses its
/// partitions when it unsubscribes, and has no group to leave.
///
/// [`testUnsubscribeWithInvalidGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L900-L911
#[test]
fn unsubscribe_without_a_generation_loses_the_partitions() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    let due = now + Duration::from_secs(3);
    let heartbeat = next_request_after_revocation(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::IllegalGeneration)),
        due,
    );

    member.unsubscribe(now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)])
    );
    member.revocation_complete();
    assert_matches!(member.next_request(due), None);
    Ok(())
}

/// Kafka's [`testUnsubscribeWithValidGeneration`]: a member in a rebalance loses its partitions
/// when it unsubscribes, because [`onLeavePrepare`] treats a rebalance in progress as a lost
/// generation.
///
/// [`testUnsubscribeWithValidGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L758-L771
/// [`onLeavePrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L841-L868
#[test]
fn unsubscribe_during_a_rebalance_loses_the_partitions() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.enforce_rebalance(None);
    _ = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;

    member.unsubscribe(now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)])
    );
    _ = body::<LeaveGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    Ok(())
}

/// Kafka's [`LeaveGroupResponseHandler`] changes nothing on any response, because the member
/// reset its generation when it left.
///
/// [`LeaveGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1194-L1217
#[test]
fn leave_group_response_changes_nothing() -> Result<(), Error> {
    for response in [
        LeaveGroupResponse::default(),
        LeaveGroupResponse::default().error_code(ErrorCode::UnknownServerError.into()),
        LeaveGroupResponse::default().members(Some(vec![
            crate::leave_group_response::MemberResponse::default()
                .member_id(MEMBER_ID.into())
                .error_code(ErrorCode::UnknownMemberId.into()),
        ])),
    ] {
        let now = Instant::now();
        let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
        member.unsubscribe(now);
        let leave = next_request_after_revocation(&mut member, now)?;
        _ = events(&mut member);

        member.on_response(leave.id, Ok(response.into()), now);

        assert!(events(&mut member).is_empty());
        assert_eq!(&Generation::NONE, member.generation());
        assert!(member.coordinator().is_some());
    }
    Ok(())
}

/// A member that does not know its coordinator does not send a LeaveGroup request.
#[test]
fn member_without_a_coordinator_does_not_leave() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    let due = now + Duration::from_secs(3);
    let heartbeat = next_request_after_revocation(&mut member, due)?;
    member.on_response(heartbeat.id, Err(RequestFailure::Disconnected), due);

    member.close(due);
    member.revocation_complete();

    assert_matches!(member.next_request(due), None);
    Ok(())
}

/// Kafka's [`CoordinatorResponseHandler`] forgets the coordinator when a LeaveGroup request
/// disconnects, as for any request to the coordinator.
///
/// [`CoordinatorResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1296-L1303
#[test]
fn leave_group_disconnection_forgets_the_coordinator() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.unsubscribe(now);
    let leave = next_request_after_revocation(&mut member, now)?;

    member.on_response(leave.id, Err(RequestFailure::Disconnected), now);

    assert_eq!(None, member.coordinator());
    Ok(())
}

/// Kafka bounds the wait for the revocation before it leaves by the close timeout: the shorter
/// of the consumer's close timeout and the request timeout.
#[test]
fn close_leaves_after_the_close_timeout_without_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(
        MemberConfig {
            close_timeout: Duration::from_secs(5),
            // A heartbeat after the close timeout keeps the timeout the next deadline.
            heartbeat_interval: Duration::from_secs(10),
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;

    member.close(now);

    let timeout = now + Duration::from_secs(5);
    assert_eq!(Some(timeout), member.next_deadline());
    assert_matches!(
        member.next_request(timeout - Duration::from_millis(1)),
        None
    );
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, timeout)?)?;
    Ok(())
}

/// A member that closes keeps heartbeating while it waits for the revocation, as Kafka's
/// heartbeat thread runs while its consumer commits before it closes.
#[test]
fn closing_member_heartbeats() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    member.close(now);

    let due = now + Duration::from_secs(3);
    _ = body::<HeartbeatRequest>(&next_request(&mut member, due)?)?;
    Ok(())
}

/// A member without partitions has nothing to revoke, and leaves when it closes.
#[test]
fn close_without_partitions_leaves_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[], now)?;

    member.close(now);

    assert!(events(&mut member).is_empty());
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    Ok(())
}

/// A member that closes goes no further with a rebalance while it waits for the revocation:
/// it sends no SyncGroup request after its JoinGroup response.
#[test]
fn closing_member_does_not_continue_the_rebalance() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.enforce_rebalance(None);
    let join = next_request(&mut member, now)?;

    member.close(now);
    member.close(now);
    member.on_response(
        join.id,
        Ok(joined(
            2,
            MEMBER_ID,
            LEADER_ID,
            Assignor::COOPERATIVE_STICKY,
        )),
        now,
    );

    assert_matches!(member.next_request(now), None);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(_)]
    );

    member.revocation_complete();
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    Ok(())
}

/// A second unsubscribe while the member waits for the revocation of the first changes
/// nothing: the member still waits before it leaves.
#[test]
fn second_unsubscribe_still_waits_for_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.unsubscribe(now);

    member.unsubscribe(now);

    assert_matches!(member.next_request(now), None);
    member.revocation_complete();
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    Ok(())
}

/// A member that closes or unsubscribes while an eager rejoin waits for its revocation leaves
/// only once the application completed that revocation: the join already gave up the
/// partitions, but the application may still be handling them.
#[test]
fn leaving_during_a_rejoin_waits_for_its_revocation() -> Result<(), Error> {
    for leave in [
        ClassicGroupMember::close as fn(&mut ClassicGroupMember, Instant),
        ClassicGroupMember::unsubscribe,
    ] {
        let now = Instant::now();
        let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
        member.enforce_rebalance(None);
        assert_matches!(member.next_request(now), None);
        assert_matches!(
            events(&mut member).as_slice(),
            [MemberEvent::PartitionsRevoked(_)]
        );

        leave(&mut member, now);
        assert_matches!(member.next_request(now), None);

        member.revocation_complete();
        _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    }
    Ok(())
}

/// A SyncGroup response that arrives after the member started to leave gives it nothing: the
/// member has given its partitions up, and does not tell the application to process them
/// again.
#[test]
fn sync_response_after_the_member_started_to_leave_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.enforce_rebalance(None);

    let join = next_request_after_revocation(&mut member, now)?;
    let protocol = protocol_name(&member);
    member.on_response(join.id, Ok(joined(2, MEMBER_ID, LEADER_ID, protocol)), now);
    let sync = next_request(&mut member, now)?;
    _ = body::<SyncGroupRequest>(&sync)?;

    // In a rebalance, Kafka's `onLeavePrepare` reports the partitions lost.
    member.unsubscribe(now);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(_)]
    );

    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    assert!(
        events(&mut member)
            .iter()
            .all(|event| !matches!(event, MemberEvent::PartitionsAssigned { .. }))
    );
    assert!(member.assignment().is_empty());
    Ok(())
}

/// Kafka's `unsubscribe` leaves before its `close` begins, whatever
/// `internal.leave.group.on.close` says. A member that closes, with that setting off, while an
/// unsubscribe waits for its revocation still sends the unsubscribe's LeaveGroup request, once.
#[test]
fn close_during_an_unsubscribe_keeps_its_leave_without_leave_on_close() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        leave_group_on_close: false,
        ..eager()
    };
    let mut member = stable_member(config, &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.unsubscribe(now);
    member.close(now);
    // A second close keeps the unsubscribe.
    member.close(now);
    assert_matches!(member.next_request(now), None);

    member.revocation_complete();
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    assert_matches!(member.next_request(now), None);
    Ok(())
}

/// A closed member refuses every subscription with `Closed`, an empty one too, and an
/// unsubscribe changes nothing, as Kafka refuses every call after `close`: none of them sends a
/// LeaveGroup request that the close did not send.
#[test]
fn closed_member_refuses_subscriptions_and_ignores_unsubscribe() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        leave_group_on_close: false,
        ..eager()
    };
    let mut member = stable_member(config, &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.close(now);

    for topics in [vec![], vec![TOPIC1.to_owned()], vec![String::new()]] {
        assert_matches!(
            member.subscribe(topics, now),
            Err(Error::Member(MemberError::Closed))
        );
    }
    member.unsubscribe(now);
    // Nothing waits for the revocation, so the member stays closed without a LeaveGroup.
    member.revocation_complete();
    assert_matches!(member.next_request(now), None);
    Ok(())
}

/// A member that closes once the application completes the revocation of its close also
/// refuses every subscription with `Closed`, before the revocation completes.
#[test]
fn closing_member_refuses_subscriptions_before_its_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.close(now);

    for topics in [vec![], vec![TOPIC1.to_owned()]] {
        assert_matches!(
            member.subscribe(topics, now),
            Err(Error::Member(MemberError::Closed))
        );
    }

    member.revocation_complete();
    _ = body::<LeaveGroupRequest>(&next_request(&mut member, now)?)?;
    Ok(())
}

/// A closed member still times out its LeaveGroup request, and tells the driver when.
#[test]
fn closed_member_times_out_its_leave() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[], now)?;
    member.close(now);
    let leave = next_request(&mut member, now)?;
    _ = body::<LeaveGroupRequest>(&leave)?;

    let deadline = now + leave.timeout;
    assert_eq!(Some(deadline), member.next_deadline());
    assert_matches!(member.next_request(deadline), None);
    assert_eq!(None, member.next_deadline());
    Ok(())
}
