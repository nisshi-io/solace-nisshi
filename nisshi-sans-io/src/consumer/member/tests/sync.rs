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

//! How a member receives its assignment: its SyncGroup request, and each SyncGroup response.

use super::*;

/// Returns a member in generation 1 as [`MEMBER_ID`], a follower with its SyncGroup request
/// in flight.
fn syncing(
    config: MemberConfig,
    now: Instant,
) -> Result<(ClassicGroupMember, OutboundRequest), Error> {
    let mut member = subscribed_member(config, &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    let protocol = protocol_name(&member);
    member.on_response(join.id, Ok(joined(1, MEMBER_ID, LEADER_ID, protocol)), now);
    let sync = next_request_after_revocation(&mut member, now)?;
    _ = body::<SyncGroupRequest>(&sync)?;
    _ = events(&mut member);
    Ok((member, sync))
}

/// Kafka's [`testNormalJoinGroupFollower`]: the follower receives its assignment, and the
/// application learns of each added partition.
///
/// [`testNormalJoinGroupFollower`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1692-L1721
#[test]
fn follower_receives_its_assignment() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0), (TOPIC1, 1)])?), now);

    assert_eq!(MemberState::Stable, member.state());
    assert_eq!(Some(member.generation()), member.generation_if_stable());
    assert_eq!(
        &partitions(&[(TOPIC1, 0), (TOPIC1, 1)]),
        member.assignment()
    );
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsAssigned { added, assignment }]
            if *added == partitions(&[(TOPIC1, 0), (TOPIC1, 1)]) && added == assignment
    );
    assert_matches!(member.next_request(now), None);
    Ok(())
}

/// Kafka's [`testUnknownMemberIdOnSyncGroup`]: the member rejoins at once without a member id.
///
/// [`testUnknownMemberIdOnSyncGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1878-L1900
#[test]
fn unknown_member_id_rejoins_without_a_member_id() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(sync.id, Ok(sync_error(ErrorCode::UnknownMemberId)), now);

    assert_eq!(&Generation::NONE, member.generation());
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!("", rejoin.member_id);
    assert_eq!(
        Some("rebalance failed due to UnknownMemberIdException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`testRebalanceInProgressOnSyncGroup`]: the member rejoins at once in its
/// generation.
///
/// [`testRebalanceInProgressOnSyncGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1902-L1921
#[test]
fn rebalance_in_progress_rejoins_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(sync.id, Ok(sync_error(ErrorCode::RebalanceInProgress)), now);

    assert_eq!(1, member.generation().generation_id);
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(MEMBER_ID, rejoin.member_id);
    assert_eq!(
        Some("rebalance failed due to RebalanceInProgressException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`testIllegalGenerationOnSyncGroup`]: the member resets its generation, keeps its
/// member id, and rejoins at once.
///
/// [`testIllegalGenerationOnSyncGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1923-L1946
#[test]
fn illegal_generation_rejoins_with_the_member_id() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(sync.id, Ok(sync_error(ErrorCode::IllegalGeneration)), now);

    assert_eq!(
        &Generation {
            generation_id: -1,
            member_id: MEMBER_ID.into(),
            protocol_name: None,
        },
        member.generation()
    );
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(MEMBER_ID, rejoin.member_id);
    assert_eq!(
        Some("rebalance failed due to IllegalGenerationException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Returns a member whose generation changed while its SyncGroup request was in flight: a
/// heartbeat of the same generation failed with an illegal generation.
fn syncing_after_a_generation_change(
    now: Instant,
) -> Result<(ClassicGroupMember, OutboundRequest), Error> {
    let (mut member, sync) = syncing(eager(), now)?;

    let later = now + Duration::from_secs(3);
    member.poll(later);
    let heartbeat = next_request_after_revocation(&mut member, later)?;
    _ = body::<HeartbeatRequest>(&heartbeat)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::IllegalGeneration)),
        later,
    );
    assert_eq!(MemberState::Unjoined, member.state());

    Ok((member, sync))
}

/// Kafka's [`testSyncGroupUnknownMemberResponseWithOldGeneration`] and
/// [`testSyncGroupIllegalGenerationResponseWithOldGeneration`]: an error in the response to a
/// SyncGroup request of an earlier generation does not reset the generation.
///
/// [`testSyncGroupUnknownMemberResponseWithOldGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L785-L823
/// [`testSyncGroupIllegalGenerationResponseWithOldGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L825-L863
#[test]
fn error_of_an_earlier_generation_keeps_the_generation() -> Result<(), Error> {
    for error in [ErrorCode::UnknownMemberId, ErrorCode::IllegalGeneration] {
        let now = Instant::now();
        let (mut member, sync) = syncing_after_a_generation_change(now)?;
        let changed = member.generation().clone();

        member.on_response(sync.id, Ok(sync_error(error)), now);

        assert_eq!(&changed, member.generation(), "{error:?}");
        assert_eq!(MEMBER_ID, changed.member_id);
    }
    Ok(())
}

/// Kafka's [`testNoGenerationWillNotTriggerProtocolNameCheck`]: when the generation was reset
/// before the SyncGroup response, the member rejoins at once without checking the protocol
/// name of the response.
///
/// [`testNoGenerationWillNotTriggerProtocolNameCheck`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L662-L717
#[test]
fn reset_generation_skips_the_protocol_name_check() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing_after_a_generation_change(now)?;
    _ = events(&mut member);

    member.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .protocol_type(Some(CONSUMER.into()))
            .protocol_name(Some("wrong-name".into()))
            .assignment(assignment(&[(TOPIC1, 0)])?)
            .into()),
        now,
    );

    assert!(events(&mut member).is_empty());
    assert!(member.assignment().is_empty());
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(
        Some("rebalance failed due to IllegalGenerationException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`testJoinGroupProtocolTypeAndName`], for the SyncGroup response: a protocol type
/// or a protocol name other than the member's is fatal, and a response without them is
/// consistent.
///
/// [`testJoinGroupProtocolTypeAndName`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L443-L469
#[test]
fn sync_group_response_of_another_protocol_is_fatal() -> Result<(), Error> {
    for (protocol_type, protocol_name) in [
        (Some("wrong-type"), Some(Assignor::RANGE)),
        (Some(CONSUMER), Some("wrong-name")),
    ] {
        let now = Instant::now();
        let (mut member, sync) = syncing(eager(), now)?;

        member.on_response(
            sync.id,
            Ok(SyncGroupResponse::default()
                .protocol_type(protocol_type.map(Into::into))
                .protocol_name(protocol_name.map(Into::into))
                .assignment(assignment(&[(TOPIC1, 0)])?)
                .into()),
            now,
        );

        assert_matches!(
            events(&mut member).as_slice(),
            [MemberEvent::Fatal(Error::Member(MemberError::Response {
                error: ErrorCode::InconsistentGroupProtocol,
                ..
            }))]
        );
        assert!(member.assignment().is_empty());
    }

    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;
    member.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .assignment(assignment(&[(TOPIC1, 0)])?)
            .into()),
        now,
    );
    assert_eq!(MemberState::Stable, member.state());
    Ok(())
}

/// Kafka's [`testSyncGroupRequestWithFencedInstanceIdException`] and
/// [`testUnexpectedErrorOnSyncGroup`]: these errors are raised out of `poll`.
///
/// [`testSyncGroupRequestWithFencedInstanceIdException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L744-L755
/// [`testUnexpectedErrorOnSyncGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1865-L1876
#[test]
fn fatal_sync_group_error_is_raised() -> Result<(), Error> {
    for (error, exception) in [
        (ErrorCode::FencedInstanceId, "FencedInstanceIdException"),
        (
            ErrorCode::GroupAuthorizationFailed,
            "GroupAuthorizationException",
        ),
        (ErrorCode::CoordinatorLoadInProgress, "KafkaException"),
        (ErrorCode::UnknownServerError, "KafkaException"),
    ] {
        let now = Instant::now();
        let (mut member, sync) = syncing(eager(), now)?;

        member.on_response(sync.id, Ok(sync_error(error)), now);

        assert_matches!(
            events(&mut member).as_slice(),
            [MemberEvent::Fatal(Error::Member(MemberError::Response { error: raised, .. }))] if *raised == error,
            "{error:?}"
        );

        member.poll(now);
        let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
        assert_eq!(
            Some(format!("rebalance failed due to {exception}")),
            rejoin.reason,
            "{error:?}"
        );
    }
    Ok(())
}

#[test]
fn coordinator_error_finds_the_coordinator_again() -> Result<(), Error> {
    for error in [
        ErrorCode::CoordinatorNotAvailable,
        ErrorCode::NotCoordinator,
    ] {
        let now = Instant::now();
        let (mut member, sync) = syncing(eager(), now)?;

        member.on_response(sync.id, Ok(sync_error(error)), now);

        assert_eq!(None, member.coordinator(), "{error:?}");
        discover(&mut member, now)?;
        assert_matches!(member.next_request(now), None);

        let retry_at = now + Duration::from_millis(100);
        let rejoin =
            body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
        assert_eq!(MEMBER_ID, rejoin.member_id, "{error:?}");
    }
    Ok(())
}

/// Kafka's [`testRetainMemberIdAfterSyncGroupDisconnect`]: after a disconnection during the
/// SyncGroup request, the member rejoins with the member id of its JoinGroup response.
///
/// [`testRetainMemberIdAfterSyncGroupDisconnect`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L497-L524
#[test]
fn disconnection_during_sync_keeps_the_member_id() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(sync.id, Err(RequestFailure::Disconnected), now);

    assert_eq!(None, member.coordinator());
    let retry_at = now + Duration::from_millis(100);
    member.poll(retry_at);
    discover(&mut member, retry_at)?;
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
    assert_eq!(MEMBER_ID, rejoin.member_id);
    assert_eq!(
        Some("rebalance failed due to DisconnectException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`sendSyncGroupRequest`] fails with a retriable `CoordinatorNotAvailableException`
/// when the member lost its coordinator after the JoinGroup response.
///
/// [`sendSyncGroupRequest`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L800-L805
#[test]
fn sync_without_a_coordinator_rejoins_after_the_backoff() -> Result<(), Error> {
    let start = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], start)?;

    let now = start + Duration::from_secs(3);
    member.poll(now);
    let heartbeat = next_request_after_revocation(&mut member, now)?;
    _ = body::<HeartbeatRequest>(&heartbeat)?;
    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(joined(2, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );

    // The heartbeat of generation 1 makes the member forget the coordinator before it sends
    // its SyncGroup request.
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::NotCoordinator)),
        now,
    );
    let find = next_request_after_revocation(&mut member, now)?;
    _ = body::<FindCoordinatorRequest>(&find)?;
    assert_matches!(member.next_request(now), None);

    member.on_response(find.id, Ok(found_coordinator(ErrorCode::None)), now);

    // The member stays in the generation of its JoinGroup response, so it may heartbeat
    // before it rejoins.
    let retry_at = now + Duration::from_millis(100);
    let rejoin = std::iter::from_fn(|| member.next_request(retry_at))
        .find_map(|request| body::<JoinGroupRequest>(&request).ok())
        .ok_or_else(|| Error::Message("the member did not rejoin".into()))?;
    assert_eq!(
        Some("rebalance failed due to CoordinatorNotAvailableException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`onJoinComplete`] throws an `IllegalStateException` for an assignment of fewer
/// than 2 bytes, and the join loop applies the same assignment again on the next poll.
///
/// [`onJoinComplete`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L356-L361
#[test]
fn assignment_shorter_than_its_version_is_fatal_on_each_poll() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .assignment(Bytes::from_static(&[0]))
            .into()),
        now,
    );

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(
            MemberError::AssignmentTooShort(1)
        ))]
    );
    assert_matches!(member.next_request(now), None);

    member.poll(now);
    assert_matches!(member.next_request(now), None);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(
            MemberError::AssignmentTooShort(1)
        ))]
    );
    Ok(())
}

/// Kafka's join loop resets the generation, instead of applying the assignment, when the
/// heartbeat thread reset the generation after the SyncGroup response.
///
/// [join loop]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L512-L519
#[test]
fn assignment_applied_after_a_generation_reset_rejoins() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;
    member.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .assignment(Bytes::from_static(&[0]))
            .into()),
        now,
    );
    _ = events(&mut member);

    let later = now + Duration::from_secs(3);
    let heartbeat = next_request_after_revocation(&mut member, later)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        later,
    );

    member.poll(later);
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, later)?)?;
    assert_eq!("", rejoin.member_id);
    assert!(
        rejoin
            .reason
            .is_some_and(|reason| reason.starts_with("rebalance failed since the generation/state"))
    );
    Ok(())
}

#[test]
fn assignment_that_does_not_decode_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    member.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .assignment(Bytes::from_static(&[0, 3, 0, 0, 0, 9]))
            .into()),
        now,
    );

    assert_matches!(events(&mut member).as_slice(), [MemberEvent::Fatal(_)]);
    assert!(member.assignment().is_empty());
    Ok(())
}

/// Kafka's [`onJoinComplete`] throws an `IllegalStateException` when the coordinator selected
/// a protocol that is not an assignor of the member.
///
/// [`onJoinComplete`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L346-L348
#[test]
fn assignment_of_an_unknown_protocol_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::ROUND_ROBIN)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;

    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(MemberError::UnknownProtocol(Some(name))))]
            if name == Assignor::ROUND_ROBIN
    );
    Ok(())
}

/// Kafka's [`markCoordinatorUnknown`] fails each request to the coordinator as disconnected.
/// The member ignores the SyncGroup response that arrives later, finds the coordinator again,
/// and rejoins with its member id after the backoff.
///
/// [`markCoordinatorUnknown`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L998-L1023
#[test]
fn forgotten_coordinator_fails_the_sync_group_request() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, sync) = syncing(eager(), now)?;

    let due = now + Duration::from_secs(3);
    let heartbeat = next_request(&mut member, due)?;
    _ = body::<HeartbeatRequest>(&heartbeat)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::NotCoordinator)),
        due,
    );
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), due);

    assert!(member.assignment().is_empty());
    assert_eq!(MemberState::CompletingRebalance, member.state());

    discover(&mut member, due)?;
    let retry_at = due + Duration::from_millis(100);
    let rejoin = std::iter::from_fn(|| member.next_request(retry_at))
        .find_map(|request| body::<JoinGroupRequest>(&request).ok())
        .ok_or_else(|| Error::Message("the member did not rejoin".into()))?;
    assert_eq!(MEMBER_ID, rejoin.member_id);
    assert_eq!(
        Some("rebalance failed due to DisconnectException".into()),
        rejoin.reason
    );
    Ok(())
}
