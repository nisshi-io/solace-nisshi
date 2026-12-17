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

//! How a member joins a generation: its JoinGroup request, and each JoinGroup response.

use super::*;

/// Returns a member that subscribes to [`TOPIC1`], knows its coordinator, and has its
/// JoinGroup request in flight.
fn joining(
    config: MemberConfig,
    now: Instant,
) -> Result<(ClassicGroupMember, OutboundRequest), Error> {
    let mut member = subscribed_member(config, &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    _ = body::<JoinGroupRequest>(&join)?;
    Ok((member, join))
}

/// Returns the subscription that `request` sends for each assignor, by the assignor's name.
fn subscriptions(request: &JoinGroupRequest) -> Result<Vec<(String, MemberMetadata)>, Error> {
    request
        .protocols
        .as_deref()
        .unwrap_or_default()
        .iter()
        .map(|protocol| {
            MemberMetadata::try_from(protocol.metadata.clone())
                .map(|metadata| (protocol.name.clone(), metadata))
        })
        .collect()
}

/// Kafka's [`sendJoinGroupRequest`] and [`metadata`] build the request: an empty member id and
/// reason at first, and a subscription of version 3 for each assignor, in the order of the
/// configuration.
///
/// [`sendJoinGroupRequest`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L600-L630
/// [`metadata`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L259-L279
#[test]
fn first_join_group_request_has_kafkas_fields() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(MemberConfig::new(GROUP_ID), &[TOPIC2, TOPIC1], now)?;
    discover(&mut member, now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    let join = body::<JoinGroupRequest>(&request)?;

    assert_matches!(&request.destination, Destination::Coordinator(coordinator)
        if coordinator.node_id == COORDINATOR_NODE_ID);
    assert_eq!(MemberState::PreparingRebalance, member.state());
    assert_eq!(GROUP_ID, join.group_id);
    assert_eq!(45_000, join.session_timeout_ms);
    assert_eq!(Some(300_000), join.rebalance_timeout_ms);
    assert_eq!("", join.member_id);
    assert_eq!(None, join.group_instance_id);
    assert_eq!(CONSUMER, join.protocol_type);
    assert_eq!(Some(String::new()), join.reason);

    let subscriptions = subscriptions(&join)?;
    assert_eq!(
        vec![Assignor::RANGE, Assignor::COOPERATIVE_STICKY],
        subscriptions
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<Vec<_>>()
    );

    for (name, metadata) in &subscriptions {
        assert_eq!(ConsumerProtocolSubscription::V3, metadata.version, "{name}");
        assert_eq!(
            vec![TOPIC1.to_owned(), TOPIC2.to_owned()],
            metadata.subscription.topics,
            "{name}"
        );
        assert_eq!(Some(Vec::new()), metadata.subscription.owned_partitions);
        assert_eq!(Some(-1), metadata.subscription.generation_id);
    }

    // `range` sends no user data, and `cooperative-sticky` sends the default generation.
    let [(_, range), (_, cooperative_sticky)] = subscriptions.as_slice() else {
        panic!("expected the two default assignors");
    };
    assert_eq!(None, range.subscription.user_data);
    assert_eq!(
        Some(Bytes::from_static(&[0xff, 0xff, 0xff, 0xff])),
        cooperative_sticky.subscription.user_data
    );
    Ok(())
}

/// Kafka's [`testJoinGroupRequestTimeout`]: the JoinGroup request outlives the request timeout,
/// and times out after the rebalance timeout and 5 s more.
///
/// [`testJoinGroupRequestTimeout`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L351-L366
#[test]
fn join_group_times_out_after_the_rebalance_timeout_and_five_seconds() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(
        MemberConfig {
            max_poll_interval: Duration::from_secs(60),
            ..eager()
        },
        now,
    )?;

    assert_eq!(Duration::from_secs(65), join.timeout);

    let after_request_timeout = now + Duration::from_secs(30) + Duration::from_millis(1);
    member.poll(after_request_timeout);
    assert_matches!(member.next_request(after_request_timeout), None);
    assert!(member.coordinator().is_some());

    // The member treats the JoinGroup request as disconnected, and finds the coordinator again.
    let after_join_timeout = now + Duration::from_secs(65);
    member.poll(after_join_timeout);
    _ = body::<FindCoordinatorRequest>(&next_request_after_revocation(
        &mut member,
        after_join_timeout,
    )?)?;
    assert_eq!(None, member.coordinator());
    Ok(())
}

/// Kafka's [`testJoinGroupRequestTimeoutLowerBoundedByDefaultRequestTimeout`].
///
/// [`testJoinGroupRequestTimeoutLowerBoundedByDefaultRequestTimeout`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L368-L384
#[test]
fn join_group_timeout_is_at_least_the_request_timeout() -> Result<(), Error> {
    let (_, join) = joining(
        MemberConfig {
            max_poll_interval: Duration::from_secs(20),
            ..eager()
        },
        Instant::now(),
    )?;

    assert_eq!(Duration::from_secs(30), join.timeout);
    Ok(())
}

/// Kafka's [`testJoinGroupRequestMaxTimeout`]: the largest rebalance timeout does not overflow.
///
/// [`testJoinGroupRequestMaxTimeout`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L386-L400
#[test]
fn largest_rebalance_timeout_does_not_overflow() -> Result<(), Error> {
    let largest = Duration::from_millis(u64::from(i32::MAX.unsigned_abs()));
    let (_, join) = joining(
        MemberConfig {
            max_poll_interval: largest,
            ..eager()
        },
        Instant::now(),
    )?;

    assert_eq!(largest + Duration::from_secs(5), join.timeout);
    assert_eq!(
        Some(i32::MAX),
        body::<JoinGroupRequest>(&join)?.rebalance_timeout_ms
    );
    Ok(())
}

/// Kafka's [`testJoinGroupRequestWithMemberIdRequired`]: the member rejoins at once with the
/// member id that the coordinator gave it.
///
/// [`testJoinGroupRequestWithMemberIdRequired`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L402-L426
#[test]
fn member_id_required_rejoins_with_the_given_member_id() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;

    member.on_response(
        join.id,
        Ok(join_error(ErrorCode::MemberIdRequired, MEMBER_ID)),
        now,
    );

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
        Some(format!(
            "need to re-join with the given member-id: {MEMBER_ID}"
        )),
        rejoin.reason
    );
    assert!(events(&mut member).is_empty());
    Ok(())
}

/// Kafka's [`testJoinGroupRequestWithRebalanceInProgress`]: the member rejoins at once, and
/// prepares for the rebalance only once.
///
/// [`testJoinGroupRequestWithRebalanceInProgress`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L1062-L1089
#[test]
fn rebalance_in_progress_rejoins_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(_)]
    );

    member.on_response(
        join.id,
        Ok(join_error(ErrorCode::RebalanceInProgress, "")),
        now,
    );

    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(
        Some("rebalance failed due to RebalanceInProgressException".into()),
        rejoin.reason
    );
    assert_eq!(MEMBER_ID, rejoin.member_id);
    assert!(events(&mut member).is_empty());
    Ok(())
}

/// Kafka's [`testJoinGroupRequestWithGroupInstanceIdNotFound`]: an unknown member id resets
/// the generation and the member id, and the member rejoins at once.
///
/// [`testJoinGroupRequestWithGroupInstanceIdNotFound`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L1046-L1060
#[test]
fn unknown_member_id_resets_the_generation_and_rejoins_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;

    member.on_response(join.id, Ok(join_error(ErrorCode::UnknownMemberId, "")), now);

    assert_eq!(&Generation::NONE, member.generation());
    assert_eq!(MemberState::Unjoined, member.state());

    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!("", rejoin.member_id);
    assert_eq!(
        Some("rebalance failed due to UnknownMemberIdException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`testJoinGroupUnknownMemberResponseWithOldGeneration`]: an unknown member id in
/// the response to a JoinGroup request of an earlier generation does not reset the generation.
///
/// The generation changes while the JoinGroup request is in flight, because a heartbeat of
/// the earlier generation fails with an illegal generation.
///
/// [`testJoinGroupUnknownMemberResponseWithOldGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L757-L783
#[test]
fn unknown_member_id_of_an_earlier_generation_keeps_the_generation() -> Result<(), Error> {
    let start = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], start)?;

    let now = start + Duration::from_secs(3);
    member.poll(now);
    let heartbeat = next_request_after_revocation(&mut member, now)?;
    _ = body::<HeartbeatRequest>(&heartbeat)?;

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    _ = body::<JoinGroupRequest>(&join)?;

    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::IllegalGeneration)),
        now,
    );
    let changed = member.generation().clone();
    assert_eq!(
        Generation {
            generation_id: -1,
            member_id: MEMBER_ID.into(),
            protocol_name: None,
        },
        changed
    );

    member.on_response(join.id, Ok(join_error(ErrorCode::UnknownMemberId, "")), now);

    assert_eq!(&changed, member.generation());
    Ok(())
}

/// Kafka's [`testRetainMemberIdAfterJoinGroupDisconnect`]: a disconnection during the join
/// keeps the member id and the generation for the next JoinGroup request.
///
/// [`testRetainMemberIdAfterJoinGroupDisconnect`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L471-L495
#[test]
fn disconnection_during_join_keeps_the_member_id() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    join_as_follower(&mut member, now, 5, MEMBER_ID, &[(TOPIC1, 0)])?;

    member.enforce_rebalance(Some("Manual test trigger".into()));
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(join.id, Err(RequestFailure::Disconnected), now);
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
    assert_eq!(5, member.generation().generation_id);
    Ok(())
}

/// Kafka's [`testDisconnectInJoin`]: after a disconnection, the member finds the coordinator
/// again and rejoins after the backoff.
///
/// [`testDisconnectInJoin`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2288-L2311
#[test]
fn disconnection_during_join_rejoins_after_the_backoff() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;

    member.on_response(join.id, Err(RequestFailure::TimedOut), now);
    discover(&mut member, now)?;
    assert_matches!(member.next_request(now), None);
    assert_eq!(
        Some(now + Duration::from_millis(100)),
        member.next_deadline()
    );

    let retry_at = now + Duration::from_millis(100);
    join_as_follower(&mut member, retry_at, 1, MEMBER_ID, &[(TOPIC1, 0)])?;
    assert_eq!(MemberState::Stable, member.state());
    Ok(())
}

/// Kafka's [`testBackoffAndRetryUponRetriableError`]: a coordinator that loads the group
/// delays the next JoinGroup request by the retry backoff.
///
/// [`testBackoffAndRetryUponRetriableError`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L1582-L1600
#[test]
fn coordinator_load_in_progress_rejoins_after_the_backoff() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;

    member.on_response(
        join.id,
        Ok(join_error(ErrorCode::CoordinatorLoadInProgress, "")),
        now,
    );

    assert!(member.coordinator().is_some());
    assert_matches!(member.next_request(now), None);

    let retry_at = now + Duration::from_millis(100);
    assert_eq!(Some(retry_at), member.next_deadline());
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
    assert_eq!(
        Some("rebalance failed due to CoordinatorLoadInProgressException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`testCoordinatorNotAvailable`] and [`testNotCoordinator`], for a JoinGroup
/// response: the member finds the coordinator again, and rejoins after the backoff.
///
/// [`testCoordinatorNotAvailable`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L590-L606
/// [`testNotCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L708-L727
#[test]
fn coordinator_error_finds_the_coordinator_again() -> Result<(), Error> {
    for (error, exception) in [
        (
            ErrorCode::CoordinatorNotAvailable,
            "CoordinatorNotAvailableException",
        ),
        (ErrorCode::NotCoordinator, "NotCoordinatorException"),
    ] {
        let now = Instant::now();
        let (mut member, join) = joining(eager(), now)?;

        member.on_response(join.id, Ok(join_error(error, "")), now);

        assert_eq!(None, member.coordinator());
        discover(&mut member, now)?;
        assert_matches!(member.next_request(now), None);

        let retry_at = now + Duration::from_millis(100);
        let rejoin =
            body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
        assert_eq!(
            Some(format!("rebalance failed due to {exception}")),
            rejoin.reason
        );
    }
    Ok(())
}

/// Kafka's [`JoinGroupResponseHandler`] raises each of these errors out of `poll`: Kafka's
/// tests [`testGroupMaxSizeExceptionIsFatal`],
/// [`testJoinGroupRequestWithFencedInstanceIdException`],
/// [`testGroupReadUnauthorized`], [`testJoinGroupInvalidGroupId`] and
/// [`testInvalidSessionTimeout`], and the errors that the handler does not expect.
///
/// [`JoinGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L698-L743
/// [`testGroupMaxSizeExceptionIsFatal`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L337-L349
/// [`testJoinGroupRequestWithFencedInstanceIdException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L428-L441
/// [`testGroupReadUnauthorized`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L509-L519
/// [`testJoinGroupInvalidGroupId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L963-L978
/// [`testInvalidSessionTimeout`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2313-L2324
#[test]
fn fatal_join_group_error_is_raised_and_retried_after_the_next_poll() -> Result<(), Error> {
    for (error, exception) in [
        (
            ErrorCode::GroupMaxSizeReached,
            "GroupMaxSizeReachedException",
        ),
        (ErrorCode::FencedInstanceId, "FencedInstanceIdException"),
        (
            ErrorCode::GroupAuthorizationFailed,
            "GroupAuthorizationException",
        ),
        (ErrorCode::InvalidGroupId, "InvalidGroupIdException"),
        (
            ErrorCode::InvalidSessionTimeout,
            "InvalidSessionTimeoutException",
        ),
        (
            ErrorCode::InconsistentGroupProtocol,
            "InconsistentGroupProtocolException",
        ),
        (ErrorCode::UnsupportedVersion, "UnsupportedVersionException"),
        (ErrorCode::IllegalGeneration, "KafkaException"),
        (ErrorCode::UnknownServerError, "KafkaException"),
    ] {
        let now = Instant::now();
        let (mut member, join) = joining(eager(), now)?;
        _ = events(&mut member);

        member.on_response(join.id, Ok(join_error(error, "")), now);

        assert_matches!(
            events(&mut member).as_slice(),
            [MemberEvent::Fatal(Error::Member(MemberError::Response { error: raised, .. }))] if *raised == error,
            "{error:?}"
        );
        assert_matches!(member.next_request(now), None, "{error:?}");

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

/// Kafka's `Errors.forCode` reads a code that it does not define as an unknown server error.
#[test]
fn undefined_error_code_is_an_unknown_server_error() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;
    _ = events(&mut member);

    member.on_response(
        join.id,
        Ok(JoinGroupResponse::default().error_code(i16::MAX).into()),
        now,
    );

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(MemberError::Response {
            error: ErrorCode::UnknownServerError,
            ..
        }))]
    );
    Ok(())
}

/// Kafka's [`testRejoinReason`]: the reason is empty at first, the reason of the application
/// when it enforces a rebalance, at most 255 characters, and empty again after the
/// SyncGroup response.
///
/// [`testRejoinReason`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L526-L568
#[test]
fn join_group_reason_follows_kafkas_rules() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    member.enforce_rebalance(Some("Manual test trigger".into()));
    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Some("Manual test trigger".into()),
        body::<JoinGroupRequest>(&join)?.reason
    );
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Some("rebalance enforced by user".into()),
        body::<JoinGroupRequest>(&join)?.reason
    );
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    let long = "o".repeat(271);
    member.enforce_rebalance(Some(long.clone()));
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(Some(long[..255].to_owned()), join.reason);
    Ok(())
}

/// Kafka's [`JoinGroupResponseHandler`] raises an `UnjoinedGroupException`, which is retriable,
/// when the member left the group while its JoinGroup request was in flight.
///
/// [`JoinGroupResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L650-L653
#[test]
fn join_group_response_after_the_member_left_is_retried() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;

    member.unsubscribe(now);
    member.subscribe([TOPIC1.to_owned()], now)?;
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );

    assert_eq!(MemberState::Unjoined, member.state());
    assert_matches!(member.next_request(now), None);

    let retry_at = now + Duration::from_millis(100);
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
    assert_eq!(
        Some("rebalance failed due to UnjoinedGroupException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`testJoinGroupProtocolTypeAndName`], for the JoinGroup response: a response
/// without a protocol type is consistent, and one with another type is fatal.
///
/// [`testJoinGroupProtocolTypeAndName`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L443-L469
#[test]
fn join_group_response_of_another_protocol_type_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;
    member.on_response(
        join.id,
        Ok(JoinGroupResponse::default()
            .generation_id(1)
            .member_id(MEMBER_ID.into())
            .leader(LEADER_ID.into())
            .protocol_name(Some(Assignor::RANGE.into()))
            .into()),
        now,
    );
    assert_eq!(MemberState::CompletingRebalance, member.state());

    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;
    _ = events(&mut member);
    member.on_response(
        join.id,
        Ok(JoinGroupResponse::default()
            .generation_id(1)
            .member_id(MEMBER_ID.into())
            .leader(LEADER_ID.into())
            .protocol_type(Some("wrong".into()))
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
    Ok(())
}

/// A follower sends an empty SyncGroup request, with the generation of its JoinGroup
/// response, as Kafka's [`onJoinFollower`] does.
///
/// [`onJoinFollower`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L747-L762
#[test]
fn follower_sends_an_empty_sync_group_request() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, join) = joining(eager(), now)?;

    member.on_response(
        join.id,
        Ok(joined(3, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );

    assert_eq!(MemberState::CompletingRebalance, member.state());
    let request = next_request_after_revocation(&mut member, now)?;
    let sync = body::<SyncGroupRequest>(&request)?;
    assert_eq!(Duration::from_secs(30), request.timeout);
    assert_eq!(GROUP_ID, sync.group_id);
    assert_eq!(3, sync.generation_id);
    assert_eq!(MEMBER_ID, sync.member_id);
    assert_eq!(Some(CONSUMER.into()), sync.protocol_type);
    assert_eq!(Some(Assignor::RANGE.into()), sync.protocol_name);
    assert_eq!(Some(Vec::new()), sync.assignments);
    Ok(())
}

/// The member prefers `sticky` to `range`. The group chooses `sticky` in generation 1, which
/// assigns partitions 0 and 2, and then `range` in generation 2, as when a peer that supports
/// only `range` joins for a while. The next JoinGroup's `sticky` user data still names
/// partitions 0 and 2 of generation 1, as Kafka's `StickyAssignor` keeps its own last
/// assignment ([`onAssignment`]), so the leader can keep the partitions where they were.
///
/// [`onAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/StickyAssignor.java#L196-L226
#[test]
fn sticky_history_survives_a_generation_that_range_assigned() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        assignors: vec![Assignor::Sticky, Assignor::Range],
        ..MemberConfig::new(GROUP_ID)
    };
    let mut member = subscribed_member(config, &[TOPIC1], now)?;
    discover(&mut member, now)?;

    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::STICKY)),
        now,
    );
    let sync = next_request(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0), (TOPIC1, 2)])?), now);
    assert_eq!(MemberState::Stable, member.state());

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    let after_sticky = sticky_user_data(&join)?;
    assert!(after_sticky.is_some());
    member.on_response(
        join.id,
        Ok(joined(2, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 1)])?), now);
    assert_eq!(MemberState::Stable, member.state());

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(after_sticky, sticky_user_data(&join)?);
    Ok(())
}

/// Returns the user data of the `sticky` protocol of the JoinGroup request `request`.
fn sticky_user_data(request: &OutboundRequest) -> Result<Option<Bytes>, Error> {
    subscriptions(&body::<JoinGroupRequest>(request)?)?
        .into_iter()
        .find(|(name, _)| name == Assignor::STICKY)
        .map(|(_, metadata)| metadata.subscription.user_data)
        .ok_or_else(|| Error::Message("no sticky protocol".into()))
}

/// Kafka calls `onAssignment` only on the assignor that the group chose, so another assignor
/// sends no history of an assignment that it did not make. After `range` assigned, the
/// `sticky` user data is the same as before any assignment.
#[test]
fn only_the_chosen_assignor_keeps_the_assignment() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        assignors: vec![Assignor::Range, Assignor::Sticky],
        ..MemberConfig::new(GROUP_ID)
    };
    let mut member = subscribed_member(config, &[TOPIC1], now)?;
    discover(&mut member, now)?;

    let first = next_request_after_revocation(&mut member, now)?;
    let sticky_before = subscriptions(&body::<JoinGroupRequest>(&first)?)?[1]
        .1
        .subscription
        .user_data
        .clone();
    member.on_response(
        first.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);
    assert_eq!(MemberState::Stable, member.state());

    member.enforce_rebalance(None);
    let second = next_request_after_revocation(&mut member, now)?;
    let subscriptions = subscriptions(&body::<JoinGroupRequest>(&second)?)?;
    let [(range, _), (sticky, sticky_after)] = subscriptions.as_slice() else {
        panic!("expected two assignors");
    };
    assert_eq!(
        (Assignor::RANGE, Assignor::STICKY),
        (range.as_str(), sticky.as_str())
    );
    assert_eq!(sticky_before, sticky_after.subscription.user_data);
    Ok(())
}
