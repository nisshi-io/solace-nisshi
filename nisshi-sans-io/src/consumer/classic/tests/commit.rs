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

//! How the consumer commits offsets, and looks up committed offsets for the application: the
//! commits of Kafka's `ConsumerCoordinatorTest`.

use super::*;

/// Returns a consumer in the group with partition 0 at offset 0, which it has paused, so that
/// it sends only the requests of its group and its commits.
fn idle(now: Instant) -> Result<ClassicConsumer, Error> {
    let mut consumer = consuming(grouped(), &[0], now)?;
    consumer.pause([tp(0)])?;
    Ok(consumer)
}

fn offsets(entries: &[(i32, i64)]) -> BTreeMap<Partition, OffsetAndMetadata> {
    entries
        .iter()
        .map(|(index, offset)| (tp(*index), OffsetAndMetadata::new(*offset)))
        .collect()
}

/// Returns a consumer in the group with partition 0, which commits `entries` asynchronously,
/// and its OffsetCommit request.
fn committing(
    entries: &[(i32, i64)],
) -> Result<(ClassicConsumer, CommitHandle, OutboundRequest), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    let handle = consumer.commit_async(Some(offsets(entries)), now)?;
    let (request, _) = commit_request(&mut consumer, now)?;
    Ok((consumer, handle, request))
}

/// Kafka's [`testCommitOffsetOnly`] and [`testCommitOffsetMetadataSync`]: a commit sends the
/// generation, the offsets, their leader epochs and their metadata, and completes.
///
/// [`testCommitOffsetOnly`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2324-L2337
/// [`testCommitOffsetMetadataSync`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2537-L2550
#[test]
fn commit_sends_the_generation_and_the_offsets() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    let handle = consumer.commit_sync(
        Some(BTreeMap::from([(
            tp(0),
            OffsetAndMetadata {
                offset: 100,
                leader_epoch: Some(3),
                metadata: "hello".into(),
            },
        )])),
        None,
        now,
    )?;

    let request = next_request(&mut consumer, now)?;
    assert_matches!(request.destination, Destination::Coordinator(_));
    let commit = body::<crate::OffsetCommitRequest>(&request)?;
    assert_eq!(GROUP_ID, commit.group_id);
    assert_eq!(Some(1), commit.generation_id_or_member_epoch);
    assert_eq!(Some(MEMBER_ID.to_owned()), commit.member_id);
    assert_eq!(None, commit.group_instance_id);
    assert_eq!(Some(-1), commit.retention_time_ms);
    assert_matches!(
        commit.topics.as_deref(),
        Some([topic]) if topic.name == TOPIC && topic.partitions.as_deref().is_some_and(|partitions| {
            matches!(partitions, [partition] if partition.partition_index == 0
                && partition.committed_offset == 100
                && partition.committed_leader_epoch == Some(3)
                && partition.committed_metadata.as_deref() == Some("hello"))
        })
    );

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        now,
    );
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::CommitCompleted { handle: completed, result: Ok(()), .. }] if *completed == handle
    );
    Ok(())
}

/// Kafka's [`testCommitAsyncWithUserAssignedType`]: a consumer that assigned its partitions
/// itself commits without a generation, a member id or a group instance id.
///
/// [`testCommitAsyncWithUserAssignedType`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L563-L587
#[test]
fn manual_assignment_commits_without_a_generation() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.group_instance_id = Some("instance-1".into());
    let mut consumer = ClassicConsumer::new(config)?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 5)?;

    _ = consumer.commit_async(None, now)?;

    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);
    answer_metadata(&mut consumer, now, &[(TOPIC, 4)])?;

    let request = next_request(&mut consumer, now)?;
    let commit = body::<crate::OffsetCommitRequest>(&request)?;
    assert_eq!(Some(-1), commit.generation_id_or_member_epoch);
    assert_eq!(Some(String::new()), commit.member_id);
    assert_eq!(None, commit.group_instance_id);
    Ok(())
}

/// Kafka's [`testCommitOffsetAsyncCoordinatorNotAvailable`] and [`testCommitOffsetAsyncDisconnected`]:
/// an asynchronous commit does not retry, fails as retriable, and the member looks up the
/// coordinator again.
///
/// [`testCommitOffsetAsyncCoordinatorNotAvailable`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2606-L2621
/// [`testCommitOffsetAsyncDisconnected`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2640-L2655
#[test]
fn async_commit_fails_as_retriable() -> Result<(), Error> {
    let now = Instant::now();

    let (mut consumer, handle, request) = committing(&[(0, 1)])?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::CoordinatorNotAvailable)])),
        now,
    );
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(completed, Err(Error::Consumer(ConsumerError::RetriableCommitFailed(Some(
            ErrorCode::CoordinatorNotAvailable
        )))))] if *completed == handle
    );
    assert_matches!(
        consumer.member().and_then(ClassicGroupMember::coordinator),
        None
    );

    let (mut consumer, _, request) = committing(&[(0, 1)])?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(
            _,
            Err(Error::Consumer(ConsumerError::RetriableCommitFailed(None)))
        )]
    );
    assert_matches!(
        consumer.member().and_then(ClassicGroupMember::coordinator),
        None
    );
    Ok(())
}

/// Kafka's [`testCommitOffsetSyncNotCoordinator`] and [`testCommitOffsetSyncCoordinatorDisconnected`]:
/// a synchronous commit finds the coordinator again, and retries after the backoff.
///
/// [`testCommitOffsetSyncNotCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2657-L2667
/// [`testCommitOffsetSyncCoordinatorDisconnected`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2681-L2691
#[test]
fn sync_commit_retries_with_the_next_coordinator() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 1)])), None, now)?;

    let mut at = now;
    for failure in [
        Ok(commit_response(&[(0, ErrorCode::NotCoordinator)])),
        Err(RequestFailure::Disconnected),
    ] {
        let (request, _) = commit_request(&mut consumer, at)?;
        consumer.on_response(request.id, failure, at);
        assert!(events(&mut consumer).is_empty());

        let request = next_request(&mut consumer, at)?;
        _ = body::<FindCoordinatorRequest>(&request)?;
        consumer.on_response(request.id, Ok(found_coordinator()), at);
        // The commit waits for the backoff.
        assert_matches!(consumer.next_request(at), None);
        at += Duration::from_secs(1);
    }

    let (request, offsets) = commit_request(&mut consumer, at)?;
    assert_eq!(vec![(0, 1)], offsets);
    consumer.on_response(request.id, Ok(commit_response(&[(0, ErrorCode::None)])), at);
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Ok(()))]
    );
    Ok(())
}

/// Kafka's [`testRetryCommitUnknownTopicOrPartition`]: a synchronous commit retries
/// `UNKNOWN_TOPIC_OR_PARTITION` with the same coordinator.
///
/// [`testRetryCommitUnknownTopicOrPartition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2731-L2741
#[test]
fn sync_commit_retries_an_unknown_partition() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 1)])), None, now)?;

    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::UnknownTopicOrPartition)])),
        now,
    );
    assert!(
        consumer
            .member()
            .and_then(ClassicGroupMember::coordinator)
            .is_some()
    );

    let later = now + Duration::from_secs(1);
    let (request, _) = commit_request(&mut consumer, later)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        later,
    );
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Ok(()))]
    );
    Ok(())
}

/// Kafka's `commitSync` fails with a timeout when its retries do not succeed in time.
#[test]
fn sync_commit_times_out() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 1)])), Some(Duration::from_secs(1)), now)?;

    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(
            0,
            ErrorCode::CoordinatorLoadInProgress,
        )])),
        now,
    );

    assert_matches!(consumer.next_request(now + Duration::from_secs(2)), None);
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(
            _,
            Err(Error::Consumer(ConsumerError::TimedOut {
                operation: "commit",
                last_error: Some(ErrorCode::CoordinatorLoadInProgress),
            }))
        )]
    );
    Ok(())
}

/// A synchronous commit that times out with its request unanswered reports the request as
/// abandoned, so that a driver that still holds the request does not send it.
#[test]
fn timed_out_commit_abandons_its_request() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 1)])), Some(Duration::from_secs(1)), now)?;
    let (request, _) = commit_request(&mut consumer, now)?;
    assert_matches!(consumer.next_abandoned(), None);

    consumer.expire(now + Duration::from_secs(2));
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(_))]
    );
    assert_eq!(Some(request.id), consumer.next_abandoned());
    assert_matches!(consumer.next_abandoned(), None);
    Ok(())
}

/// A commit whose request goes to a coordinator that the member has forgotten fails, and the
/// consumer reports the request as abandoned, so that a driver does not send it once it
/// reconnects, as Kafka removes the unsent requests of a disconnected node.
#[test]
fn commit_to_a_lost_coordinator_abandons_its_request() -> Result<(), Error> {
    let (mut consumer, _, request) = committing(&[(0, 1)])?;
    let now = Instant::now();

    // The member's heartbeat fails, and the member forgets the coordinator.
    let mut at = now;
    let heartbeat = loop {
        at += Duration::from_millis(500);
        assert!(at < now + Duration::from_secs(10), "no heartbeat");
        if let Some(heartbeat) = consumer.next_request(at)
            && matches!(heartbeat.body, Body::HeartbeatRequest(_))
        {
            break heartbeat;
        }
    };
    consumer.on_response(heartbeat.id, Err(RequestFailure::Disconnected), at);
    _ = consumer.next_request(at);

    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(_))]
    );
    assert_eq!(Some(request.id), consumer.next_abandoned());
    Ok(())
}

/// Kafka's [`testAsyncCommitCallbacksInvokedPriorToSyncCommitCompletion`]: commits complete in
/// the order of the calls.
///
/// [`testAsyncCommitCallbacksInvokedPriorToSyncCommitCompletion`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2693-L2729
#[test]
fn commits_complete_in_the_order_of_the_calls() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    let first = consumer.commit_async(Some(offsets(&[(0, 0)])), now)?;
    let second = consumer.commit_sync(Some(offsets(&[(0, 1)])), None, now)?;

    let (first_request, first_offsets) = commit_request(&mut consumer, now)?;
    let (second_request, second_offsets) = commit_request(&mut consumer, now)?;
    assert_eq!(
        (vec![(0, 0)], vec![(0, 1)]),
        (first_offsets, second_offsets)
    );

    for request in [first_request, second_request] {
        consumer.on_response(
            request.id,
            Ok(commit_response(&[(0, ErrorCode::None)])),
            now,
        );
    }

    assert_eq!(
        vec![first, second],
        completed_commits(&events(&mut consumer))
            .into_iter()
            .map(|(handle, _)| handle)
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Kafka's [`testEnsureCompletingAsyncCommitsWhenSyncCommitWithoutOffsets`]: a synchronous
/// commit without offsets sends nothing, and completes after the commits before it.
///
/// [`testEnsureCompletingAsyncCommitsWhenSyncCommitWithoutOffsets`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L610-L632
#[test]
fn empty_sync_commit_waits_for_earlier_commits() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    let first = consumer.commit_async(Some(offsets(&[(0, 0)])), now)?;
    let empty = consumer.commit_sync(Some(BTreeMap::new()), None, now)?;

    let (request, _) = commit_request(&mut consumer, now)?;
    assert_matches!(consumer.next_request(now), None);
    assert!(events(&mut consumer).is_empty());

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        now,
    );
    assert_matches!(consumer.next_request(now), None);
    assert_eq!(
        vec![first, empty],
        completed_commits(&events(&mut consumer))
            .into_iter()
            .map(|(handle, _)| handle)
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Kafka's [`testCommitOffsetMetadataTooLarge`], [`testCommitOffsetUnknownMemberId`],
/// [`testCommitOffsetIllegalGeneration`] and [`testCommitOffsetRebalanceInProgress`], with the
/// other errors of the table of Kafka's `OffsetCommitResponseHandler`: each error fails the
/// commit as Kafka fails it, and changes the membership as Kafka changes it.
///
/// [`testCommitOffsetMetadataTooLarge`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2743-L2752
/// [`testCommitOffsetUnknownMemberId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2765-L2774
/// [`testCommitOffsetIllegalGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2754-L2763
/// [`testCommitOffsetRebalanceInProgress`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3014-L3061
#[test]
fn commit_errors_fail_as_kafka_fails_them() -> Result<(), Error> {
    let now = Instant::now();

    for (error, expected, member_id, generation_id) in [
        (
            ErrorCode::OffsetMetadataTooLarge,
            ConsumerError::Response {
                api: "OffsetCommit",
                error: ErrorCode::OffsetMetadataTooLarge,
            },
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::InvalidCommitOffsetSize,
            ConsumerError::Response {
                api: "OffsetCommit",
                error: ErrorCode::InvalidCommitOffsetSize,
            },
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::GroupAuthorizationFailed,
            ConsumerError::Response {
                api: "OffsetCommit",
                error: ErrorCode::GroupAuthorizationFailed,
            },
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::TopicAuthorizationFailed,
            ConsumerError::TopicAuthorization(BTreeSet::from([TOPIC.to_owned()])),
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::InvalidRequest,
            ConsumerError::Response {
                api: "OffsetCommit",
                error: ErrorCode::InvalidRequest,
            },
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::FencedInstanceId,
            ConsumerError::FencedInstanceId,
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::RebalanceInProgress,
            ConsumerError::RebalanceInProgress,
            MEMBER_ID,
            1,
        ),
        (
            ErrorCode::UnknownMemberId,
            ConsumerError::CommitFailed,
            "",
            -1,
        ),
        (
            ErrorCode::IllegalGeneration,
            ConsumerError::CommitFailed,
            MEMBER_ID,
            -1,
        ),
    ] {
        let (mut consumer, _, request) = committing(&[(0, 1)])?;
        consumer.on_response(request.id, Ok(commit_response(&[(0, error)])), now);

        let events = events(&mut consumer);
        let completed = completed_commits(&events);
        assert_matches!(
            completed.as_slice(),
            [(_, Err(Error::Consumer(failed)))] if *failed == expected,
            "{error:?}"
        );

        let generation = consumer
            .member()
            .map(|member| member.generation().clone())
            .unwrap_or_default();
        assert_eq!(
            (member_id, generation_id),
            (generation.member_id.as_str(), generation.generation_id),
            "{error:?}"
        );
    }
    Ok(())
}

/// `REBALANCE_IN_PROGRESS` makes the member rejoin.
#[test]
fn rebalance_in_progress_makes_the_member_rejoin() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, _, request) = committing(&[(0, 1)])?;

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::RebalanceInProgress)])),
        now,
    );
    _ = events(&mut consumer);
    _ = consumer.poll(now)?;
    assert_matches!(consumer.next_request(now), None);

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    consumer.revocation_complete(now);
    _ = body::<JoinGroupRequest>(&next_request(&mut consumer, now)?)?;
    Ok(())
}

/// Kafka's [`testCommitOffsetIllegalGenerationWithNewGeneration`] and
/// [`testCommitOffsetFencedInstanceWithRebalancingGeneration`]: a commit of an earlier
/// generation fails as a rebalance in progress while the member rejoins, and the member keeps
/// its new state.
///
/// [`testCommitOffsetIllegalGenerationWithNewGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2776-L2804
/// [`testCommitOffsetFencedInstanceWithRebalancingGeneration`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2929-L2957
#[test]
fn commit_of_an_earlier_generation_fails_as_a_rebalance() -> Result<(), Error> {
    for error in [ErrorCode::IllegalGeneration, ErrorCode::FencedInstanceId] {
        let now = Instant::now();
        let (mut consumer, _, request) = committing(&[(0, 1)])?;

        // A heartbeat resets the generation, and the member rejoins.
        let heartbeat_at = now + Duration::from_secs(4);
        let heartbeat = next_request(&mut consumer, heartbeat_at)?;
        consumer.on_response(
            heartbeat.id,
            Ok(crate::HeartbeatResponse::default()
                .error_code(ErrorCode::IllegalGeneration.into())
                .into()),
            heartbeat_at,
        );
        _ = consumer.poll(heartbeat_at)?;
        assert_matches!(consumer.next_request(heartbeat_at), None);
        consumer.revocation_complete(heartbeat_at);
        _ = body::<JoinGroupRequest>(&next_request(&mut consumer, heartbeat_at)?)?;
        _ = events(&mut consumer);

        consumer.on_response(request.id, Ok(commit_response(&[(0, error)])), heartbeat_at);

        assert_matches!(
            completed_commits(&events(&mut consumer)).as_slice(),
            [(_, Err(Error::Consumer(ConsumerError::RebalanceInProgress)))],
            "{error:?}"
        );
        assert_eq!(
            Some(MEMBER_ID),
            consumer
                .member()
                .map(|member| member.generation().member_id.as_str()),
            "{error:?}"
        );
    }
    Ok(())
}

/// A fenced commit of an earlier generation fails as a failed commit while the member does not
/// rejoin.
#[test]
fn fenced_commit_of_an_earlier_generation_fails() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, _, request) = committing(&[(0, 1)])?;

    let heartbeat_at = now + Duration::from_secs(4);
    let heartbeat = next_request(&mut consumer, heartbeat_at)?;
    consumer.on_response(
        heartbeat.id,
        Ok(crate::HeartbeatResponse::default()
            .error_code(ErrorCode::IllegalGeneration.into())
            .into()),
        heartbeat_at,
    );

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::FencedInstanceId)])),
        heartbeat_at,
    );

    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(Error::Consumer(ConsumerError::CommitFailed)))]
    );
    Ok(())
}

/// Kafka's [`testCommitOffsetRequestAsyncWithFencedInstanceIdException`] and
/// [`testCommitOffsetRequestAsyncAlwaysReceiveFencedException`]: once an asynchronous commit
/// is fenced, every later poll and commit fails.
///
/// [`testCommitOffsetRequestAsyncWithFencedInstanceIdException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3461-L3464
/// [`testCommitOffsetRequestAsyncAlwaysReceiveFencedException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3466-L3475
#[test]
fn fenced_async_commit_fails_every_later_call() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, _, request) = committing(&[(0, 1)])?;

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::FencedInstanceId)])),
        now,
    );

    for _ in 0..2 {
        assert_matches!(
            consumer.poll(now),
            Err(Error::Consumer(ConsumerError::FencedInstanceId))
        );
    }
    assert_matches!(
        consumer.commit_async(None, now),
        Err(Error::Consumer(ConsumerError::FencedInstanceId))
    );
    assert_matches!(
        consumer.commit_sync(None, None, now),
        Err(Error::Consumer(ConsumerError::FencedInstanceId))
    );
    Ok(())
}

/// Kafka fails a commit without a request while the group rebalances, and after the member
/// left its generation ([`testCommitAfterLeaveGroup`]).
///
/// [`testCommitAfterLeaveGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2565-L2591
#[test]
fn commit_outside_a_stable_generation_fails_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    assert_matches!(consumer.next_request(now), None);
    consumer.revocation_complete(now);
    _ = body::<JoinGroupRequest>(&next_request(&mut consumer, now)?)?;
    _ = events(&mut consumer);

    _ = consumer.commit_async(Some(offsets(&[(0, 1)])), now)?;
    assert_matches!(consumer.next_request(now), None);
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(Error::Consumer(ConsumerError::RebalanceInProgress)))]
    );

    let mut consumer = idle(now)?;
    let heartbeat_at = now + Duration::from_secs(4);
    let heartbeat = next_request(&mut consumer, heartbeat_at)?;
    consumer.on_response(
        heartbeat.id,
        Ok(crate::HeartbeatResponse::default()
            .error_code(ErrorCode::UnknownMemberId.into())
            .into()),
        heartbeat_at,
    );

    _ = consumer.commit_async(Some(offsets(&[(0, 1)])), heartbeat_at)?;
    assert_matches!(consumer.next_request(heartbeat_at), None);
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(Error::Consumer(ConsumerError::CommitFailed)))]
    );
    Ok(())
}

/// Kafka refuses a negative offset, and completes an empty asynchronous commit without a
/// request.
#[test]
fn negative_and_empty_commits() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    _ = consumer.commit_async(Some(offsets(&[(0, -1)])), now)?;
    _ = consumer.commit_async(Some(BTreeMap::new()), now)?;
    assert_matches!(consumer.next_request(now), None);

    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [
            (_, Err(Error::Consumer(ConsumerError::NegativeOffset(-1)))),
            (_, Ok(())),
        ]
    );
    Ok(())
}

/// Kafka's [`testOperationsByAssigningConsumerWithDefaultGroupId`]: a consumer without a group
/// cannot commit, nor look up committed offsets.
///
/// [`testOperationsByAssigningConsumerWithDefaultGroupId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1852-L1862
#[test]
fn consumer_without_a_group_cannot_commit() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    assert_matches!(
        consumer.commit_sync(None, None, now),
        Err(Error::Consumer(ConsumerError::NoGroupId))
    );
    assert_matches!(
        consumer.commit_async(None, now),
        Err(Error::Consumer(ConsumerError::NoGroupId))
    );
    assert_matches!(
        consumer.committed([tp(0)], None, now),
        Err(Error::Consumer(ConsumerError::NoGroupId))
    );
    Ok(())
}

/// Kafka's [`testFetchCommittedOffsets`]: `committed` returns the committed offsets, with their
/// metadata, and changes no position.
///
/// [`testFetchCommittedOffsets`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3119-L3136
#[test]
fn committed_returns_the_committed_offsets() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    consumer.seek(&tp(0), 7)?;

    // The response leaves out partition 2, which has no committed offset then.
    let handle = consumer.committed([tp(0), tp(1), tp(2)], None, now)?;
    let request = next_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(OffsetFetchResponse::default()
            .groups(Some(vec![
                OffsetFetchResponseGroup::default()
                    .group_id(GROUP_ID.into())
                    .topics(Some(vec![
                        OffsetFetchResponseTopics::default()
                            .name(TOPIC.into())
                            .partitions(Some(vec![
                                OffsetFetchResponsePartitions::default()
                                    .partition_index(0)
                                    .committed_offset(500)
                                    .committed_leader_epoch(2)
                                    .metadata(Some("meta".into())),
                                OffsetFetchResponsePartitions::default()
                                    .partition_index(1)
                                    .committed_offset(-1)
                                    .committed_leader_epoch(-1),
                            ])),
                    ])),
            ]))
            .into()),
        now,
    );

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed { handle: completed, result: Ok(committed) }]
            if *completed == handle
                && *committed == BTreeMap::from([
                    (tp(0), Some(OffsetAndMetadata {
                        offset: 500,
                        leader_epoch: Some(2),
                        metadata: "meta".into(),
                    })),
                    (tp(1), None),
                    (tp(2), None),
                ])
    );
    assert_eq!(Some(7), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testCommittedThrowsTimeoutExceptionForNoResponse`]: `committed` fails with a
/// timeout without a response, and retries a retriable error until then.
///
/// [`testCommittedThrowsTimeoutExceptionForNoResponse`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L3360-L3384
#[test]
fn committed_times_out() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    _ = consumer.committed([tp(0)], Some(Duration::from_secs(1)), now)?;
    let request = next_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::CoordinatorLoadInProgress, &[])),
        now,
    );
    _ = body::<OffsetFetchRequest>(&next_request(
        &mut consumer,
        now + Duration::from_millis(200),
    )?)?;

    assert_matches!(consumer.next_request(now + Duration::from_secs(2)), None);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed {
            result: Err(Error::Consumer(ConsumerError::TimedOut {
                operation: "committed",
                last_error: Some(ErrorCode::CoordinatorLoadInProgress),
            })),
            ..
        }]
    );
    Ok(())
}

/// `committed` raises an error that Kafka raises, and retries after a failed request.
#[test]
fn committed_raises_a_fatal_error() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    _ = consumer.committed([tp(0)], None, now)?;
    let request = next_request(&mut consumer, now)?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);

    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);

    let request = next_request(&mut consumer, now + Duration::from_millis(200))?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::GroupAuthorizationFailed, &[])),
        now,
    );

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed {
            result: Err(Error::Consumer(ConsumerError::Response {
                error: ErrorCode::GroupAuthorizationFailed,
                ..
            })),
            ..
        }]
    );
    Ok(())
}

/// A retriable error that arrives after the timeout of a synchronous commit fails the commit
/// at once.
#[test]
fn sync_commit_fails_on_a_retriable_error_after_its_timeout() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 1)])), Some(Duration::from_secs(1)), now)?;

    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(
            0,
            ErrorCode::CoordinatorLoadInProgress,
        )])),
        now + Duration::from_secs(2),
    );

    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(Error::Consumer(ConsumerError::TimedOut { .. })))]
    );
    Ok(())
}

/// An asynchronous commit in flight waits for its response, also after the time that it may
/// wait for the coordinator.
#[test]
fn async_commit_in_flight_waits_for_its_response() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_async(Some(offsets(&[(0, 1)])), now)?;

    let sent = now + Duration::from_secs(1);
    let (request, _) = commit_request(&mut consumer, sent)?;

    // The commit may wait for the coordinator until 30 seconds after the call, and its request
    // times out 30 seconds after it was sent.
    let between = now + Duration::from_millis(30_500);
    _ = std::iter::from_fn(|| consumer.next_request(between)).count();
    assert!(completed_commits(&events(&mut consumer)).is_empty());
    assert!(
        consumer
            .next_deadline()
            .is_none_or(|deadline| deadline > between)
    );

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        between,
    );
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Ok(()))]
    );
    Ok(())
}

/// A synchronous commit that waits across a rebalance fails instead of committing with the
/// generation after the rebalance, so that it does not overwrite a commit of the next owner of
/// a partition. Kafka's commit cannot wait across a rebalance, because it blocks the poll that
/// rebalances.
#[test]
fn sync_commit_retry_after_a_rebalance_does_not_use_the_new_generation() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 1)])), None, now)?;

    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(
            0,
            ErrorCode::CoordinatorLoadInProgress,
        )])),
        now,
    );

    // The group rebalances into generation 2 while the commit backs off.
    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    assert_matches!(join_group(&mut consumer, now, 2, &[0])?, None);
    consumer.revocation_complete(now);
    _ = join_group(&mut consumer, now, 2, &[0])?;
    assert_eq!(
        Some(2),
        consumer
            .member()
            .and_then(ClassicGroupMember::generation_if_stable)
            .map(|generation| generation.generation_id)
    );
    _ = events(&mut consumer);

    let retry = now + Duration::from_secs(1);
    let requests = std::iter::from_fn(|| consumer.next_request(retry)).collect::<Vec<_>>();
    assert!(
        requests
            .iter()
            .all(|request| body::<crate::OffsetCommitRequest>(request).is_err())
    );
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(_, Err(Error::Consumer(ConsumerError::CommitFailed)))]
    );
    Ok(())
}

/// The consumer reports the outcomes of commits in the order of the calls, also when the
/// responses come in another order.
#[test]
fn commit_outcomes_come_in_the_order_of_the_calls() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    let first = consumer.commit_async(Some(offsets(&[(0, 0)])), now)?;
    let second = consumer.commit_async(Some(offsets(&[(0, 1)])), now)?;
    let (first_request, _) = commit_request(&mut consumer, now)?;
    let (second_request, _) = commit_request(&mut consumer, now)?;

    consumer.on_response(
        second_request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        now,
    );
    assert!(completed_commits(&events(&mut consumer)).is_empty());

    consumer.on_response(first_request.id, Err(RequestFailure::Disconnected), now);
    let events = events(&mut consumer);
    assert_matches!(
        completed_commits(&events).as_slice(),
        [
            (handle, Err(Error::Consumer(ConsumerError::RetriableCommitFailed(None)))),
            (later, Ok(())),
        ] if *handle == first && *later == second
    );
    Ok(())
}

/// An asynchronous commit that waits for the coordinator fails as retriable after the request
/// timeout.
#[test]
fn async_commit_waiting_for_the_coordinator_fails_after_the_request_timeout() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 5)?;
    let handle = consumer.commit_async(None, now)?;

    // Nothing answers the lookup of the coordinator.
    _ = std::iter::from_fn(|| consumer.next_request(now)).count();
    assert!(completed_commits(&events(&mut consumer)).is_empty());

    let timeout = now + Duration::from_secs(30);
    _ = std::iter::from_fn(|| consumer.next_request(timeout)).count();
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(completed, Err(Error::Consumer(ConsumerError::RetriableCommitFailed(Some(
            ErrorCode::CoordinatorNotAvailable
        )))))] if *completed == handle
    );
    Ok(())
}

/// A consumer without a group has closed at once, and one in a group once its last commit
/// ended and its member handed over the LeaveGroup request.
#[test]
fn consumer_reports_when_it_has_closed() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    consumer.close(now);
    assert!(consumer.is_closed());

    let mut config = grouped();
    config.enable_auto_commit = true;
    let mut consumer = consuming(config, &[0], now)?;
    consumer.close(now);
    assert!(!consumer.is_closed());

    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        now,
    );
    consumer.revocation_complete(now);
    assert!(!consumer.is_closed());

    _ = body::<crate::LeaveGroupRequest>(&next_request(&mut consumer, now)?)?;
    assert!(consumer.is_closed());
    Ok(())
}

/// A consumer that closes with a commit in flight has not closed until the commit ends.
#[test]
fn consumer_with_a_commit_in_flight_has_not_closed() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_async(Some(offsets(&[(0, 1)])), now)?;
    let (request, _) = commit_request(&mut consumer, now)?;

    consumer.close(now);
    consumer.revocation_complete(now);
    _ = body::<crate::LeaveGroupRequest>(&next_request(&mut consumer, now)?)?;
    assert!(!consumer.is_closed());

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        now,
    );
    assert!(consumer.is_closed());
    Ok(())
}

/// A retry of a synchronous commit never overwrites a later commit: a commit after it waits
/// until the retries end, as Kafka's `commitSync` blocks until then.
#[test]
fn later_commit_waits_for_an_earlier_commit_that_retries() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;
    _ = consumer.commit_sync(Some(offsets(&[(0, 5)])), None, now)?;

    let (request, sent) = commit_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 5)], sent);
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(
            0,
            ErrorCode::CoordinatorLoadInProgress,
        )])),
        now,
    );

    _ = consumer.commit_async(Some(offsets(&[(0, 10)])), now)?;
    assert_matches!(consumer.next_request(now), None);

    let later = now + Duration::from_secs(1);
    let (request, sent) = commit_request(&mut consumer, later)?;
    assert_eq!(vec![(0, 5)], sent);
    // The asynchronous commit waits while the retry is in flight too.
    assert_matches!(consumer.next_request(later), None);
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        later,
    );

    let (_, sent) = commit_request(&mut consumer, later)?;
    assert_eq!(vec![(0, 10)], sent);
    Ok(())
}

/// The close timeout bounds every commit that has not ended, also an asynchronous one that
/// the application sent before the close, so the consumer closes by then.
#[test]
fn close_timeout_bounds_earlier_commits() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.close_timeout = Duration::from_secs(1);
    let mut consumer = consuming(config, &[0], now)?;
    consumer.pause([tp(0)])?;
    let handle = consumer.commit_async(Some(offsets(&[(0, 1)])), now)?;
    _ = commit_request(&mut consumer, now)?;

    consumer.close(now);
    _ = events(&mut consumer);

    let deadline = now + Duration::from_secs(1);
    assert_eq!(Some(deadline), consumer.next_deadline());
    let requests = settle(&mut consumer, deadline);
    assert_matches!(
        requests.as_slice(),
        [request] if matches!(request.body, Body::LeaveGroupRequest(_))
    );
    assert_matches!(
        completed_commits(&events(&mut consumer)).as_slice(),
        [(completed, Err(Error::Consumer(ConsumerError::TimedOut { operation: "commit", .. })))]
            if *completed == handle
    );
    assert!(consumer.is_closed());
    Ok(())
}

/// A lookup of committed offsets that has not ended when the consumer closes fails with
/// `Closed`, so the application reads the outcome of each lookup before the consumer has
/// closed.
#[test]
fn close_ends_the_lookups_of_committed_offsets() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    let lookup = consumer.committed([tp(0)], None, now)?;
    _ = body::<FindCoordinatorRequest>(&next_request(&mut consumer, now)?)?;

    consumer.close(now);

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed {
            handle,
            result: Err(Error::Consumer(ConsumerError::Closed)),
        }] if *handle == lookup
    );
    assert!(consumer.is_closed());
    Ok(())
}

/// A timeout whose end the consumer cannot compute fails the call, instead of a deadline that
/// has already passed.
#[test]
fn timeout_too_long_is_refused() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = idle(now)?;

    assert_matches!(
        consumer.commit_sync(Some(offsets(&[(0, 1)])), Some(Duration::MAX), now),
        Err(Error::Consumer(ConsumerError::TimeoutTooLong(
            Duration::MAX
        )))
    );
    assert_matches!(
        consumer.committed([tp(0)], Some(Duration::MAX), now),
        Err(Error::Consumer(ConsumerError::TimeoutTooLong(
            Duration::MAX
        )))
    );
    assert_matches!(consumer.next_request(now), None);
    Ok(())
}

/// The `Debug` of an offset writes the length of its metadata, which the application
/// chooses, not the metadata.
#[test]
fn offset_debug_leaves_out_the_metadata() {
    let offset = OffsetAndMetadata {
        offset: 5,
        leader_epoch: None,
        metadata: "checkpoint-secret".into(),
    };

    let debug = format!("{offset:?}");
    assert!(!debug.contains("secret"), "{debug}");
    assert!(debug.contains("metadata_len: 17"), "{debug}");
}
