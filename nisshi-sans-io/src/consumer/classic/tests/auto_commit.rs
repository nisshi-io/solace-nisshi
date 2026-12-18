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

//! How the consumer commits offsets by itself: in `poll`, before a revocation, and when it
//! closes.

use super::*;

const INTERVAL: Duration = Duration::from_secs(5);

/// The configuration of [`grouped`] with auto-commit on, and a heartbeat interval longer than
/// each test, so that the member sends no heartbeat between the requests of a test.
fn auto_committing() -> ConsumerConfig {
    let mut config = ConsumerConfig {
        enable_auto_commit: true,
        ..grouped()
    };
    config.member.heartbeat_interval = Duration::from_secs(40);
    config
}

/// Kafka's [`testAutoCommitDynamicAssignment`] and [`testAutoCommitAwaitsInterval`]: `poll`
/// commits the positions once `auto.commit.interval.ms` has passed since the assignment, and
/// the application sees no event of it.
///
/// [`testAutoCommitDynamicAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2373-L2384
/// [`testAutoCommitAwaitsInterval`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2419-L2454
#[test]
fn poll_commits_after_the_interval() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 100)?;

    let early = now + INTERVAL - Duration::from_millis(100);
    _ = consumer.poll(early)?;
    _ = fetch_request(&mut consumer, early)?;
    assert_matches!(consumer.next_request(early), None);

    let due = now + INTERVAL;
    assert_eq!(Some(due), consumer.next_auto_commit());
    _ = consumer.poll(due)?;
    let (request, offsets) = commit_request(&mut consumer, due)?;
    assert_eq!(vec![(0, 100)], offsets);

    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        due,
    );
    assert!(events(&mut consumer).is_empty());
    Ok(())
}

/// Kafka's [`testAutoCommitRetryBackoff`]: a retriable failure of an auto-commit retries after
/// the backoff, with the positions of then.
///
/// [`testAutoCommitRetryBackoff`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2386-L2417
#[test]
fn failed_auto_commit_retries_after_the_backoff() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 100)?;

    let due = now + INTERVAL;
    _ = consumer.poll(due)?;
    let (request, _) = commit_request(&mut consumer, due)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::NotCoordinator)])),
        due,
    );
    assert_matches!(
        consumer.member().and_then(ClassicGroupMember::coordinator),
        None
    );

    let request = next_request(&mut consumer, due)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), due);
    consumer.seek(&tp(0), 200)?;

    let half = due + Duration::from_millis(50);
    _ = consumer.poll(half)?;
    assert!(
        std::iter::from_fn(|| consumer.next_request(half))
            .all(|request| !matches!(request.body, Body::OffsetCommitRequest(_)))
    );

    let retry = due + Duration::from_millis(100);
    _ = consumer.poll(retry)?;
    let (_, offsets) = commit_request(&mut consumer, retry)?;
    assert_eq!(vec![(0, 200)], offsets);
    Ok(())
}

/// Kafka's [`testAutoCommitSentBeforePositionUpdate`]: the auto-commit of a poll commits the
/// positions before the records that the poll returns.
///
/// [`testAutoCommitSentBeforePositionUpdate`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1121-L1151
#[test]
fn auto_commit_precedes_the_records_of_its_poll() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(0, 5)?], 100)],
    )?;

    let due = now + INTERVAL;
    assert_eq!(5, consumer.poll(due)?.len());
    let (_, offsets) = commit_request(&mut consumer, due)?;
    assert_eq!(vec![(0, 0)], offsets);
    Ok(())
}

/// Kafka's [`testAutoCommitManualAssignment`], [`testAutoCommitManualAssignmentCoordinatorUnknown`]
/// and [`testManualAssignmentChangeWithAutoCommitEnabled`]: a consumer that assigned its
/// partitions itself auto-commits too, after it found the coordinator, and before it changes
/// its assignment.
///
/// [`testAutoCommitManualAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2480-L2493
/// [`testAutoCommitManualAssignmentCoordinatorUnknown`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2495-L2516
/// [`testManualAssignmentChangeWithAutoCommitEnabled`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1557-L1611
#[test]
fn manual_assignment_auto_commits() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(auto_committing())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 10)?;
    _ = consumer.poll(now)?;

    let due = now + INTERVAL;
    consumer.assign([tp(1)], due)?;

    let request = next_request(&mut consumer, due)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), due);
    answer_metadata(&mut consumer, due, &[(TOPIC, 4)])?;

    let (request, offsets) = commit_request(&mut consumer, due)?;
    assert_eq!(vec![(0, 10)], offsets);
    assert_eq!(
        Some(-1),
        body::<crate::OffsetCommitRequest>(&request)?.generation_id_or_member_epoch
    );
    Ok(())
}

/// Kafka's [`testOnJoinPrepareWithOffsetCommitShouldSuccessAfterRetry`] and
/// [`testJoinPrepareAndCommitCompleted`]: before a rebalance revokes partitions, the consumer
/// commits the positions, retries a retriable error, and passes on the revocation after the
/// commit.
///
/// [`testOnJoinPrepareWithOffsetCommitShouldSuccessAfterRetry`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1343-L1363
/// [`testJoinPrepareAndCommitCompleted`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1423-L1440
#[test]
fn revocation_waits_for_the_auto_commit() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 10)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;

    let (request, offsets) = commit_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 10)], offsets);
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(
            0,
            ErrorCode::CoordinatorLoadInProgress,
        )])),
        now,
    );
    assert!(events(&mut consumer).is_empty());

    let retry = now + Duration::from_millis(200);
    let (request, _) = commit_request(&mut consumer, retry)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        retry,
    );

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(revoked)] if *revoked == BTreeSet::from([tp(0)])
    );
    consumer.revocation_complete(retry);
    _ = body::<JoinGroupRequest>(&next_request(&mut consumer, retry)?)?;
    Ok(())
}

/// A failed auto-commit before a revocation still passes on the revocation.
#[test]
fn failed_revocation_commit_passes_on_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 10)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::OffsetMetadataTooLarge)])),
        now,
    );

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    Ok(())
}

/// Kafka's `unsubscribe` revokes the partitions without an auto-commit.
#[test]
fn unsubscribe_does_not_auto_commit() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 10)?;

    consumer.unsubscribe(now)?;

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    consumer.revocation_complete(now);
    _ = body::<crate::LeaveGroupRequest>(&next_request(&mut consumer, now)?)?;
    Ok(())
}

/// Kafka's [`testCloseDynamicAssignment`]: closing commits the positions, then revokes the
/// partitions and leaves the group.
///
/// [`testCloseDynamicAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3327-L3332
#[test]
fn close_commits_then_leaves() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 5)?;

    consumer.close(now);
    assert!(events(&mut consumer).is_empty());

    let (request, offsets) = commit_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 5)], offsets);
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        now,
    );

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(revoked)] if *revoked == BTreeSet::from([tp(0)])
    );
    consumer.revocation_complete(now);
    _ = body::<crate::LeaveGroupRequest>(&next_request(&mut consumer, now)?)?;
    assert_matches!(consumer.next_request(now), None);
    Ok(())
}

/// Kafka's [`testCloseManualAssignment`] and [`testCloseCoordinatorNotKnownManualAssignment`]:
/// a consumer that assigned its partitions itself commits when it closes, and gives up the
/// commit after the close timeout.
///
/// [`testCloseManualAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3334-L3339
/// [`testCloseCoordinatorNotKnownManualAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3341-L3348
#[test]
fn close_of_a_manual_assignment_commits_within_the_close_timeout() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(auto_committing())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 5)?;

    consumer.close(now);

    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(
        request.id,
        Ok(FindCoordinatorResponse::default()
            .coordinators(Some(vec![
                FoundCoordinator::default()
                    .key(GROUP_ID.into())
                    .error_code(ErrorCode::CoordinatorNotAvailable.into()),
            ]))
            .into()),
        now,
    );

    let timeout = now + Duration::from_secs(30);
    assert!(
        consumer
            .next_deadline()
            .is_some_and(|deadline| deadline <= timeout)
    );
    assert!(
        std::iter::from_fn(|| consumer.next_request(timeout))
            .all(|request| matches!(request.body, Body::FindCoordinatorRequest(_)))
    );
    assert_eq!(None, consumer.next_deadline());
    Ok(())
}

/// A failed commit on close does not stop the close.
#[test]
fn failed_close_commit_still_leaves() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 5)?;

    consumer.close(now);
    let (request, _) = commit_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::GroupAuthorizationFailed)])),
        now,
    );

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    Ok(())
}

/// A second close with a timeout that ends sooner brings the close forward, so the commit of
/// the first close expires at the second close's deadline and releases the revocation.
#[test]
fn second_close_with_a_shorter_timeout_ends_the_close_sooner() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 5)?;
    consumer.close_within(Duration::from_secs(5), now);
    _ = commit_request(&mut consumer, now)?;

    let retried = now + Duration::from_millis(25);
    consumer.close_within(Duration::ZERO, retried);
    assert_eq!(Some(retried), consumer.next_deadline());
    consumer.expire(retried);

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(revoked)] if *revoked == BTreeSet::from([tp(0)])
    );
    Ok(())
}

/// A second close with a timeout that ends later keeps the first close's deadline, so an
/// asynchronous commit that only the close deadline ends still fails at it.
#[test]
fn second_close_with_a_longer_timeout_keeps_the_close_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.seek(&tp(0), 5)?;
    // The commit is in flight and does not retry, so its own deadline does not end it.
    let pending = consumer.commit_async(None, now)?;
    _ = commit_request(&mut consumer, now)?;
    consumer.close_within(Duration::from_secs(5), now);

    consumer.close_within(Duration::from_secs(20), now + Duration::from_secs(1));
    consumer.expire(now + Duration::from_secs(5));

    assert!(
        events(&mut consumer).iter().any(|event| matches!(
            event,
            ConsumerEvent::CommitCompleted { handle, result: Err(_), .. } if *handle == pending
        )),
        "the asynchronous commit did not fail at the first close's deadline"
    );
    Ok(())
}

/// Kafka's `poll` reaches the auto-commit only while the member knows its coordinator, so an
/// auto-commit that is due waits for the next poll after the member found the coordinator.
#[test]
fn auto_commit_waits_for_a_poll_with_the_coordinator() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.pause([tp(0)])?;
    consumer.seek(&tp(0), 10)?;

    let due = now + INTERVAL;
    _ = consumer.poll(due)?;
    let (request, _) = commit_request(&mut consumer, due)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::NotCoordinator)])),
        due,
    );

    let retry = due + Duration::from_millis(200);
    _ = consumer.poll(retry)?;
    let request = next_request(&mut consumer, retry)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), retry);
    assert_matches!(consumer.next_request(retry), None);

    _ = consumer.poll(retry)?;
    let (_, offsets) = commit_request(&mut consumer, retry)?;
    assert_eq!(vec![(0, 10)], offsets);
    Ok(())
}

/// Kafka's [`testAutoCommitDynamicAssignmentRebalance`]: an assignment starts the interval of
/// the auto-commit again.
///
/// [`testAutoCommitDynamicAssignmentRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2456-L2478
#[test]
fn assignment_restarts_the_auto_commit_interval() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(auto_committing(), &[0], now)?;
    consumer.pause([tp(0)])?;
    consumer.seek(&tp(0), 10)?;

    let rebalance = now + Duration::from_secs(4);
    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(rebalance)?;
    let (request, _) = commit_request(&mut consumer, rebalance)?;
    consumer.on_response(
        request.id,
        Ok(commit_response(&[(0, ErrorCode::None)])),
        rebalance,
    );
    consumer.revocation_complete(rebalance);
    let request = join_group(&mut consumer, rebalance, 2, &[0])?
        .ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    answer_committed(&mut consumer, &request, rebalance, &[(0, 10)])?;
    consumer.pause([tp(0)])?;

    // The first interval has passed, and the interval since the assignment has not.
    let first = now + INTERVAL;
    _ = consumer.poll(first)?;
    assert_matches!(consumer.next_request(first), None);

    let second = rebalance + INTERVAL;
    _ = consumer.poll(second)?;
    let (_, offsets) = commit_request(&mut consumer, second)?;
    assert_eq!(vec![(0, 10)], offsets);
    Ok(())
}

/// An auto-commit that waits for the coordinator ends after the request timeout, so that
/// auto-commits do not pile up while the coordinator is away.
#[test]
fn auto_commit_waiting_for_the_coordinator_ends_after_the_request_timeout() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(auto_committing())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 10)?;
    _ = consumer.poll(now)?;

    let due = now + INTERVAL;
    _ = consumer.poll(due)?;
    // Nothing answers the lookup of the coordinator.
    _ = std::iter::from_fn(|| consumer.next_request(due)).count();
    assert_eq!(1, consumer.commits.len());

    let timeout = due + Duration::from_secs(30);
    _ = std::iter::from_fn(|| consumer.next_request(timeout)).count();
    assert!(consumer.commits.is_empty());
    Ok(())
}

/// While the member joins, `poll` can't send the auto-commit, so the consumer gives no time
/// for it, which would otherwise pass and make a driver poll without end. It gives the time
/// again once the member is stable.
#[test]
fn auto_commit_has_no_wake_up_time_while_the_member_joins() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.enable_auto_commit = true;
    let mut consumer = ClassicConsumer::new(config)?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;
    assert_eq!(None, consumer.next_auto_commit());

    _ = join_group(&mut consumer, now, 1, &[0])?;
    assert!(consumer.next_auto_commit().is_some());
    Ok(())
}
