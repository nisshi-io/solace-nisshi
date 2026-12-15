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

//! How the consumer follows the membership of its group: the partitions that it gives up and
//! receives in a rebalance.

use super::*;

/// Kafka's [`testFetchDuringEagerRebalance`] and [`testInflightFetchOnPendingPartitions`]: the
/// consumer returns no records of a fetch that completes after an eager rebalance revoked its
/// partition, and keeps the position until the application acknowledges the revocation.
///
/// [`testFetchDuringEagerRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1335-L1357
/// [`testInflightFetchOnPendingPartitions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L279-L292
#[test]
fn fetch_that_completes_after_a_revocation_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(grouped(), &[0], now)?;
    let (fetch, _) = fetch_request(&mut consumer, now)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    assert_matches!(consumer.next_request(now), None);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(revoked)] if *revoked == BTreeSet::from([tp(0)])
    );

    consumer.on_response(
        fetch.id,
        Ok(fetched(vec![partition_data(0, vec![records(0, 3)?], 100)])),
        now,
    );
    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    assert_eq!(BTreeSet::from([tp(0)]), consumer.assignment());

    consumer.revocation_complete(now);
    assert!(consumer.assignment().is_empty());
    assert_matches!(
        consumer.position(&tp(0)),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    _ = body::<JoinGroupRequest>(&next_request(&mut consumer, now)?)?;
    Ok(())
}

/// Kafka's [`testFetchDuringCooperativeRebalance`]: in a cooperative rebalance, a partition
/// that stays keeps its position and its fetched records.
///
/// [`testFetchDuringCooperativeRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1359-L1383
#[test]
fn cooperative_rebalance_keeps_the_retained_partitions() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.assignors = vec![Assignor::CooperativeSticky];
    let mut consumer = consuming(config, &[0, 1], now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(0, vec![records(0, 2)?], 100),
            partition_data(1, vec![records(0, 2)?], 100),
        ],
    )?;

    consumer.enforce_rebalance(None)?;
    _ = join_group(&mut consumer, now, 2, &[0])?;

    assert_matches!(
        events(&mut consumer).as_slice(),
        [
            ConsumerEvent::PartitionsRevoked(revoked),
            ConsumerEvent::PartitionsAssigned { assignment, .. },
        ] if *revoked == BTreeSet::from([tp(1)]) && *assignment == BTreeSet::from([tp(0)])
    );

    assert_eq!(
        vec![(0, 0), (0, 1)],
        consumer
            .poll(now)?
            .iter()
            .map(|record| (record.partition, record.offset))
            .collect::<Vec<_>>()
    );

    consumer.revocation_complete(now);
    assert_eq!(BTreeSet::from([tp(0)]), consumer.assignment());
    assert_eq!(Some(2), consumer.position(&tp(0))?);
    Ok(())
}

/// The consumer raises a fatal error of the member from `poll`.
#[test]
fn fatal_error_of_the_member_is_raised() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;

    let request = next_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(FindCoordinatorResponse::default()
            .coordinators(Some(vec![
                FoundCoordinator::default()
                    .key(GROUP_ID.into())
                    .error_code(ErrorCode::GroupAuthorizationFailed.into()),
            ]))
            .into()),
        now,
    );

    assert_matches!(
        consumer.poll(now),
        Err(Error::Member(
            crate::consumer::member::MemberError::Response {
                api: "FindCoordinator",
                error: ErrorCode::GroupAuthorizationFailed,
            }
        ))
    );
    assert!(consumer.poll(now)?.is_empty());
    Ok(())
}

/// Unsubscribing revokes the partitions, which keep their positions until the application
/// acknowledges it. The consumer then leaves the group, and polls no more.
#[test]
fn unsubscribe_revokes_and_leaves() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(grouped(), &[0], now)?;

    consumer.unsubscribe(now)?;
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    assert!(consumer.subscription().is_empty());

    consumer.revocation_complete(now);
    assert!(consumer.assignment().is_empty());
    _ = body::<crate::LeaveGroupRequest>(&next_request(&mut consumer, now)?)?;
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::NotSubscribed))
    );
    Ok(())
}

/// Closing revokes the partitions, and leaves the group after the acknowledgement. Every later
/// call fails.
#[test]
fn close_revokes_and_leaves() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(grouped(), &[0], now)?;

    consumer.close(now);
    consumer.close(now);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    consumer.revocation_complete(now);

    _ = body::<crate::LeaveGroupRequest>(&next_request(&mut consumer, now)?)?;
    assert_matches!(consumer.next_request(now), None);
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::Closed))
    );
    assert_matches!(
        consumer.seek(&tp(0), 0),
        Err(Error::Consumer(ConsumerError::Closed))
    );
    Ok(())
}

/// The consumer asks for the metadata of the topics of the group's members while it leads the
/// group, and passes each Metadata response on to the member.
#[test]
fn metadata_of_the_member_reaches_the_consumer() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;

    let request = next_request(&mut consumer, now)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);

    let request = next_request(&mut consumer, now)?;
    _ = body::<JoinGroupRequest>(&request)?;
    consumer.on_response(
        request.id,
        Ok(JoinGroupResponse::default()
            .generation_id(1)
            .protocol_type(Some(CONSUMER.into()))
            .protocol_name(Some(Assignor::RANGE.into()))
            .leader(MEMBER_ID.into())
            .member_id(MEMBER_ID.into())
            .members(Some(Vec::new()))
            .into()),
        now,
    );

    // The leader's own Metadata request.
    let request = next_request(&mut consumer, now)?;
    _ = body::<MetadataRequest>(&request)?;
    consumer.on_response(request.id, Ok(metadata(&[(TOPIC, 4)])), now);
    assert!(consumer.metadata.contains_topic(TOPIC));

    _ = body::<SyncGroupRequest>(&next_request(&mut consumer, now)?)?;
    Ok(())
}

/// Returns the next request of `consumer` at `now` that is not a heartbeat, after it answers
/// each heartbeat before it.
fn next_after_heartbeats(
    consumer: &mut ClassicConsumer,
    now: Instant,
) -> Result<OutboundRequest, Error> {
    loop {
        let request = next_request(consumer, now)?;
        if !matches!(request.body, Body::HeartbeatRequest(_)) {
            return Ok(request);
        }
        consumer.on_response(
            request.id,
            Ok(crate::HeartbeatResponse::default().into()),
            now,
        );
    }
}

/// A commit while the application handles the revocation of an unsubscribe commits in the
/// member's generation, with its group instance id, as Kafka's rebalance listener runs inside
/// `unsubscribe` before the consumer leaves. An anonymous commit would fail at the broker.
#[test]
fn commit_during_an_unsubscribe_revocation_keeps_the_generation() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.group_instance_id = Some("instance-1".into());
    let mut consumer = consuming(config, &[0], now)?;

    consumer.unsubscribe(now)?;
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    assert!(consumer.subscription().is_empty());

    _ = consumer.commit_sync(None, None, now)?;
    let commit = body::<crate::OffsetCommitRequest>(&next_after_heartbeats(&mut consumer, now)?)?;
    assert_eq!(Some(1), commit.generation_id_or_member_epoch);
    assert_eq!(Some(MEMBER_ID.to_owned()), commit.member_id);
    assert_eq!(Some("instance-1".to_owned()), commit.group_instance_id);
    Ok(())
}

/// Once the member leaves because the application did not poll in time, the next poll returns
/// none of the records that the consumer fetched for its lost partitions: another member may
/// own them already. Kafka's `poll` gives them up in its join before it fetches.
#[test]
fn poll_after_the_member_lost_its_generation_returns_no_records() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.max_poll_interval = Duration::from_secs(10);
    let mut consumer = consuming(config, &[0], now)?;
    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(0, 2)?], 100)],
    )?;

    // The member answers its heartbeats until the poll interval ends, then leaves.
    let late = now + Duration::from_secs(11);
    let mut at = now;
    loop {
        at = (at + Duration::from_secs(3)).min(late);
        let request = next_after_heartbeats(&mut consumer, at);
        if let Ok(request) = request
            && matches!(request.body, Body::LeaveGroupRequest(_))
        {
            break;
        }
        assert!(at < late, "the member did not leave");
    }

    assert!(consumer.poll(late)?.is_empty());
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    Ok(())
}

/// A revoked partition that the group assigns again, after the member stopped waiting for the
/// application to acknowledge the revocation, starts afresh: the consumer looks up its
/// committed offset and fetches it, and a late acknowledgement keeps it.
#[test]
fn partition_assigned_again_after_a_timed_out_revocation_is_fetched() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.max_poll_interval = Duration::from_secs(1);
    let mut consumer = consuming(config, &[0], now)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    assert_matches!(consumer.next_request(now), None);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );

    // The member joins again once its wait for the acknowledgement ends.
    let later = now + Duration::from_secs(1);
    _ = consumer.poll(later)?;
    let request = join_group(&mut consumer, later, 2, &[0])?
        .ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsAssigned { .. }]
    );
    answer_committed(&mut consumer, &request, later, &[(0, 5)])?;

    let (_, fetch) = fetch_request(&mut consumer, later)?;
    assert_eq!(vec![(0, 5)], fetched_offsets(&fetch));

    consumer.revocation_complete(later);
    assert_eq!(BTreeSet::from([tp(0)]), consumer.assignment());
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// The consumer refuses a manual assignment while its unsubscribe waits for the application
/// to acknowledge the revocation, as it refuses a subscription. Once the member left without
/// the acknowledgement, a partition that the application assigns starts afresh, and is
/// fetched.
#[test]
fn manual_assignment_after_an_abandoned_unsubscribe_revocation_is_fetched() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.close_timeout = Duration::from_secs(1);
    let mut consumer = consuming(config, &[0], now)?;

    consumer.unsubscribe(now)?;
    _ = events(&mut consumer);
    assert_matches!(
        consumer.assign([tp(0)], now),
        Err(Error::Member(crate::consumer::member::MemberError::Leaving))
    );

    let later = now + Duration::from_secs(1);
    _ = body::<crate::LeaveGroupRequest>(&next_after_heartbeats(&mut consumer, later)?)?;

    consumer.assign([tp(0)], later)?;
    assert_eq!(None, consumer.position(&tp(0))?);
    consumer.seek(&tp(0), 3)?;

    let (_, fetch) = fetch_request(&mut consumer, later)?;
    assert_eq!(vec![(0, 3)], fetched_offsets(&fetch));

    consumer.revocation_complete(later);
    assert_eq!(BTreeSet::from([tp(0)]), consumer.assignment());
    Ok(())
}

/// With auto-commit on, a cooperative rebalance that moves a partition away raises the
/// revocation before the new assignment, also while the revocation waits for its commit, as
/// Kafka calls `onPartitionsRevoked` before `onPartitionsAssigned`.
#[test]
fn cooperative_revocation_comes_before_the_assignment_with_auto_commit() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.assignors = vec![Assignor::CooperativeSticky];
    config.enable_auto_commit = true;
    let mut consumer = consuming(config, &[0, 1], now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(0, vec![records(0, 2)?], 100),
            partition_data(1, vec![records(0, 2)?], 100),
        ],
    )?;

    consumer.enforce_rebalance(None)?;
    let commit = join_group(&mut consumer, now, 2, &[0])?
        .ok_or_else(|| Error::Message("no OffsetCommit request".into()))?;
    _ = body::<crate::OffsetCommitRequest>(&commit)?;
    assert!(events(&mut consumer).is_empty());
    // No record comes before the assignment reaches the application.
    assert!(consumer.poll(now)?.is_empty());

    consumer.on_response(
        commit.id,
        Ok(commit_response(&[
            (0, ErrorCode::None),
            (1, ErrorCode::None),
        ])),
        now,
    );
    assert_matches!(
        events(&mut consumer).as_slice(),
        [
            ConsumerEvent::PartitionsRevoked(revoked),
            ConsumerEvent::PartitionsAssigned { assignment, .. },
        ] if *revoked == BTreeSet::from([tp(1)]) && *assignment == BTreeSet::from([tp(0)])
    );
    assert_eq!(vec![0, 1], offsets(&consumer.poll(now)?));
    Ok(())
}

/// A static member that the broker fences during the auto-commit before a revocation fails
/// every later poll, as Kafka remembers the fencing of that asynchronous commit.
#[test]
fn fencing_of_the_revocation_commit_is_remembered() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.group_instance_id = Some("instance-1".into());
    config.enable_auto_commit = true;
    let mut consumer = consuming(config, &[0], now)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    let commit = next_after_heartbeats(&mut consumer, now)?;
    _ = body::<crate::OffsetCommitRequest>(&commit)?;
    consumer.on_response(
        commit.id,
        Ok(commit_response(&[(0, ErrorCode::FencedInstanceId)])),
        now,
    );
    _ = events(&mut consumer);

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::FencedInstanceId))
    );
    assert_matches!(
        consumer.commit_async(None, now),
        Err(Error::Consumer(ConsumerError::FencedInstanceId))
    );
    Ok(())
}

/// A lookup of committed offsets and a commit that wait for the coordinator fail at once when
/// the coordinator lookup fails for good, as Kafka's `committed` and `commitSync` throw the
/// error of `ensureCoordinatorReady`.
#[test]
fn fatal_coordinator_lookup_ends_the_waiting_offset_operations() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.assign([tp(0)], now)?;
    let lookup = consumer.committed([tp(0)], None, now)?;
    let commit = consumer.commit_sync(
        Some(BTreeMap::from([(tp(0), OffsetAndMetadata::new(1))])),
        None,
        now,
    )?;

    let request = loop {
        let request = next_request(&mut consumer, now)?;
        if matches!(request.body, Body::FindCoordinatorRequest(_)) {
            break request;
        }
    };
    consumer.on_response(
        request.id,
        Ok(FindCoordinatorResponse::default()
            .coordinators(Some(vec![
                FoundCoordinator::default()
                    .key(GROUP_ID.into())
                    .error_code(ErrorCode::GroupAuthorizationFailed.into()),
            ]))
            .into()),
        now,
    );

    let events = events(&mut consumer);
    let denied = |error: Option<&Error>| {
        matches!(
            error,
            Some(Error::Member(
                crate::consumer::member::MemberError::Response {
                    api: "FindCoordinator",
                    error: ErrorCode::GroupAuthorizationFailed,
                }
            ))
        )
    };
    assert!(
        events.iter().any(|event| matches!(
            event,
            ConsumerEvent::Committed { handle, result } if *handle == lookup && denied(result.as_ref().err())
        )),
        "{events:?}"
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            ConsumerEvent::CommitCompleted { handle, result, .. } if *handle == commit && denied(result.as_ref().err())
        )),
        "{events:?}"
    );
    Ok(())
}

/// A lookup that the application starts after the member failed for good to find its
/// coordinator fails with the same error, as Kafka's `committed` throws it on each call, until
/// the member finds a coordinator.
#[test]
fn lookup_after_a_fatal_coordinator_lookup_fails_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    _ = consumer.committed([tp(0)], None, now)?;
    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(
        request.id,
        Ok(FindCoordinatorResponse::default()
            .coordinators(Some(vec![
                FoundCoordinator::default()
                    .key(GROUP_ID.into())
                    .error_code(ErrorCode::GroupAuthorizationFailed.into()),
            ]))
            .into()),
        now,
    );
    _ = events(&mut consumer);

    let lookup = consumer.committed([tp(0)], None, now)?;
    _ = consumer.next_request(now);

    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed {
            handle,
            result: Err(Error::Member(crate::consumer::member::MemberError::Response {
                api: "FindCoordinator",
                error: ErrorCode::GroupAuthorizationFailed,
            })),
        }] if *handle == lookup
    );
    Ok(())
}

/// A subscription after the member left without the acknowledgement of its unsubscribe's
/// revocation starts afresh: a partition that the group assigns again starts from its
/// committed offset, not from the position that the consumer had before.
#[test]
fn subscription_after_an_abandoned_unsubscribe_revocation_starts_afresh() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.close_timeout = Duration::from_secs(1);
    let mut consumer = consuming(config, &[0], now)?;
    consumer.seek(&tp(0), 7)?;

    consumer.unsubscribe(now)?;
    _ = events(&mut consumer);

    let later = now + Duration::from_secs(1);
    _ = body::<crate::LeaveGroupRequest>(&next_after_heartbeats(&mut consumer, later)?)?;

    consumer.subscribe([TOPIC.to_owned()], later)?;
    _ = consumer.poll(later)?;
    let request = join_group(&mut consumer, later, 2, &[0])?
        .ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    answer_committed(&mut consumer, &request, later, &[(0, 5)])?;

    let (_, fetch) = fetch_request(&mut consumer, later)?;
    assert_eq!(vec![(0, 5)], fetched_offsets(&fetch));
    Ok(())
}
