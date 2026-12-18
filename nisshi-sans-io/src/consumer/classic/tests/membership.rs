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
    consumer.on_response(request.id, Ok(coordinator_lookup_denied()), now);

    assert!(is_group_authorization_failure(&consumer.poll(now)));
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
    consumer.on_response(request.id, Ok(leading(1)?), now);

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

/// The consumer owns partitions 0 and 1, and seeks partition 0 to 57. The rebalance timeout
/// passes before the application acknowledges the revocation, so the member joins without it,
/// and gets only partition 1. A commit then sends only partition 1's offset 22, and not 57,
/// which would overwrite the progress of partition 0's new owner.
#[test]
fn commit_after_a_timed_out_revocation_leaves_out_the_revoked_partition() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.max_poll_interval = Duration::from_secs(1);
    let mut consumer = consuming(config, &[0, 1], now)?;
    consumer.seek(&tp(0), 57)?;

    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    _ = settle(&mut consumer, now);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );

    let later = now + Duration::from_secs(1);
    _ = consumer.poll(later)?;
    let request = join_group(&mut consumer, later, 2, &[1])?
        .ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    answer_committed(&mut consumer, &request, later, &[(1, 22)])?;
    assert_eq!(BTreeSet::from([tp(1)]), consumer.assignment());
    assert_matches!(
        consumer.position(&tp(0)),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );

    _ = consumer.commit_sync(None, None, later)?;
    let (_, offsets) = commit_request(&mut consumer, later)?;
    assert_eq!(vec![(1, 22)], offsets);
    Ok(())
}

/// The consumer owns partitions 0 and 1, seeks partition 0 to 57, and unsubscribes. The close
/// timeout passes before the application acknowledges the revocation, so the member leaves
/// without it, and the consumer forgets both partitions. After the consumer subscribes again
/// and gets only partition 1, a commit sends only partition 1's offset 22.
#[test]
fn commit_after_an_abandoned_unsubscribe_leaves_out_the_revoked_partition() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.close_timeout = Duration::from_secs(1);
    let mut consumer = consuming(config, &[0, 1], now)?;
    consumer.seek(&tp(0), 57)?;

    consumer.unsubscribe(now)?;
    _ = events(&mut consumer);
    let later = now + Duration::from_secs(1);
    _ = body::<crate::LeaveGroupRequest>(&next_after_heartbeats(&mut consumer, later)?)?;

    consumer.subscribe([TOPIC.to_owned()], later)?;
    assert_matches!(
        consumer.position(&tp(0)),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    _ = consumer.poll(later)?;
    let request = join_group(&mut consumer, later, 2, &[1])?
        .ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    answer_committed(&mut consumer, &request, later, &[(1, 22)])?;
    assert_matches!(
        consumer.position(&tp(0)),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );

    _ = consumer.commit_sync(None, None, later)?;
    let (_, offsets) = commit_request(&mut consumer, later)?;
    assert_eq!(vec![(1, 22)], offsets);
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
    consumer.on_response(request.id, Ok(coordinator_lookup_denied()), now);

    assert_lookup_and_commit_denied(&events(&mut consumer), lookup, commit);
    Ok(())
}

/// A failed coordinator lookup fails the offset lookup that waits for it, and only that one:
/// an offset lookup that the application starts afterwards waits for the member's next
/// coordinator lookup, and succeeds once access returns, as Kafka forgets a coordinator lookup
/// that failed with an error in its response.
#[test]
fn offset_lookup_after_a_failed_coordinator_lookup_waits_for_the_next_one() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    let first = consumer.committed([tp(0)], None, now)?;
    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(coordinator_lookup_denied()), now);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed { handle, result }]
            if *handle == first && is_group_authorization_failure(result)
    );

    let later = now + Duration::from_secs(1);
    let second = consumer.committed([tp(0)], None, later)?;
    let requests = settle(&mut consumer, later);
    assert!(events(&mut consumer).is_empty());
    let request = requests
        .iter()
        .find(|request| matches!(request.body, Body::FindCoordinatorRequest(_)))
        .ok_or_else(|| Error::Message("no FindCoordinator request".into()))?;
    consumer.on_response(request.id, Ok(found_coordinator()), later);

    let request = next_request(&mut consumer, later)?;
    answer_committed(&mut consumer, &request, later, &[(0, 5)])?;
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::Committed { handle, result: Ok(_) }] if *handle == second
    );
    Ok(())
}

/// An offset lookup and a commit start at 0 s, and two more at 1 s, with no poll between them.
/// GROUP_AUTHORIZATION_FAILED denies the coordinator lookup that each pair waits for, and each
/// of the four ends with that error, as Kafka throws the error of each lookup to the calls that
/// wait for it. The member raises its fatal error out of `poll` only once.
#[test]
fn second_failed_coordinator_lookup_fails_the_operations_that_wait_for_it() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.assign([tp(0)], now)?;

    for at in [now, now + Duration::from_secs(1)] {
        let lookup = consumer.committed([tp(0)], None, at)?;
        let commit = consumer.commit_sync(
            Some(BTreeMap::from([(tp(0), OffsetAndMetadata::new(1))])),
            None,
            at,
        )?;
        let request = settle(&mut consumer, at)
            .into_iter()
            .find(|request| matches!(request.body, Body::FindCoordinatorRequest(_)))
            .ok_or_else(|| Error::Message("no FindCoordinator request".into()))?;
        consumer.on_response(request.id, Ok(coordinator_lookup_denied()), at);
        assert_lookup_and_commit_denied(&events(&mut consumer), lookup, commit);
    }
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

/// A revocation commit that ends while an earlier commit has not still holds the events after
/// it, and the records of the new assignment, until the consumer reports both commits in their
/// order.
#[test]
fn revocation_commit_that_ends_first_still_holds_the_assignment() -> Result<(), Error> {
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

    _ = consumer.commit_async(None, now)?;
    let (earlier, _) = commit_request(&mut consumer, now)?;

    consumer.enforce_rebalance(None)?;
    let revocation = join_group(&mut consumer, now, 2, &[0])?
        .ok_or_else(|| Error::Message("no OffsetCommit request".into()))?;
    _ = body::<crate::OffsetCommitRequest>(&revocation)?;
    consumer.on_response(
        revocation.id,
        Ok(commit_response(&[
            (0, ErrorCode::None),
            (1, ErrorCode::None),
        ])),
        now,
    );

    assert!(events(&mut consumer).is_empty());
    assert!(consumer.poll(now)?.is_empty());

    consumer.on_response(
        earlier.id,
        Ok(commit_response(&[
            (0, ErrorCode::None),
            (1, ErrorCode::None),
        ])),
        now,
    );
    assert_matches!(
        events(&mut consumer).as_slice(),
        [
            ConsumerEvent::CommitCompleted { .. },
            ConsumerEvent::PartitionsRevoked(_),
            ConsumerEvent::PartitionsAssigned { .. },
        ]
    );
    assert_eq!(vec![0, 1], offsets(&consumer.poll(now)?));
    Ok(())
}

/// A member event that comes while a revocation commit waits behind an earlier commit, here
/// the loss of the partitions after a heartbeat answered `ILLEGAL_GENERATION`, also waits, so
/// that the application sees the revocation and assignment before the loss, in the member's
/// order. The consumer reports a commit only after every earlier commit, so a revocation
/// commit whose response comes first still waits for the earlier one.
#[test]
fn member_event_waits_for_a_revocation_commit_behind_an_earlier_commit() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.assignors = vec![Assignor::CooperativeSticky];
    // Auto-commit commits before the revocation, and holds the revocation's events until then.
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

    // The earlier commit, still in flight when the revocation commit's response comes.
    _ = consumer.commit_async(None, now)?;
    let (earlier, _) = commit_request(&mut consumer, now)?;

    consumer.enforce_rebalance(None)?;
    let revocation = join_group(&mut consumer, now, 2, &[0])?
        .ok_or_else(|| Error::Message("no OffsetCommit request".into()))?;
    consumer.on_response(
        revocation.id,
        Ok(commit_response(&[
            (0, ErrorCode::None),
            (1, ErrorCode::None),
        ])),
        now,
    );

    let due = now + Duration::from_secs(3);
    let heartbeat = std::iter::from_fn(|| consumer.next_request(due))
        .find(|request| matches!(request.body, Body::HeartbeatRequest(_)))
        .ok_or_else(|| Error::Message("no Heartbeat request".into()))?;
    consumer.on_response(
        heartbeat.id,
        Ok(crate::HeartbeatResponse::default()
            .error_code(i16::from(ErrorCode::IllegalGeneration))
            .into()),
        due,
    );
    _ = consumer.poll(due)?;
    // The member's next join raises the loss, which waits behind the revocation commit.
    _ = std::iter::from_fn(|| consumer.next_request(due)).count();
    assert!(events(&mut consumer).is_empty());

    consumer.on_response(
        earlier.id,
        Ok(commit_response(&[
            (0, ErrorCode::None),
            (1, ErrorCode::None),
        ])),
        due,
    );
    assert_matches!(
        events(&mut consumer).as_slice(),
        [
            ConsumerEvent::CommitCompleted { .. },
            ConsumerEvent::PartitionsRevoked(_),
            ConsumerEvent::PartitionsAssigned { .. },
            ConsumerEvent::PartitionsLost(_),
        ]
    );
    Ok(())
}

/// When the response to the Metadata request of an election that the member left arrives
/// after the next election assigned, the consumer and the member keep the newer metadata: the
/// topic keeps its 4 partitions instead of 2, so the leader neither revokes nor rejoins.
#[test]
fn late_metadata_of_an_earlier_election_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;

    let request = next_request(&mut consumer, now)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);
    let join = next_request(&mut consumer, now)?;
    consumer.on_response(join.id, Ok(leading(1)?), now);
    let first = next_request(&mut consumer, now)?;
    _ = body::<MetadataRequest>(&first)?;

    // The coordinator forgets the member while its Metadata request is in flight.
    let due = now + Duration::from_secs(3);
    let heartbeat = next_request(&mut consumer, due)?;
    consumer.on_response(
        heartbeat.id,
        Ok(crate::HeartbeatResponse::default()
            .error_code(i16::from(ErrorCode::UnknownMemberId))
            .into()),
        due,
    );
    _ = consumer.poll(due)?;
    let join = next_request(&mut consumer, due)?;
    _ = body::<JoinGroupRequest>(&join)?;
    consumer.on_response(join.id, Ok(leading(2)?), due);
    let second = next_request(&mut consumer, due)?;
    _ = body::<MetadataRequest>(&second)?;
    consumer.on_response(second.id, Ok(metadata(&[(TOPIC, 4)])), due);
    let sync = next_request(&mut consumer, due)?;
    _ = body::<SyncGroupRequest>(&sync)?;
    consumer.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .protocol_type(Some(CONSUMER.into()))
            .assignment(assignment(&[0, 1, 2, 3])?)
            .into()),
        due,
    );
    _ = events(&mut consumer);

    consumer.on_response(first.id, Ok(metadata(&[(TOPIC, 2)])), due);
    _ = consumer.poll(due)?;
    assert!(consumer.metadata.leader(&tp(3)).is_some());
    assert_eq!(
        Some(MemberState::Stable),
        consumer.member().map(ClassicGroupMember::state)
    );
    assert!(
        settle(&mut consumer, due)
            .iter()
            .all(|request| !matches!(request.body, Body::JoinGroupRequest(_)))
    );
    assert!(
        !events(&mut consumer)
            .iter()
            .any(|event| matches!(event, ConsumerEvent::PartitionsRevoked(_)))
    );
    Ok(())
}

/// The JoinGroup request is in flight when the consumer sends its own Metadata request, which
/// is earlier than the election's. When its response, with 2 partitions, arrives after the
/// election assigned from 4, the consumer and the member keep the election's metadata, so the
/// leader neither revokes nor rejoins.
#[test]
fn late_metadata_of_the_consumers_own_request_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;
    let request = next_request(&mut consumer, now)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);

    let requests = settle(&mut consumer, now);
    let join = requests
        .iter()
        .find(|request| matches!(request.body, Body::JoinGroupRequest(_)))
        .ok_or_else(|| Error::Message("no JoinGroup request".into()))?;
    let own = requests
        .iter()
        .find(|request| matches!(request.body, Body::MetadataRequest(_)))
        .ok_or_else(|| Error::Message("no Metadata request of the consumer".into()))?;

    consumer.on_response(join.id, Ok(leading(1)?), now);
    let election = next_request(&mut consumer, now)?;
    _ = body::<MetadataRequest>(&election)?;
    consumer.on_response(election.id, Ok(metadata(&[(TOPIC, 4)])), now);
    let sync = next_request(&mut consumer, now)?;
    _ = body::<SyncGroupRequest>(&sync)?;
    consumer.on_response(
        sync.id,
        Ok(SyncGroupResponse::default()
            .protocol_type(Some(CONSUMER.into()))
            .assignment(assignment(&[0, 1, 2, 3])?)
            .into()),
        now,
    );
    _ = events(&mut consumer);

    consumer.on_response(own.id, Ok(metadata(&[(TOPIC, 2)])), now);
    _ = consumer.poll(now)?;
    assert!(consumer.metadata.leader(&tp(3)).is_some());
    assert!(
        settle(&mut consumer, now)
            .iter()
            .all(|request| !matches!(request.body, Body::JoinGroupRequest(_)))
    );
    assert!(
        !events(&mut consumer)
            .iter()
            .any(|event| matches!(event, ConsumerEvent::PartitionsRevoked(_)))
    );
    Ok(())
}

/// The consumer sends its own Metadata request, and then the election sends one. The response
/// to the election's request arrives at 100 ms, and both responses refuse `bad/name` as
/// invalid. When the response to the consumer's own request arrives at 600 ms, the cache keeps
/// the election's topics, so the consumer neither asks for `bad/name`
/// again at once nor postpones its periodic refresh, still due `metadata.max.age.ms` after the
/// election's response.
#[test]
fn late_metadata_neither_retries_an_invalid_topic_nor_postpones_the_refresh() -> Result<(), Error> {
    let invalid = "bad/name";

    let now = Instant::now();
    let mut config = grouped();
    config.metadata_max_age = Duration::from_secs(1);
    let mut consumer = ClassicConsumer::new(config)?;
    consumer.subscribe([TOPIC.to_owned(), invalid.to_owned()], now)?;
    _ = consumer.poll(now)?;
    let request = next_request(&mut consumer, now)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);

    let requests = settle(&mut consumer, now);
    let join = requests
        .iter()
        .find(|request| matches!(request.body, Body::JoinGroupRequest(_)))
        .ok_or_else(|| Error::Message("no JoinGroup request".into()))?;
    let own = requests
        .iter()
        .find(|request| matches!(request.body, Body::MetadataRequest(_)))
        .ok_or_else(|| Error::Message("no Metadata request of the consumer".into()))?;

    consumer.on_response(join.id, Ok(leading(1)?), now);
    let election = next_request(&mut consumer, now)?;
    _ = body::<MetadataRequest>(&election)?;
    let answered = now + Duration::from_millis(100);
    consumer.on_response(
        election.id,
        Ok(metadata_refusing_invalid(invalid)?),
        answered,
    );
    _ = settle(&mut consumer, answered);

    let late = now + Duration::from_millis(600);
    consumer.on_response(own.id, Ok(metadata_refusing_invalid(invalid)?), late);
    assert!(!asks_for(
        invalid,
        &settle(&mut consumer, late + Duration::from_millis(300))
    )?);

    let refresh = answered + Duration::from_secs(1);
    assert!(asks_for(invalid, &settle(&mut consumer, refresh))?);
    Ok(())
}

/// A cooperative member reports the revocation of partition 1 with the assignment of
/// partition 0. The revocation is the application's to handle, so until it acknowledges it,
/// the consumer keeps partition 1's position, 57, and a commit sends it.
#[test]
fn cooperative_revocation_keeps_its_position_until_acknowledged() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.member.assignors = vec![Assignor::CooperativeSticky];
    let mut consumer = consuming(config, &[0, 1], now)?;
    consumer.seek(&tp(1), 57)?;

    consumer.enforce_rebalance(None)?;
    _ = join_group(&mut consumer, now, 2, &[0])?;
    assert_matches!(
        events(&mut consumer).as_slice(),
        [
            ConsumerEvent::PartitionsRevoked(revoked),
            ConsumerEvent::PartitionsAssigned { .. },
        ] if *revoked == BTreeSet::from([tp(1)])
    );

    assert_eq!(Some(57), consumer.position(&tp(1))?);
    _ = consumer.commit_sync(None, None, now)?;
    let (_, offsets) = commit_request(&mut consumer, now)?;
    assert!(offsets.contains(&(1, 57)));
    Ok(())
}

/// Returns a FindCoordinator response that denies the group with GROUP_AUTHORIZATION_FAILED.
fn coordinator_lookup_denied() -> Body {
    FindCoordinatorResponse::default()
        .coordinators(Some(vec![
            FoundCoordinator::default()
                .key(GROUP_ID.into())
                .error_code(ErrorCode::GroupAuthorizationFailed.into()),
        ]))
        .into()
}

/// Returns whether `result` is the error of a coordinator lookup that
/// [`coordinator_lookup_denied`] answered.
fn is_group_authorization_failure<T>(result: &Result<T, Error>) -> bool {
    matches!(
        result,
        Err(Error::Member(
            crate::consumer::member::MemberError::Response {
                api: "FindCoordinator",
                error: ErrorCode::GroupAuthorizationFailed,
            }
        ))
    )
}

/// Asserts that `events` end the offset lookup `lookup` and the commit `commit` with the error
/// of a denied coordinator lookup.
fn assert_lookup_and_commit_denied(
    events: &[ConsumerEvent],
    lookup: CommittedHandle,
    commit: CommitHandle,
) {
    assert!(
        events.iter().any(|event| matches!(
            event,
            ConsumerEvent::Committed { handle, result }
                if *handle == lookup && is_group_authorization_failure(result)
        )),
        "{events:?}"
    );
    assert!(
        events.iter().any(|event| matches!(
            event,
            ConsumerEvent::CommitCompleted { handle, result, .. }
                if *handle == commit && is_group_authorization_failure(result)
        )),
        "{events:?}"
    );
}

/// Returns a Metadata response that describes `TOPIC` and refuses `invalid` with
/// INVALID_TOPIC_EXCEPTION.
fn metadata_refusing_invalid(invalid: &str) -> Result<Body, Error> {
    let mut response = MetadataResponse::try_from(metadata(&[(TOPIC, 4)]))?;
    response.topics.get_or_insert_default().push(
        MetadataResponseTopic::default()
            .name(Some(invalid.into()))
            .error_code(ErrorCode::InvalidTopicException.into()),
    );
    Ok(response.into())
}

/// Returns whether any Metadata request of `requests` asks for `topic`.
fn asks_for(topic: &str, requests: &[OutboundRequest]) -> Result<bool, Error> {
    Ok(requested_topics(requests)?
        .iter()
        .any(|topics| topics.iter().any(|requested| requested == topic)))
}
