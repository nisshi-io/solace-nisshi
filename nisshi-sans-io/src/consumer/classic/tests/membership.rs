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

/// Returns a consumer of `config` in the group with `partitions` of [`TOPIC`], each at its
/// committed offset 0.
fn consuming(config: ConsumerConfig, partitions: &[i32]) -> Result<ClassicConsumer, Error> {
    let now = Instant::now();
    let (mut consumer, request) = joined(config, partitions, now)?;
    let request = request.ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    answer_committed(
        &mut consumer,
        &request,
        now,
        &partitions
            .iter()
            .map(|index| (*index, 0))
            .collect::<Vec<_>>(),
    )?;
    Ok(consumer)
}

/// Kafka's [`testFetchDuringEagerRebalance`] and [`testInflightFetchOnPendingPartitions`]: the
/// consumer returns no records of a fetch that completes after an eager rebalance revoked its
/// partition, and keeps the position until the application acknowledges the revocation.
///
/// [`testFetchDuringEagerRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1335-L1357
/// [`testInflightFetchOnPendingPartitions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L279-L292
#[test]
fn fetch_that_completes_after_a_revocation_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(grouped(), &[0])?;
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

    consumer.revocation_complete();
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
    let mut consumer = consuming(config, &[0, 1])?;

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

    consumer.revocation_complete();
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
    let mut consumer = consuming(grouped(), &[0])?;

    consumer.unsubscribe(now)?;
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    assert!(consumer.subscription().is_empty());

    consumer.revocation_complete();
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
    let mut consumer = consuming(grouped(), &[0])?;

    consumer.close(now);
    consumer.close(now);
    assert_matches!(
        events(&mut consumer).as_slice(),
        [ConsumerEvent::PartitionsRevoked(_)]
    );
    consumer.revocation_complete();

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
