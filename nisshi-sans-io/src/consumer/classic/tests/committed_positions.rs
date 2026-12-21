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

//! How the consumer starts from the committed offsets of its group: Kafka's
//! `ConsumerCoordinatorTest` and `KafkaConsumerTest`.

use super::*;

/// Returns a consumer in the group with `partitions` of [`TOPIC`], and its OffsetFetch request.
fn awaiting_committed(partitions: &[i32]) -> Result<(ClassicConsumer, OutboundRequest), Error> {
    let now = Instant::now();
    let (consumer, request) = joined(grouped(), partitions, now)?;
    let request = request.ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    Ok((consumer, request))
}

/// Kafka's [`testRefreshOffset`] and [`testResetToCommittedOffset`]: a partition starts at its
/// committed offset, which the consumer asks the coordinator for, with stable offsets only.
///
/// [`testRefreshOffset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3081-L3093
/// [`testResetToCommittedOffset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L948-L969
#[test]
fn position_starts_at_the_committed_offset() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0, 1])?;

    assert_matches!(request.destination, Destination::Coordinator(_));
    let fetch = body::<OffsetFetchRequest>(&request)?;
    assert_eq!(Some(true), fetch.require_stable);
    assert_eq!(Some(GROUP_ID.to_owned()), fetch.group_id);
    assert_matches!(
        fetch.groups.as_deref(),
        Some([group]) if group.group_id == GROUP_ID
            && group.topics.as_deref().is_some_and(|topics| {
                topics.len() == 1 && topics[0].partition_indexes == Some(vec![0, 1])
            })
    );

    answer_committed(&mut consumer, &request, now, &[(0, 100), (1, 200)])?;

    assert_eq!(Some(100), consumer.position(&tp(0))?);
    assert_eq!(Some(200), consumer.position(&tp(1))?);
    Ok(())
}

/// An OffsetFetch response of a version before 8 holds the offsets at its top level.
#[test]
fn committed_offsets_of_an_old_response_are_read() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;

    consumer.on_response(
        request.id,
        Ok(OffsetFetchResponse::default()
            .error_code(Some(0))
            .topics(Some(vec![
                crate::offset_fetch_response::OffsetFetchResponseTopic::default()
                    .name(TOPIC.into())
                    .partitions(Some(vec![
                        crate::offset_fetch_response::OffsetFetchResponsePartition::default()
                            .partition_index(0)
                            .committed_offset(42)
                            .committed_leader_epoch(Some(3)),
                    ])),
            ]))
            .into()),
        now,
    );

    assert_eq!(Some(42), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testRefreshOffsetWithNoFetchableOffsets`] and [`testNoCommittedOffsets`]: a
/// partition without a committed offset resets by `auto.offset.reset`.
///
/// [`testRefreshOffsetWithNoFetchableOffsets`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3220-L3233
/// [`testNoCommittedOffsets`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1093-L1117
#[test]
fn partition_without_a_committed_offset_resets() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0, 1])?;

    // Partition 1 is missing from the response, which Kafka treats as uncommitted too.
    answer_committed(&mut consumer, &request, now, &[(0, -1)])?;
    assert_eq!(None, consumer.position(&tp(0))?);

    let list = next_request(&mut consumer, now)?;
    assert_matches!(
        body::<ListOffsetsRequest>(&list)?.topics.as_deref(),
        Some([topic]) if topic.partitions.as_deref().is_some_and(|partitions| partitions.len() == 2)
    );
    Ok(())
}

/// Kafka's [`testRefreshOffsetWithPendingTransactions`]: `UNSTABLE_OFFSET_COMMIT` makes the
/// consumer ask again after a backoff.
///
/// [`testRefreshOffsetWithPendingTransactions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3168-L3184
#[test]
fn unstable_offsets_are_fetched_again() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;

    consumer.on_response(
        request.id,
        Ok(committed_offsets(
            ErrorCode::None,
            &[(0, ErrorCode::UnstableOffsetCommit, -1)],
        )),
        now,
    );
    assert_eq!(None, consumer.position(&tp(0))?);
    assert!(consumer.poll(now)?.is_empty());

    let later = now + Duration::from_secs(1);
    let request = next_request(&mut consumer, later)?;
    answer_committed(&mut consumer, &request, later, &[(0, 100)])?;
    assert_eq!(Some(100), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testRefreshOffsetUnknownTopicOrPartition`]: `UNKNOWN_TOPIC_OR_PARTITION` for a
/// partition is fatal, and the consumer asks again only after `poll` raised it.
///
/// [`testRefreshOffsetUnknownTopicOrPartition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3186-L3194
#[test]
fn unknown_partition_of_committed_offsets_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;

    consumer.on_response(
        request.id,
        Ok(committed_offsets(
            ErrorCode::None,
            &[(0, ErrorCode::UnknownTopicOrPartition, -1)],
        )),
        now,
    );
    assert_matches!(consumer.next_request(now), None);

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::UnknownTopicOrPartition(partition))) if partition == tp(0)
    );
    _ = body::<OffsetFetchRequest>(&next_request(&mut consumer, now)?)?;
    Ok(())
}

/// Kafka's [`testTopicAuthorizationFailedInOffsetFetch`] and [`testRefreshOffsetsGroupNotAuthorized`]:
/// authorization errors of the topic and of the group are raised.
///
/// [`testTopicAuthorizationFailedInOffsetFetch`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3138-L3151
/// [`testRefreshOffsetsGroupNotAuthorized`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3153-L3166
#[test]
fn authorization_errors_of_committed_offsets_are_raised() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(
            ErrorCode::None,
            &[(0, ErrorCode::TopicAuthorizationFailed, -1)],
        )),
        now,
    );
    assert_matches!(
        consumer.position(&tp(0)),
        Err(Error::Consumer(ConsumerError::TopicAuthorization(topics)))
            if topics == BTreeSet::from([TOPIC.to_owned()])
    );

    let (mut consumer, request) = awaiting_committed(&[0])?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::GroupAuthorizationFailed, &[])),
        now,
    );
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::Response {
            api: "OffsetFetch",
            error: ErrorCode::GroupAuthorizationFailed,
        }))
    );
    Ok(())
}

/// Kafka raises an error of a partition, or of the group, that it does not expect.
#[test]
fn unexpected_errors_of_committed_offsets_are_raised() -> Result<(), Error> {
    let now = Instant::now();

    let (mut consumer, request) = awaiting_committed(&[0])?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(
            ErrorCode::None,
            &[(0, ErrorCode::InvalidRequest, -1)],
        )),
        now,
    );
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::PartitionResponse {
            api: "OffsetFetch",
            partition,
            error: ErrorCode::InvalidRequest,
        })) if partition == tp(0)
    );

    let (mut consumer, request) = awaiting_committed(&[0])?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::InvalidRequest, &[])),
        now,
    );
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::Response {
            api: "OffsetFetch",
            error: ErrorCode::InvalidRequest,
        }))
    );
    Ok(())
}

/// `NOT_COORDINATOR` makes the member look up the coordinator again, and the consumer asks it
/// for the offsets after the backoff, as does a retriable error of the group.
#[test]
fn coordinator_errors_of_committed_offsets_retry() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::NotCoordinator, &[])),
        now,
    );
    assert_matches!(
        consumer.member().and_then(ClassicGroupMember::coordinator),
        None
    );

    let later = now + Duration::from_secs(1);
    let request = next_request(&mut consumer, later)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), later);

    let request = next_request(&mut consumer, later)?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::CoordinatorLoadInProgress, &[])),
        later,
    );
    assert!(consumer.poll(later)?.is_empty());

    let request = next_request(&mut consumer, later + Duration::from_secs(1))?;
    answer_committed(&mut consumer, &request, later, &[(0, 7)])?;
    assert_eq!(Some(7), consumer.position(&tp(0))?);
    Ok(())
}

/// A failed OffsetFetch request makes the member look up the coordinator again.
#[test]
fn failed_lookup_of_committed_offsets_finds_the_coordinator_again() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;

    consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);

    assert_matches!(
        consumer.member().and_then(ClassicGroupMember::coordinator),
        None
    );
    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);

    // The consumer asks again only after the backoff.
    assert_matches!(consumer.next_request(now), None);
    _ = body::<OffsetFetchRequest>(&next_request(
        &mut consumer,
        now + Duration::from_millis(200),
    )?)?;
    Ok(())
}

/// The consumer fails an OffsetFetch request to a coordinator that the member has lost, and
/// asks the next coordinator.
#[test]
fn lookup_of_committed_offsets_moves_with_the_coordinator() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, _) = awaiting_committed(&[0])?;

    let heartbeat_at = now + Duration::from_secs(4);
    let heartbeat = next_request(&mut consumer, heartbeat_at)?;
    _ = body::<crate::HeartbeatRequest>(&heartbeat)?;
    consumer.on_response(
        heartbeat.id,
        Ok(crate::HeartbeatResponse::default()
            .error_code(ErrorCode::NotCoordinator.into())
            .into()),
        heartbeat_at,
    );

    let request = next_request(&mut consumer, heartbeat_at)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), heartbeat_at);

    // The member sends a heartbeat to the new coordinator first.
    let retry_at = heartbeat_at + Duration::from_millis(200);
    let heartbeat = next_request(&mut consumer, retry_at)?;
    _ = body::<crate::HeartbeatRequest>(&heartbeat)?;

    _ = body::<OffsetFetchRequest>(&next_request(&mut consumer, retry_at)?)?;
    Ok(())
}

/// An OffsetFetch response of a version before 8 holds the error of the group at its top
/// level.
#[test]
fn group_error_of_an_old_response_is_read() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;

    consumer.on_response(
        request.id,
        Ok(OffsetFetchResponse::default()
            .error_code(Some(ErrorCode::GroupAuthorizationFailed.into()))
            .into()),
        now,
    );

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::Response {
            error: ErrorCode::GroupAuthorizationFailed,
            ..
        }))
    );
    Ok(())
}

/// Kafka's [`testNoCoordinatorDiscoveryIfPartitionAwaitingReset`] and
/// [`verifyNoCoordinatorLookupForManualAssignmentWithSeek`]: a consumer with a group that seeks
/// every partition it assigned itself never looks up the coordinator.
///
/// [`testNoCoordinatorDiscoveryIfPartitionAwaitingReset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3249-L3262
/// [`verifyNoCoordinatorLookupForManualAssignmentWithSeek`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L793-L814
#[test]
fn seeking_consumer_does_not_look_up_the_coordinator() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek_to_beginning([tp(0)])?;
    _ = consumer.poll(now)?;

    answer_metadata(&mut consumer, now, &[(TOPIC, 4)])?;
    _ = body::<ListOffsetsRequest>(&next_request(&mut consumer, now)?)?;
    assert_matches!(consumer.next_request(now), None);
    Ok(())
}

/// A consumer that assigned itself a partition of a group looks up the coordinator for the
/// committed offset, and asks it as a member of no generation.
#[test]
fn manual_assignment_looks_up_the_committed_offset() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.assign([tp(0)], now)?;

    let request = next_request(&mut consumer, now)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    consumer.on_response(request.id, Ok(found_coordinator()), now);
    answer_metadata(&mut consumer, now, &[(TOPIC, 4)])?;

    let request = next_request(&mut consumer, now)?;
    answer_committed(&mut consumer, &request, now, &[(0, 9)])?;
    assert_eq!(Some(9), consumer.position(&tp(0))?);
    Ok(())
}

/// The consumer drops committed offsets that it looked up in an earlier generation, and looks
/// them up again.
#[test]
fn committed_offsets_of_an_earlier_generation_are_dropped() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = awaiting_committed(&[0])?;

    // The member rejoins, and joins generation 2 before the response.
    consumer.enforce_rebalance(None)?;
    _ = consumer.poll(now)?;
    assert_matches!(join_group(&mut consumer, now, 2, &[0])?, None);
    consumer.revocation_complete(now);
    assert_matches!(join_group(&mut consumer, now, 2, &[0])?, None);
    assert_eq!(
        Some(2),
        consumer
            .member()
            .map(|member| member.generation().generation_id)
    );

    answer_committed(&mut consumer, &request, now, &[(0, 100)])?;
    assert_eq!(None, consumer.position(&tp(0))?);

    let request = next_request(&mut consumer, now)?;
    answer_committed(&mut consumer, &request, now, &[(0, 200)])?;
    assert_eq!(Some(200), consumer.position(&tp(0))?);
    Ok(())
}

/// An OffsetFetch response with results by group, but none for the consumer's group, fails the
/// lookup instead of reading as a group without committed offsets, which would reset the
/// position.
#[test]
fn response_without_the_group_fails_the_lookup() -> Result<(), Error> {
    let now = Instant::now();

    for groups in [
        vec![
            OffsetFetchResponseGroup::default()
                .group_id("another-group".into())
                .topics(Some(Vec::new())),
        ],
        Vec::new(),
    ] {
        let (mut consumer, request) = awaiting_committed(&[0])?;
        consumer.on_response(
            request.id,
            Ok(OffsetFetchResponse::default()
                .groups(Some(groups.clone()))
                .into()),
            now,
        );

        assert_matches!(
            consumer.poll(now),
            Err(Error::Consumer(ConsumerError::GroupMissingFromResponse(group))) if group == GROUP_ID
        );
        assert!(
            std::iter::from_fn(|| consumer.next_request(now))
                .all(|request| body::<ListOffsetsRequest>(&request).is_err())
        );

        // A lookup for the application fails the same way.
        let lookup = consumer.committed([tp(0)], None, now)?;
        let request = next_request(&mut consumer, now)?;
        consumer.on_response(
            request.id,
            Ok(OffsetFetchResponse::default().groups(Some(groups)).into()),
            now,
        );
        assert_matches!(
            events(&mut consumer).as_slice(),
            [ConsumerEvent::Committed {
                handle,
                result: Err(Error::Consumer(ConsumerError::GroupMissingFromResponse(_))),
            }] if *handle == lookup
        );
    }
    Ok(())
}
