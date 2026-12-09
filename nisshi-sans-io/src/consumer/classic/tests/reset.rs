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

//! How the consumer resets a position with a ListOffsets request: Kafka's `OffsetFetcherTest`.

use super::*;

/// Returns the next request of `consumer`, a ListOffsets request, with the timestamp of each
/// partition in it.
fn list_request(
    consumer: &mut ClassicConsumer,
    now: Instant,
) -> Result<(OutboundRequest, Vec<(i32, i64)>), Error> {
    let request = next_request(consumer, now)?;
    let list = body::<ListOffsetsRequest>(&request)?;
    let timestamps = list
        .topics
        .as_deref()
        .unwrap_or_default()
        .iter()
        .flat_map(|topic| topic.partitions.as_deref().unwrap_or_default())
        .map(|partition| (partition.partition_index, partition.timestamp))
        .collect();
    Ok((request, timestamps))
}

/// Kafka's [`testUpdateFetchPositionResetToDefaultOffset`], [`testUpdateFetchPositionResetToLatestOffset`]
/// and [`testResetUsingAutoResetPolicy`]: a consumer without a committed offset resets by
/// `auto.offset.reset`, with timestamp -1 for `latest`.
///
/// [`testUpdateFetchPositionResetToDefaultOffset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L158-L171
/// [`testUpdateFetchPositionResetToLatestOffset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L173-L188
/// [`testResetUsingAutoResetPolicy`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L971-L994
#[test]
fn position_resets_to_latest_by_default() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;
    assert_eq!(None, consumer.position(&tp(0))?);

    let (request, timestamps) = list_request(&mut consumer, now)?;
    assert_eq!(vec![(0, -1)], timestamps);
    let list = body::<ListOffsetsRequest>(&request)?;
    assert_eq!(-1, list.replica_id);
    assert_eq!(Some(0), list.isolation_level);
    assert_matches!(
        list.topics.as_deref(),
        Some([topic]) if topic.partitions.as_deref().is_some_and(|partitions| {
            partitions.iter().all(|partition| partition.current_leader_epoch == Some(LEADER_EPOCH))
        })
    );

    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 5)])),
        now,
    );
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testUpdateFetchPositionResetToEarliestOffset`] and [`testListOffsetSendsReadCommitted`]:
/// `earliest` resets with timestamp -2, and the request carries the isolation level.
///
/// [`testUpdateFetchPositionResetToEarliestOffset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L285-L299
/// [`testListOffsetSendsReadCommitted`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L235-L238
#[test]
fn position_resets_to_earliest() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        auto_offset_reset: Some(OffsetResetStrategy::Earliest),
        isolation_level: IsolationLevel::ReadCommitted,
        ..manual()
    };
    let mut consumer = assigned(config, &[0], now)?;

    let (request, timestamps) = list_request(&mut consumer, now)?;
    assert_eq!(vec![(0, -2)], timestamps);
    assert_eq!(
        Some(1),
        body::<ListOffsetsRequest>(&request)?.isolation_level
    );

    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 0)])),
        now,
    );
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testFetchOffsetErrors`]: a retriable error of a reset retries after the backoff,
/// with fresh metadata.
///
/// [`testFetchOffsetErrors`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L193-L228
#[test]
fn retriable_reset_error_retries_after_the_backoff() -> Result<(), Error> {
    let mut now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    for error in [ErrorCode::OffsetNotAvailable, ErrorCode::LeaderNotAvailable] {
        let (request, _) = list_request(&mut consumer, now)?;
        consumer.on_response(request.id, Ok(listed_offsets(&[(0, error, -1)])), now);
        assert_eq!(None, consumer.position(&tp(0))?);

        // The retry waits for the backoff.
        assert_matches!(consumer.next_request(now), None);
        now += Duration::from_millis(100);
        answer_metadata(&mut consumer, now, &[(TOPIC, 4)])?;
    }

    let (request, _) = list_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 5)])),
        now,
    );
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testUpdateFetchPositionDisconnect`]: a failed reset retries after the backoff.
///
/// [`testUpdateFetchPositionDisconnect`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L378-L412
#[test]
fn failed_reset_retries_after_the_backoff() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    let (request, _) = list_request(&mut consumer, now)?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);
    assert_matches!(consumer.next_request(now), None);

    let later = now + Duration::from_millis(100);
    answer_metadata(&mut consumer, later, &[(TOPIC, 4)])?;
    let (request, _) = list_request(&mut consumer, later)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 5)])),
        later,
    );
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka sends one reset of a partition at a time, and retries a reset without a response
/// after the request timeout. A response without an offset leaves the reset waiting too.
#[test]
fn reset_without_an_offset_waits_for_the_request_timeout() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    let (request, _) = list_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, -1)])),
        now,
    );
    assert_matches!(consumer.next_request(now + Duration::from_secs(29)), None);

    let (request, _) = list_request(&mut consumer, now + Duration::from_secs(30))?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(
            0,
            ErrorCode::UnsupportedForMessageFormat,
            -1,
        )])),
        now,
    );
    assert_eq!(None, consumer.position(&tp(0))?);
    assert_matches!(consumer.next_request(now + Duration::from_secs(59)), None);
    Ok(())
}

/// Kafka's [`testSeekWithInFlightReset`]: a seek while a reset is in flight wins over the
/// reset.
///
/// [`testSeekWithInFlightReset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L438-L460
#[test]
fn seek_wins_over_a_reset_in_flight() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    let (request, _) = list_request(&mut consumer, now)?;
    consumer.seek(&tp(0), 237)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 5)])),
        now,
    );

    assert_eq!(Some(237), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testEarlierOffsetResetArrivesLate`] and [`testChangeResetWithInFlightReset`]: the
/// consumer ignores a reset that another reset has replaced, and sends the new one.
///
/// [`testEarlierOffsetResetArrivesLate`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L486-L518
/// [`testChangeResetWithInFlightReset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L520-L543
#[test]
fn replaced_reset_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 3, now)?;

    consumer.seek_to_beginning([tp(0)])?;
    let (request, timestamps) = list_request(&mut consumer, now)?;
    assert_eq!(vec![(0, -2)], timestamps);

    consumer.seek_to_end([tp(0)])?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 0)])),
        now,
    );
    assert_eq!(None, consumer.position(&tp(0))?);

    let (request, timestamps) = list_request(&mut consumer, now)?;
    assert_eq!(vec![(0, -1)], timestamps);
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 10)])),
        now,
    );
    assert_eq!(Some(10), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testResetOffsetsAuthorizationFailure`]: an authorization error of a reset is
/// raised once, and the reset retries after the backoff.
///
/// [`testResetOffsetsAuthorizationFailure`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L568-L604
#[test]
fn reset_authorization_error_is_raised_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    let (request, _) = list_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(
            0,
            ErrorCode::TopicAuthorizationFailed,
            -1,
        )])),
        now,
    );

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::TopicAuthorization(topics)))
            if topics == BTreeSet::from([TOPIC.to_owned()])
    );
    assert!(consumer.poll(now)?.is_empty());
    assert_matches!(consumer.next_request(now), None);

    let later = now + Duration::from_millis(100);
    answer_metadata(&mut consumer, later, &[(TOPIC, 4)])?;
    let (request, _) = list_request(&mut consumer, later)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 5)])),
        later,
    );
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testMissingOffsetNoResetPolicy`]: without a committed offset and without a reset
/// policy, `poll` raises an error for the partition.
///
/// [`testMissingOffsetNoResetPolicy`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L917-L946
#[test]
fn missing_offset_without_a_reset_policy_is_raised() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        auto_offset_reset: None,
        ..manual()
    };
    let mut consumer = assigned(config, &[0], now)?;
    assert_matches!(consumer.next_request(now), None);

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::NoOffsetForPartition(partitions)))
            if partitions == BTreeSet::from([tp(0)])
    );
    // The consumer looks for a position again at its next step, and fails again.
    assert_matches!(consumer.next_request(now), None);
    assert_matches!(
        consumer.position(&tp(0)),
        Err(Error::Consumer(ConsumerError::NoOffsetForPartition(_)))
    );

    consumer.seek(&tp(0), 2)?;
    assert!(consumer.poll(now)?.is_empty());
    Ok(())
}

/// Kafka's [`testUpdateFetchPositionOfPausedPartitionsRequiringOffsetReset`]: the consumer
/// resets a paused partition too.
///
/// [`testUpdateFetchPositionOfPausedPartitionsRequiringOffsetReset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/OffsetFetcherTest.java#L635-L651
#[test]
fn paused_partition_is_reset() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;
    consumer.pause([tp(0)])?;

    let (request, _) = list_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 10)])),
        now,
    );

    assert_eq!(Some(10), consumer.position(&tp(0))?);
    assert_matches!(consumer.next_request(now), None);
    Ok(())
}
