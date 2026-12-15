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

//! How the consumer handles the error of a partition in a fetch response: Kafka's
//! `FetcherTest` and `FetchCollectorTest`.

use super::*;

/// What a consumer did after a fetch error.
struct AfterError {
    /// What the poll after the error returned.
    polled: Result<Vec<ConsumerRecord>, Error>,
    /// Whether the consumer then wanted fresh metadata.
    metadata_requested: bool,
    consumer: ClassicConsumer,
}

/// Answers a fetch of partition 0 at offset 0 with `error`, and polls.
fn poll_after_error(error: ErrorCode, config: ConsumerConfig) -> Result<AfterError, Error> {
    let now = Instant::now();
    let mut consumer = positioned(config, &[0], 0, now)?;
    answer_fetch(&mut consumer, now, vec![partition_error(0, error)])?;

    Ok(AfterError {
        polled: consumer.poll(now),
        metadata_requested: consumer.metadata_update_needed,
        consumer,
    })
}

/// Kafka's [`testHandleFetchResponseError`] and [`testFetchWithMetadataRefreshErrors`]: the
/// consumer drops a fetch with a retriable partition error, keeps its position, and asks for
/// fresh metadata for each error but `UNKNOWN_LEADER_EPOCH` and `UNKNOWN_SERVER_ERROR`.
///
/// [`testHandleFetchResponseError`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1569-L1599
/// [`testFetchWithMetadataRefreshErrors`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetchCollectorTest.java#L272-L294
#[test]
fn retriable_partition_errors_keep_the_position() -> Result<(), Error> {
    for (error, metadata_expected) in [
        (ErrorCode::NotLeaderOrFollower, true),
        (ErrorCode::ReplicaNotAvailable, true),
        (ErrorCode::KafkaStorageError, true),
        (ErrorCode::FencedLeaderEpoch, true),
        (ErrorCode::OffsetNotAvailable, true),
        (ErrorCode::UnknownTopicOrPartition, true),
        (ErrorCode::UnknownTopicId, true),
        (ErrorCode::InconsistentTopicId, true),
        (ErrorCode::UnknownLeaderEpoch, false),
        (ErrorCode::UnknownServerError, false),
    ] {
        let mut after = poll_after_error(error, manual())?;

        assert_matches!(after.polled, Ok(records) if records.is_empty(), "{error:?}");
        assert_eq!(metadata_expected, after.metadata_requested, "{error:?}");
        assert_eq!(Some(0), after.consumer.position(&tp(0))?, "{error:?}");
    }
    Ok(())
}

/// Kafka's [`testUnauthorizedTopic`]: `TOPIC_AUTHORIZATION_FAILED` raises a topic
/// authorization error once.
///
/// [`testUnauthorizedTopic`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1317-L1333
#[test]
fn unauthorized_topic_is_raised() -> Result<(), Error> {
    let AfterError {
        polled,
        mut consumer,
        ..
    } = poll_after_error(ErrorCode::TopicAuthorizationFailed, manual())?;

    assert_matches!(
        polled,
        Err(Error::Consumer(ConsumerError::TopicAuthorization(topics)))
            if topics == BTreeSet::from([TOPIC.to_owned()])
    );
    // The fetch held no records, so the consumer dropped it with the error.
    assert!(consumer.poll(Instant::now())?.is_empty());
    Ok(())
}

/// Kafka's [`testCorruptMessageError`] and [`testErrorInInitialize`]: `CORRUPT_MESSAGE` raises
/// an error, and a fetch that holds records keeps failing.
///
/// [`testCorruptMessageError`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L3454-L3474
/// [`testErrorInInitialize`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetchCollectorTest.java#L194-L231
#[test]
fn corrupt_message_error_is_raised() -> Result<(), Error> {
    let AfterError {
        polled,
        mut consumer,
        ..
    } = poll_after_error(ErrorCode::CorruptMessage, manual())?;
    assert_matches!(
        polled,
        Err(Error::Consumer(ConsumerError::CorruptMessage {
            offset: 0,
            ..
        }))
    );
    assert!(consumer.poll(Instant::now())?.is_empty());

    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    let mut with_records = partition_data(0, vec![records(0, 1)?], 100);
    with_records.error_code = ErrorCode::CorruptMessage.into();
    answer_fetch(&mut consumer, now, vec![with_records])?;

    for _ in 0..2 {
        assert_matches!(
            consumer.poll(now),
            Err(Error::Consumer(ConsumerError::CorruptMessage { .. }))
        );
    }
    Ok(())
}

/// Kafka's [`testFetchWithOtherErrors`]: an error that Kafka does not expect in a fetch is
/// raised.
///
/// [`testFetchWithOtherErrors`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetchCollectorTest.java#L405-L416
#[test]
fn unexpected_partition_error_is_raised() -> Result<(), Error> {
    let AfterError { polled, .. } = poll_after_error(ErrorCode::InvalidRequest, manual())?;

    assert_matches!(
        polled,
        Err(Error::Consumer(ConsumerError::UnexpectedFetchError {
            error: ErrorCode::InvalidRequest,
            offset: 0,
            ..
        }))
    );
    Ok(())
}

/// Kafka's [`testFetchOffsetOutOfRange`]: with a reset policy, an out of range position resets
/// by it.
///
/// [`testFetchOffsetOutOfRange`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1646-L1659
#[test]
fn out_of_range_resets_the_position() -> Result<(), Error> {
    let config = ConsumerConfig {
        auto_offset_reset: Some(OffsetResetStrategy::Earliest),
        ..manual()
    };
    let AfterError {
        polled,
        mut consumer,
        ..
    } = poll_after_error(ErrorCode::OffsetOutOfRange, config)?;
    assert_matches!(polled, Ok(records) if records.is_empty());
    assert_eq!(None, consumer.position(&tp(0))?);

    let now = Instant::now();
    let request = next_request(&mut consumer, now)?;
    let list = body::<ListOffsetsRequest>(&request)?;
    assert_matches!(
        list.topics.as_deref(),
        Some([topic]) if topic.partitions.as_deref().is_some_and(|partitions| {
            partitions.iter().all(|partition| partition.timestamp == -2)
        })
    );
    Ok(())
}

/// Kafka's [`testFetchOffsetOutOfRangeException`]: without a reset policy, an out of range
/// position raises an error, and the position stays.
///
/// [`testFetchOffsetOutOfRangeException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1699-L1718
#[test]
fn out_of_range_without_a_reset_policy_is_raised() -> Result<(), Error> {
    let config = ConsumerConfig {
        auto_offset_reset: None,
        ..manual()
    };
    let AfterError {
        polled,
        mut consumer,
        ..
    } = poll_after_error(ErrorCode::OffsetOutOfRange, config)?;

    assert_matches!(
        polled,
        Err(Error::Consumer(ConsumerError::OffsetOutOfRange(offsets)))
            if offsets == BTreeMap::from([(tp(0), 0)])
    );
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testStaleOutOfRangeError`]: an out of range error of a position that a seek has
/// replaced is ignored.
///
/// [`testStaleOutOfRangeError`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1661-L1676
#[test]
fn stale_out_of_range_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.seek(&tp(0), 10)?;
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_error(
            0,
            ErrorCode::OffsetOutOfRange,
        )])),
        now,
    );

    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(10), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testFetchPositionAfterException`]: the records of one partition come back before
/// the error of another, and the error comes on the next poll, without a change of position.
///
/// [`testFetchPositionAfterException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1720-L1760
#[test]
fn error_after_records_waits_for_the_next_poll() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        auto_offset_reset: None,
        ..manual()
    };
    let mut consumer = positioned(config, &[0, 1], 1, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(1, vec![records(1, 3)?], 100),
            partition_error(0, ErrorCode::OffsetOutOfRange),
        ],
    )?;

    assert_eq!(vec![1, 2, 3], offsets(&consumer.poll(now)?));
    assert_eq!(Some(1), consumer.position(&tp(0))?);
    assert_eq!(Some(4), consumer.position(&tp(1))?);

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::OffsetOutOfRange(offsets)))
            if offsets == BTreeMap::from([(tp(0), 1)])
    );
    assert_eq!(Some(1), consumer.position(&tp(0))?);
    assert_eq!(Some(4), consumer.position(&tp(1))?);
    Ok(())
}

/// Kafka's [`testSeekBeforeException`]: a seek clears an error that waits for the next poll.
///
/// [`testSeekBeforeException`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1844-L1878
#[test]
fn seek_clears_a_waiting_error() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        auto_offset_reset: None,
        max_poll_records: 2,
        ..manual()
    };
    let mut consumer = positioned(config, &[0, 1], 1, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(0, vec![records(1, 3)?], 100),
            partition_error(1, ErrorCode::OffsetOutOfRange),
        ],
    )?;

    assert_eq!(vec![1, 2], offsets(&consumer.poll(now)?));
    assert_eq!(vec![3], offsets(&consumer.poll(now)?));

    consumer.seek(&tp(1), 10)?;
    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(10), consumer.position(&tp(1))?);
    Ok(())
}

/// Kafka's [`testCollectFetchInitializationWithNullPosition`]: the consumer drops the fetch of
/// a partition that waits for a reset, also with an error that it raises otherwise.
///
/// [`testCollectFetchInitializationWithNullPosition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetchCollectorTest.java#L418-L441
#[test]
fn fetch_of_a_partition_without_a_position_is_dropped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.seek_to_end([tp(0)])?;
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_error(
            0,
            ErrorCode::TopicAuthorizationFailed,
        )])),
        now,
    );

    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(None, consumer.position(&tp(0))?);
    Ok(())
}

/// The consumer takes the high watermark, the last stable offset and the log start offset from
/// a fetch, for the lag.
#[test]
fn fetch_updates_the_end_offsets() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(0, 2)?], 10)],
    )?;
    _ = consumer.poll(now)?;

    assert_eq!(Some(8), consumer.current_lag(&tp(0))?);
    assert_matches!(
        consumer.subscriptions.state(&tp(0)),
        Some(state) if state.log_start_offset == Some(0) && state.last_stable_offset == Some(10)
    );
    Ok(())
}

/// Kafka moves a partition to the end of the order of fetching after an error, so that the
/// next fetch serves the other partitions first.
#[test]
fn partition_with_an_error_moves_to_the_end() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0, 1], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_error(0, ErrorCode::UnknownLeaderEpoch),
            partition_data(1, Vec::new(), 100),
        ],
    )?;
    assert!(consumer.poll(now)?.is_empty());

    assert_eq!(
        vec![tp(1), tp(0)],
        consumer
            .subscriptions
            .partitions()
            .cloned()
            .collect::<Vec<_>>()
    );
    Ok(())
}
