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

//! How the consumer fetches records and returns them: Kafka's `FetcherTest` and
//! `FetchCollectorTest`.

use super::*;

/// Kafka's [`testFetchNormal`] and [`testPollReturnsRecords`]: a fetch returns its records, and
/// the position moves past the last.
///
/// [`testFetchNormal`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L251-L277
/// [`testPollReturnsRecords`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L285-L296
#[test]
fn fetch_returns_records_and_moves_the_position() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 1, now)?;

    let (request, fetch) = fetch_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 1)], fetched_offsets(&fetch));
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_data(
            0,
            vec![
                batch_builder(1, &["1", "2", "3"])
                    .partition_leader_epoch(3)
                    .build()
                    .and_then(deflated::Batch::try_from)?,
            ],
            100,
        )])),
        now,
    );

    let records = consumer.poll(now)?;
    assert_eq!(vec![1, 2, 3], offsets(&records));
    assert_eq!(Some(4), consumer.position(&tp(0))?);

    let first = &records[0];
    assert_eq!(TOPIC, first.topic);
    assert_eq!(0, first.partition);
    assert_eq!(Some(Bytes::from_static(b"1")), first.value);
    assert_eq!(1_000, first.timestamp);
    assert_eq!(TimestampType::CreateTime, first.timestamp_type);
    assert_eq!(Some(3), first.leader_epoch);
    Ok(())
}

/// The fetch request carries the settings of Kafka's consumer, and asks for no fetch session.
#[test]
fn fetch_request_is_sessionless_with_the_configured_limits() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        fetch_min_bytes: 7,
        fetch_max_bytes: 1_000,
        fetch_max_wait: Duration::from_millis(250),
        max_partition_fetch_bytes: 100,
        isolation_level: IsolationLevel::ReadCommitted,
        ..manual()
    };
    let mut consumer = positioned(config, &[0, 1], 3, now)?;

    let (request, fetch) = fetch_request(&mut consumer, now)?;

    assert_matches!(
        request.destination,
        Destination::Broker { node_id: NODE_ID, ref host, port: 9092 } if host == "localhost"
    );
    assert_eq!(Some(-1), fetch.replica_id);
    assert_eq!(250, fetch.max_wait_ms);
    assert_eq!(7, fetch.min_bytes);
    assert_eq!(Some(1_000), fetch.max_bytes);
    assert_eq!(Some(1), fetch.isolation_level);
    assert_eq!(Some(0), fetch.session_id);
    assert_eq!(Some(-1), fetch.session_epoch);
    assert_eq!(Some(String::new()), fetch.rack_id);
    assert_matches!(fetch.forgotten_topics_data.as_deref(), Some([]));
    assert_matches!(
        fetch.topics.as_deref(),
        Some([topic]) if topic.topic.as_deref() == Some(TOPIC)
            && topic.topic_id == Some([1; 16])
            && topic.partitions.as_deref().is_some_and(|partitions| partitions.iter().all(|partition| {
                partition.current_leader_epoch == Some(LEADER_EPOCH)
                    && partition.fetch_offset == 3
                    && partition.partition_max_bytes == 100
                    && partition.log_start_offset == Some(-1)
                    && partition.last_fetched_epoch == Some(-1)
            }))
    );
    Ok(())
}

/// Kafka's generated `FetchRequestData` writes the tagged `ReplicaState` only when it differs
/// from its default, and a consumer's replica id and epoch of -1 are the default, so Kafka's
/// consumer sends a Fetch request of version 15 or later without the field.
#[test]
fn fetch_request_leaves_out_the_default_replica_state() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (_, fetch) = fetch_request(&mut consumer, now)?;

    assert_eq!(None, fetch.replica_state);
    Ok(())
}

/// Kafka's [`testFetchingPendingPartitions`]: consecutive fetches continue from the position.
///
/// [`testFetchingPendingPartitions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L338-L360
#[test]
fn positions_advance_across_fetches() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(0, 3)?], 100)],
    )?;
    assert_eq!(vec![0, 1, 2], offsets(&consumer.poll(now)?));
    assert_eq!(Some(3), consumer.position(&tp(0))?);

    let (request, fetch) = fetch_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 3)], fetched_offsets(&fetch));
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_data(0, vec![records(3, 2)?], 100)])),
        now,
    );
    assert_eq!(vec![3, 4], offsets(&consumer.poll(now)?));
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// The consumer has at most one fetch in flight to a broker, and fetches no partition whose
/// records it still holds.
#[test]
fn one_fetch_in_flight_to_a_broker() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    assert_matches!(consumer.next_request(now), None);

    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_data(0, vec![records(0, 1)?], 100)])),
        now,
    );
    assert_matches!(consumer.next_request(now), None);

    _ = consumer.poll(now)?;
    _ = fetch_request(&mut consumer, now)?;
    Ok(())
}

/// Kafka's [`testFetcherIgnoresControlRecords`]: the consumer returns no control record, and
/// moves past it.
///
/// [`testFetcherIgnoresControlRecords`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L796-L836
#[test]
fn control_records_are_skipped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(
            0,
            vec![records(0, 1)?, control(1, 1, true)?],
            100,
        )],
    )?;

    assert_eq!(vec![0], offsets(&consumer.poll(now)?));
    assert_eq!(Some(2), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testParseCorruptedRecord`]: the consumer returns the records before a corrupt
/// batch, then fails on each poll at the position of the corrupt batch, until a seek moves past
/// it.
///
/// [`testParseCorruptedRecord`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L900-L966
#[test]
fn corrupt_batch_fails_each_poll_until_a_seek() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let mut corrupt = records(2, 1)?;
    // A CRC that does not match the contents of the batch.
    corrupt.crc ^= 1;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(
            0,
            vec![records(0, 2)?, corrupt, records(3, 1)?],
            100,
        )],
    )?;

    assert_eq!(vec![0, 1], offsets(&consumer.poll(now)?));
    assert_eq!(Some(2), consumer.position(&tp(0))?);

    for _ in 0..2 {
        assert_matches!(
            consumer.poll(now),
            Err(Error::Consumer(ConsumerError::CorruptRecord {
                offset: 2,
                ..
            }))
        );
        assert_eq!(Some(2), consumer.position(&tp(0))?);
    }

    consumer.seek(&tp(0), 3)?;
    assert!(consumer.poll(now)?.is_empty());
    let (_, fetch) = fetch_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 3)], fetched_offsets(&fetch));
    Ok(())
}

/// With `check.crcs` off, the consumer returns the records of a batch whose CRC does not match.
#[test]
fn crc_is_not_checked_when_check_crcs_is_off() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        check_crcs: false,
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 0, now)?;

    let mut corrupt = records(0, 2)?;
    corrupt.crc ^= 1;
    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![corrupt], 100)],
    )?;

    assert_eq!(vec![0, 1], offsets(&consumer.poll(now)?));
    Ok(())
}

/// A batch of a magic byte other than 2 is corrupt for the consumer.
#[test]
fn batch_of_another_magic_is_corrupt() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        check_crcs: false,
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 0, now)?;

    let mut old = records(0, 1)?;
    old.magic = 1;
    answer_fetch(&mut consumer, now, vec![partition_data(0, vec![old], 100)])?;

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::CorruptRecord {
            offset: 0,
            ..
        }))
    );
    Ok(())
}

/// Kafka's [`testFetchMaxPollRecords`]: `max.poll.records` splits the records of a fetch
/// across polls.
///
/// [`testFetchMaxPollRecords`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1099-L1134
#[test]
fn max_poll_records_splits_a_fetch() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        max_poll_records: 2,
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 1, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(1, 3)?], 100)],
    )?;

    assert_eq!(vec![1, 2], offsets(&consumer.poll(now)?));
    assert_eq!(Some(3), consumer.position(&tp(0))?);
    // The consumer still holds a record of the partition, so it does not fetch it.
    assert_matches!(consumer.next_request(now), None);

    assert_eq!(vec![3], offsets(&consumer.poll(now)?));
    assert_eq!(Some(4), consumer.position(&tp(0))?);

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(4, 2)?], 100)],
    )?;
    assert_eq!(vec![4, 5], offsets(&consumer.poll(now)?));
    assert_eq!(Some(6), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testFetchMaxPollRecordsUnaligned`] and the [`testFetchNormal`] of its collector:
/// `max.poll.records` counts the records of every partition, and a poll continues with the next
/// partition.
///
/// [`testFetchMaxPollRecordsUnaligned`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1150-L1184
/// [`testFetchNormal`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetchCollectorTest.java#L98-L150
#[test]
fn max_poll_records_counts_every_partition() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        max_poll_records: 2,
        ..manual()
    };
    let mut consumer = positioned(config, &[0, 1], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(0, vec![records(0, 3)?], 100),
            partition_data(1, vec![records(0, 3)?], 100),
        ],
    )?;

    let mut returned = Vec::new();
    for _ in 0..3 {
        let records = consumer.poll(now)?;
        assert_eq!(2, records.len());
        returned.extend(
            records
                .iter()
                .map(|record| (record.partition, record.offset)),
        );
    }

    assert_eq!(
        vec![(0, 0), (0, 1), (0, 2), (1, 0), (1, 1), (1, 2)],
        returned
    );
    Ok(())
}

/// Kafka's [`testFetchAfterPartitionWithFetchedRecordsIsUnassigned`]: the consumer drops the
/// records of a partition that it no longer owns.
///
/// [`testFetchAfterPartitionWithFetchedRecordsIsUnassigned`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1201-L1233
#[test]
fn records_of_an_unassigned_partition_are_dropped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0, 1], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(0, vec![records(0, 1)?], 100),
            partition_data(1, vec![records(0, 1)?], 100),
        ],
    )?;

    consumer.assign([tp(1)], now)?;

    assert_eq!(
        vec![(1, 0)],
        consumer
            .poll(now)?
            .iter()
            .map(|record| (record.partition, record.offset))
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Kafka's [`testFetchNonContinuousRecords`] and [`testUpdatePositionWithLastRecordMissingFromBatch`]:
/// compaction leaves gaps between offsets, and the position moves past the last offset of the
/// last batch, also when compaction removed its last records.
///
/// [`testFetchNonContinuousRecords`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1235-L1264
/// [`testUpdatePositionWithLastRecordMissingFromBatch`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2533-L2576
#[test]
fn compacted_batches_move_the_position_past_their_last_offset() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    // A batch of offsets 0 to 9, which holds only the records at 0, 5 and 7 after compaction.
    let compacted = inflated::Batch::builder()
        .base_offset(0)
        .last_offset_delta(9)
        .record(
            Record::builder()
                .offset_delta(0)
                .value(Some(Bytes::from_static(b"a"))),
        )
        .record(
            Record::builder()
                .offset_delta(5)
                .value(Some(Bytes::from_static(b"b"))),
        )
        .record(
            Record::builder()
                .offset_delta(7)
                .value(Some(Bytes::from_static(b"c"))),
        )
        .build()
        .and_then(deflated::Batch::try_from)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![compacted], 100)],
    )?;

    assert_eq!(vec![0, 5, 7], offsets(&consumer.poll(now)?));
    assert_eq!(Some(10), consumer.position(&tp(0))?);
    Ok(())
}

/// A batch that starts before the position returns only its records from the position on.
#[test]
fn records_before_the_position_are_skipped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 2, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(0, 4)?], 100)],
    )?;

    let records = consumer.poll(now)?;
    assert_eq!(vec![2, 3], offsets(&records));
    // The batch has no partition leader epoch.
    assert!(records.iter().all(|record| record.leader_epoch.is_none()));
    Ok(())
}

/// Kafka's [`testFetchedRecordsAfterSeek`]: a seek while a fetch is in flight drops the fetch's
/// records.
///
/// [`testFetchedRecordsAfterSeek`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1678-L1697
#[test]
fn seek_during_a_fetch_drops_its_records() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.seek(&tp(0), 2)?;
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_data(0, vec![records(0, 4)?], 100)])),
        now,
    );

    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(2), consumer.position(&tp(0))?);
    // The consumer takes no high watermark from a fetch that the seek made stale.
    assert_eq!(None, consumer.current_lag(&tp(0))?);
    Ok(())
}

/// Kafka's [`testFetchDisconnected`]: after a failed fetch, the consumer asks for fresh
/// metadata, backs off from the broker for `reconnect.backoff.ms`, and fetches again from the
/// same position.
///
/// [`testFetchDisconnected`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1880-L1896
#[test]
fn failed_fetch_is_fetched_again() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 5, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);
    assert!(consumer.poll(now)?.is_empty());
    assert_matches!(consumer.next_request(now), None);
    // The backoff of the broker ends within 50 milliseconds and its jitter of 20%.
    assert!(
        consumer
            .next_deadline()
            .is_some_and(|deadline| deadline <= now + Duration::from_millis(60))
    );

    let retry = now + Duration::from_millis(100);
    answer_metadata(&mut consumer, retry, &[(TOPIC, 4)])?;
    let (request, fetch) = fetch_request(&mut consumer, retry)?;
    assert_eq!(vec![(0, 5)], fetched_offsets(&fetch));

    // A fetch without a response times out, and the consumer fetches again.
    let timeout = retry + Duration::from_secs(30);
    assert_eq!(Some(timeout), consumer.next_deadline());
    answer_metadata(&mut consumer, timeout, &[(TOPIC, 4)])?;
    let (_, fetch) = fetch_request(&mut consumer, timeout + Duration::from_millis(200))?;
    assert_eq!(vec![(0, 5)], fetched_offsets(&fetch));
    consumer.on_response(request.id, Ok(fetched(Vec::new())), timeout);
    Ok(())
}

/// Kafka's [`fetchResponseWithUnexpectedPartitionIsIgnored`]: a full fetch response with a
/// partition that the request did not ask for, or without one that it asked for, is invalid,
/// and the consumer buffers none of it, as Kafka's `FetchSessionHandler` discards it.
///
/// [`fetchResponseWithUnexpectedPartitionIsIgnored`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1287-L1311
#[test]
fn full_response_with_other_partitions_is_dropped() -> Result<(), Error> {
    let now = Instant::now();

    for partitions in [
        // Partition 3 is paused, so the request leaves it out.
        vec![
            partition_data(3, vec![records(0, 1)?], 100),
            partition_data(0, vec![records(0, 1)?], 100),
        ],
        // The request asks for partitions 0 and 1.
        vec![partition_data(0, vec![records(0, 1)?], 100)],
        // Partition 0 comes twice.
        vec![
            partition_data(0, vec![records(0, 1)?], 100),
            partition_data(1, Vec::new(), 100),
            partition_data(0, vec![records(0, 1)?], 100),
        ],
    ] {
        let mut consumer = positioned(manual(), &[0, 1, 3], 0, now)?;
        consumer.pause([tp(3)])?;

        let (request, fetch) = fetch_request(&mut consumer, now)?;
        assert_eq!(vec![(0, 0), (1, 0)], fetched_offsets(&fetch));
        consumer.on_response(request.id, Ok(fetched(partitions)), now);
        consumer.resume([tp(3)])?;

        assert!(consumer.poll(now)?.is_empty());
        assert_eq!(Some(0), consumer.position(&tp(0))?);
    }
    Ok(())
}

/// A version 13 response names a topic by its id only.
#[test]
fn response_by_topic_id_is_read() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(FetchResponse::default()
            .responses(Some(vec![
                FetchableTopicResponse::default()
                    .topic_id(Some([1; 16]))
                    .partitions(Some(vec![partition_data(0, vec![records(0, 1)?], 100)])),
            ]))
            .into()),
        now,
    );

    assert_eq!(vec![0], offsets(&consumer.poll(now)?));
    Ok(())
}

/// Kafka drops a fetch response with a top-level error, as a session error.
#[test]
fn response_with_a_top_level_error_is_dropped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(FetchResponse::default()
            .error_code(Some(ErrorCode::FetchSessionTopicIdError.into()))
            .responses(Some(vec![
                FetchableTopicResponse::default()
                    .topic(Some(TOPIC.into()))
                    .partitions(Some(vec![partition_data(0, vec![records(0, 1)?], 100)])),
            ]))
            .into()),
        now,
    );

    assert!(consumer.poll(now)?.is_empty());
    // The topic id error asks for fresh metadata, after the backoff since the last.
    _ = body::<MetadataRequest>(&next_request(
        &mut consumer,
        now + Duration::from_millis(100),
    )?)?;
    Ok(())
}

/// The consumer moves a partition to the end of the order of fetching once it returns its
/// records, so that a fetch serves the other partitions first.
#[test]
fn partition_that_returned_records_moves_to_the_end() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0, 1], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![
            partition_data(0, vec![records(0, 1)?], 100),
            partition_data(1, Vec::new(), 100),
        ],
    )?;
    assert_eq!(vec![0], offsets(&consumer.poll(now)?));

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

/// Record headers come through, with each key decoded as UTF-8.
#[test]
fn headers_come_through() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let with_headers = inflated::Batch::builder()
        .record(
            Record::builder()
                .value(Some(Bytes::from_static(b"v")))
                .header(
                    crate::record::Header::builder()
                        .key(Bytes::from_static(b"format"))
                        .value(Bytes::from_static(b"text")),
                ),
        )
        .build()
        .and_then(deflated::Batch::try_from)?;
    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![with_headers], 100)],
    )?;

    let records = consumer.poll(now)?;
    assert_matches!(
        records.as_slice(),
        [record] if record.headers == vec![("format".to_owned(), Some(Bytes::from_static(b"text")))]
    );
    Ok(())
}

/// A Fetch request that names a topic without an id caps the version at 12, which names topics,
/// as Kafka does.
#[test]
fn topic_without_an_id_caps_the_fetch_version() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    let (request, _) = fetch_request(&mut consumer, now)?;
    assert_eq!(None, request.max_version);

    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;
    let request = next_request(&mut consumer, now)?;
    let mut without_ids = MetadataResponse::try_from(metadata(&[(TOPIC, 4)]))?;
    for topic in without_ids.topics.iter_mut().flatten() {
        topic.topic_id = Some(NULL_TOPIC_ID);
    }
    consumer.on_response(request.id, Ok(without_ids.into()), now);
    consumer.seek(&tp(0), 0)?;

    let (request, fetch) = fetch_request(&mut consumer, now)?;
    assert_eq!(Some(12), request.max_version);
    assert_matches!(
        fetch.topics.as_deref(),
        Some([topic]) if topic.topic.as_deref() == Some(TOPIC)
    );
    Ok(())
}

/// The consumer keeps only the encoding of the batch that it reads from a paused partition,
/// and decodes it again after it resumes, from the position.
#[test]
fn paused_partition_continues_within_its_batch_after_resume() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        max_poll_records: 1,
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 0, now)?;
    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![records(0, 3)?], 100)],
    )?;

    assert_eq!(vec![0], offsets(&consumer.poll(now)?));
    consumer.pause([tp(0)])?;
    assert!(consumer.poll(now)?.is_empty());
    consumer.resume([tp(0)])?;

    assert_eq!(vec![1], offsets(&consumer.poll(now)?));
    assert_eq!(vec![2], offsets(&consumer.poll(now)?));
    Ok(())
}

/// The consumer refuses a batch that decodes to more than its budget, which depends on
/// `max.partition.fetch.bytes`, as a corrupt batch that a seek moves past.
#[test]
fn batch_beyond_the_decoding_budget_is_refused() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        max_partition_fetch_bytes: 1_024,
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 0, now)?;

    // A megabyte of zeros compresses to about a kilobyte.
    let bomb = inflated::Batch::builder()
        .attributes(
            BatchAttribute::default()
                .compression(crate::Compression::Gzip)
                .into(),
        )
        .record(Record::builder().value(Some(Bytes::from(vec![0; 1 << 20]))))
        .build()
        .and_then(deflated::Batch::try_from)?;
    assert!(bomb.record_data.len() < 16 * 1_024);

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![bomb, records(1, 1)?], 100)],
    )?;

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::CorruptRecord {
            offset: 0,
            ..
        }))
    );
    consumer.seek(&tp(0), 1)?;
    assert!(consumer.poll(now)?.is_empty());

    // A batch of the same records within the budget decodes.
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    let small = inflated::Batch::builder()
        .attributes(
            BatchAttribute::default()
                .compression(crate::Compression::Gzip)
                .into(),
        )
        .record(Record::builder().value(Some(Bytes::from(vec![0; 1 << 20]))))
        .build()
        .and_then(deflated::Batch::try_from)?;
    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![small], 100)],
    )?;
    assert_eq!(vec![0], offsets(&consumer.poll(now)?));
    Ok(())
}

/// The decoding budget of a batch is at least 16 times its encoded size, so that a batch that
/// the broker returns beyond `max.partition.fetch.bytes` decodes.
#[test]
fn batch_larger_than_the_budget_decodes_within_its_encoded_size() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        max_partition_fetch_bytes: 64,
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 0, now)?;

    let values = (0..20).map(|_| "v".repeat(100)).collect::<Vec<_>>();
    let large = batch(0, &values.iter().map(String::as_str).collect::<Vec<_>>())?;
    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(0, vec![large], 100)],
    )?;

    assert_eq!(20, consumer.poll(now)?.len());
    Ok(())
}

/// A broker answers a throttled fetch without partitions, which the consumer drops as no error,
/// as Kafka's `FetchSessionHandler` does, and fetches again without a backoff from the broker.
#[test]
fn throttled_empty_response_is_not_an_error() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(FetchResponse::default()
            .throttle_time_ms(Some(100))
            .error_code(Some(0))
            .responses(Some(Vec::new()))
            .into()),
        now,
    );

    assert!(consumer.poll(now)?.is_empty());
    let (_, fetch) = fetch_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 0)], fetched_offsets(&fetch));
    Ok(())
}

/// A full fetch response with other partitions makes the consumer back off from its broker,
/// so that a broker that keeps sending one does not get the same fetch again at once.
#[test]
fn invalid_full_response_backs_off_from_the_broker() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![partition_data(1, vec![records(0, 1)?], 100)],
    )?;

    assert_matches!(consumer.next_request(now), None);
    let (_, fetch) = fetch_request(&mut consumer, now + Duration::from_millis(60))?;
    assert_eq!(vec![(0, 0)], fetched_offsets(&fetch));
    Ok(())
}
