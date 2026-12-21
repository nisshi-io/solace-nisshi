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

//! How the consumer pauses and resumes partitions.

use super::*;

/// Kafka's [`testFetchOnPausedPartition`] and [`testPause`]: the consumer does not fetch a
/// paused partition, and keeps its position.
///
/// [`testFetchOnPausedPartition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1400-L1410
/// [`testPause`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L606-L623
#[test]
fn paused_partition_is_not_fetched() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 4, now)?;

    consumer.pause([tp(0)])?;
    assert_eq!(BTreeSet::from([tp(0)]), consumer.paused());
    assert_matches!(consumer.next_request(now), None);
    assert_eq!(Some(4), consumer.position(&tp(0))?);

    consumer.resume([tp(0)])?;
    assert!(consumer.paused().is_empty());
    _ = fetch_request(&mut consumer, now)?;
    Ok(())
}

/// Kafka's [`testInFlightFetchOnPausedPartition`]: the consumer does not return the records of
/// a fetch that completes after the partition paused.
///
/// [`testInFlightFetchOnPausedPartition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1385-L1398
#[test]
fn fetch_that_completes_after_a_pause_is_not_returned() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.pause([tp(0)])?;
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_data(0, vec![records(0, 3)?], 100)])),
        now,
    );

    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(0), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testFetchOnCompletedFetchesForPausedAndResumedPartitions`]: the consumer keeps the
/// fetched records of a paused partition, and returns them after it resumes.
///
/// [`testFetchOnCompletedFetchesForPausedAndResumedPartitions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1412-L1445
#[test]
fn records_of_a_paused_partition_come_back_after_resume() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0, 1], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.pause([tp(0)])?;
    consumer.on_response(
        request.id,
        Ok(fetched(vec![
            partition_data(0, vec![records(0, 3)?], 100),
            partition_data(1, vec![records(0, 1)?], 100),
        ])),
        now,
    );

    assert_eq!(
        vec![(1, 0)],
        consumer
            .poll(now)?
            .iter()
            .map(|record| (record.partition, record.offset))
            .collect::<Vec<_>>()
    );
    assert!(consumer.poll(now)?.is_empty());

    consumer.resume([tp(0)])?;
    assert_eq!(vec![0, 1, 2], offsets(&consumer.poll(now)?));
    assert_eq!(Some(3), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testFetchDiscardedAfterPausedPartitionResumedAndSoughtToNewOffset`]: a seek while
/// paused drops the records that the consumer holds of the partition.
///
/// [`testFetchDiscardedAfterPausedPartitionResumedAndSoughtToNewOffset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L1548-L1567
#[test]
fn seek_while_paused_drops_the_held_records() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.pause([tp(0)])?;
    consumer.on_response(
        request.id,
        Ok(fetched(vec![partition_data(0, vec![records(0, 3)?], 100)])),
        now,
    );
    assert!(consumer.poll(now)?.is_empty());

    consumer.seek(&tp(0), 3)?;
    consumer.resume([tp(0)])?;

    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(3), consumer.position(&tp(0))?);
    let (_, fetch) = fetch_request(&mut consumer, now)?;
    assert_eq!(vec![(0, 3)], fetched_offsets(&fetch));
    Ok(())
}

/// Kafka's `pause` refuses a partition that the consumer does not own. The consumer also
/// pauses none of the others then.
#[test]
fn pause_of_an_unassigned_partition_is_refused() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    assert_matches!(
        consumer.pause([tp(0), tp(3)]),
        Err(Error::Consumer(ConsumerError::NotAssigned(partition))) if partition == tp(3)
    );
    assert!(consumer.paused().is_empty());
    assert_matches!(
        consumer.resume([tp(3)]),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    Ok(())
}
