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

//! How the consumer reads transactional records under each isolation level.

use super::*;

fn read_committed() -> ConsumerConfig {
    ConsumerConfig {
        isolation_level: IsolationLevel::ReadCommitted,
        ..manual()
    }
}

fn aborted(producer_id: i64, first_offset: i64) -> AbortedTransaction {
    AbortedTransaction::default()
        .producer_id(producer_id)
        .first_offset(first_offset)
}

/// The data of partition 0 with `batches`, which lists `aborted` as its aborted transactions.
fn with_aborted(batches: Vec<deflated::Batch>, aborted: Vec<AbortedTransaction>) -> PartitionData {
    partition_data(0, batches, 100).aborted_transactions(Some(aborted))
}

fn keys(records: &[ConsumerRecord]) -> Vec<String> {
    records
        .iter()
        .filter_map(|record| record.key.as_ref())
        .map(|key| String::from_utf8_lossy(key).into_owned())
        .collect()
}

/// Kafka's [`testSkippingAbortedTransactions`] and [`testConsumerPositionUpdatedWhenSkippingAbortedTransactions`]:
/// under `read_committed`, the consumer returns no aborted record, and its position moves past
/// the transaction.
///
/// [`testSkippingAbortedTransactions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2297-L2330
/// [`testConsumerPositionUpdatedWhenSkippingAbortedTransactions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2707-L2741
#[test]
fn aborted_transaction_is_skipped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![transactional(0, 1, &["a", "b"])?, control(2, 1, false)?],
            vec![aborted(1, 0)],
        )],
    )?;

    assert!(consumer.poll(now)?.is_empty());
    assert_eq!(Some(3), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testReadCommittedWithCommittedAndAbortedTransactions`]: in a log of interleaved
/// transactions, the consumer returns only the committed records.
///
/// [`testReadCommittedWithCommittedAndAbortedTransactions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2368-L2442
#[test]
fn only_committed_records_come_back_under_read_committed() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![
                transactional(0, 1, &["commit1-1", "commit1-2"])?,
                transactional(2, 2, &["abort2-1"])?,
                control(3, 1, true)?,
                transactional(4, 2, &["abort2-2"])?,
                control(5, 2, false)?,
                transactional(6, 1, &["abort1-1"])?,
                transactional(7, 2, &["commit2-1"])?,
                transactional(8, 1, &["abort1-2"])?,
                control(9, 1, false)?,
                control(10, 2, true)?,
            ],
            vec![aborted(2, 2), aborted(1, 6)],
        )],
    )?;

    assert_eq!(
        vec!["commit1-1", "commit1-2", "commit2-1"],
        keys(&consumer.poll(now)?)
    );
    assert_eq!(Some(11), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testReturnAbortedTransactionsInUncommittedMode`]: under `read_uncommitted`, the
/// consumer returns aborted records too.
///
/// [`testReturnAbortedTransactionsInUncommittedMode`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2673-L2705
#[test]
fn aborted_records_come_back_under_read_uncommitted() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![transactional(0, 1, &["a", "b"])?, control(2, 1, false)?],
            vec![aborted(1, 0)],
        )],
    )?;

    assert_eq!(vec!["a", "b"], keys(&consumer.poll(now)?));
    assert_eq!(Some(3), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testMultipleAbortMarkers`]: an abort marker ends the abort of its producer, so a
/// later transaction of the producer comes back.
///
/// [`testMultipleAbortMarkers`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2444-L2491
#[test]
fn abort_marker_ends_the_abort_of_its_producer() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![
                transactional(0, 1, &["abort1-1"])?,
                control(1, 1, false)?,
                control(2, 1, false)?,
                transactional(3, 1, &["commit1-1"])?,
                control(4, 1, true)?,
            ],
            vec![aborted(1, 0)],
        )],
    )?;

    assert_eq!(vec!["commit1-1"], keys(&consumer.poll(now)?));
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testReadCommittedAbortMarkerWithNoData`]: an abort marker alone moves the
/// position.
///
/// [`testReadCommittedAbortMarkerWithNoData`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2493-L2531
#[test]
fn abort_marker_alone_moves_the_position() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![control(0, 1, false)?, transactional(1, 2, &["committed"])?],
            Vec::new(),
        )],
    )?;

    assert_eq!(vec!["committed"], keys(&consumer.poll(now)?));
    assert_eq!(Some(2), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testEmptyControlBatch`]: a control batch without records does not stop the
/// reading of the batches after it.
///
/// [`testEmptyControlBatch`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L3034-L3074
#[test]
fn empty_control_batch_is_skipped() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    let empty_control = inflated::Batch::builder()
        .base_offset(1)
        .producer_id(1)
        .producer_epoch(0)
        .attributes(
            BatchAttribute::default()
                .transaction(true)
                .control(true)
                .into(),
        )
        .build()
        .and_then(deflated::Batch::try_from)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![
                empty_control,
                transactional(2, 1, &["key", "key"])?,
                control(4, 1, true)?,
            ],
            Vec::new(),
        )],
    )?;

    assert_eq!(2, consumer.poll(now)?.len());
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// Kafka's [`testReadCommittedWithCompactedTopic`]: aborted transactions that begin at offsets
/// which compaction removed still drop the records of their producers.
///
/// [`testReadCommittedWithCompactedTopic`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/FetcherTest.java#L2610-L2671
#[test]
fn compacted_log_drops_the_aborted_records() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(
            vec![
                transactional(3, 3, &["3", "4"])?,
                transactional(15, 2, &["15", "16", "17"])?,
                transactional(22, 1, &["22", "23"])?,
                control(28, 2, false)?,
                transactional(30, 3, &["30", "31", "32"])?,
                control(35, 3, true)?,
                transactional(39, 1, &["39", "40"])?,
            ],
            vec![aborted(2, 6), aborted(1, 0)],
        )],
    )?;

    assert_eq!(
        vec![3, 4, 30, 31, 32],
        consumer
            .poll(now)?
            .iter()
            .map(|record| record.offset)
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Kafka drops only a transactional batch of an aborted producer, so an idempotent batch of
/// that producer comes back.
#[test]
fn idempotent_batch_of_an_aborted_producer_comes_back() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(read_committed(), &[0], 0, now)?;

    let idempotent = batch_builder(0, &["idempotent"])
        .producer_id(1)
        .producer_epoch(0)
        .base_sequence(0)
        .build()
        .and_then(deflated::Batch::try_from)?;

    answer_fetch(
        &mut consumer,
        now,
        vec![with_aborted(vec![idempotent], vec![aborted(1, 0)])],
    )?;

    assert_eq!(vec!["idempotent"], keys(&consumer.poll(now)?));
    Ok(())
}
