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

use std::{
    cmp::Reverse,
    collections::{BTreeSet, BinaryHeap, VecDeque},
};

use bytes::Bytes;

use crate::{
    ControlBatch, IsolationLevel, TimestampType,
    consumer::{
        classic::{ConsumerError, ConsumerRecord},
        member::Partition,
    },
    fetch_response::PartitionData,
    record::{MAX_DECODED_BATCH_BYTES, deflated, inflated},
};

/// The magic byte of the only batch format that the consumer reads.
const MAGIC: i8 = 2;

/// The partition leader epoch of a batch that has none, Kafka's `NO_PARTITION_LEADER_EPOCH`.
const NO_PARTITION_LEADER_EPOCH: i32 = -1;

/// The producer id of a batch that has none, Kafka's `NO_PRODUCER_ID`.
const NO_PRODUCER_ID: i64 = -1;

/// The data of one partition from a fetch response, which the consumer turns into records as
/// the application polls: Kafka's [`CompletedFetch`].
///
/// The consumer decodes one batch at a time, so a completed fetch holds at most one decoded
/// batch besides the fetch response.
///
/// [`CompletedFetch`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java
#[derive(Debug)]
pub(super) struct CompletedFetch {
    pub(super) partition: Partition,
    /// The offset that the fetch request asked for.
    pub(super) fetch_offset: i64,
    pub(super) error_code: i16,
    pub(super) high_watermark: i64,
    pub(super) last_stable_offset: i64,
    pub(super) log_start_offset: i64,
    pub(super) initialized: bool,
    /// Set once the consumer has moved the partition to the end of the order of fetching.
    pub(super) moved_to_end: bool,
    batches: VecDeque<deflated::Batch>,
    current: Option<CurrentBatch>,
    isolation: IsolationLevel,
    check_crcs: bool,
    /// The most bytes that the consumer decodes from one batch.
    max_decoded_batch_bytes: usize,
    /// The aborted transactions of the response that the consumer has not reached yet, by
    /// first offset, with their producer ids.
    aborted_transactions: BinaryHeap<Reverse<(i64, i64)>>,
    aborted_producer_ids: BTreeSet<i64>,
    next_fetch_offset: i64,
    last_epoch: Option<i32>,
    /// Why the last read failed. Every later read fails with it until the consumer drains the
    /// fetch.
    failure: Option<String>,
    consumed: bool,
    records_read: usize,
}

/// The decoded batch that a completed fetch reads from.
#[derive(Debug)]
struct CurrentBatch {
    /// The encoded batch, which the consumer decodes again after it released the decoded one.
    source: deflated::Batch,
    batch: inflated::Batch,
    next_record: usize,
    next_offset: i64,
}

impl CompletedFetch {
    pub(super) fn new(
        partition: Partition,
        fetch_offset: i64,
        data: PartitionData,
        isolation: IsolationLevel,
        check_crcs: bool,
        max_decoded_batch_bytes: usize,
    ) -> Self {
        let aborted_transactions = match isolation {
            IsolationLevel::ReadCommitted => data
                .aborted_transactions
                .unwrap_or_default()
                .into_iter()
                .map(|aborted| Reverse((aborted.first_offset, aborted.producer_id)))
                .collect(),
            IsolationLevel::ReadUncommitted => BinaryHeap::new(),
        };

        Self {
            partition,
            fetch_offset,
            error_code: data.error_code,
            high_watermark: data.high_watermark,
            last_stable_offset: data.last_stable_offset.unwrap_or(-1),
            log_start_offset: data.log_start_offset.unwrap_or(-1),
            initialized: false,
            moved_to_end: false,
            batches: data
                .records
                .map(|frame| frame.batches.into())
                .unwrap_or_default(),
            current: None,
            isolation,
            check_crcs,
            max_decoded_batch_bytes,
            aborted_transactions,
            aborted_producer_ids: BTreeSet::new(),
            next_fetch_offset: fetch_offset,
            last_epoch: None,
            failure: None,
            consumed: false,
            records_read: 0,
        }
    }

    /// Returns whether the response held no record data for the partition.
    pub(super) fn has_no_records(&self) -> bool {
        self.batches.is_empty() && self.current.is_none()
    }

    pub(super) fn is_consumed(&self) -> bool {
        self.consumed
    }

    /// Returns the offset of the next record that the fetch returns.
    pub(super) fn next_fetch_offset(&self) -> i64 {
        self.next_fetch_offset
    }

    pub(super) fn last_epoch(&self) -> Option<i32> {
        self.last_epoch
    }

    pub(super) fn records_read(&self) -> usize {
        self.records_read
    }

    /// Returns up to `maximum` records, as Kafka's `fetchRecords` does.
    ///
    /// A record that fails to decode stops the read. The records before it come back, and the
    /// next call fails, as every later call does until the consumer drains the fetch: Kafka's
    /// position stays at the record, so that a seek past it continues the consumption.
    pub(super) fn fetch_records(
        &mut self,
        maximum: usize,
    ) -> Result<Vec<ConsumerRecord>, ConsumerError> {
        if let Some(cause) = self.failure.clone() {
            return Err(self.corrupt(cause));
        }

        if self.consumed {
            return Ok(Vec::new());
        }

        let mut records = Vec::new();

        while records.len() < maximum {
            match self.next_fetched_record() {
                Ok(Some(record)) => {
                    self.next_fetch_offset = record.offset.saturating_add(1);
                    self.records_read = self.records_read.saturating_add(1);
                    records.push(record);
                }

                Ok(None) => break,

                Err(cause) => {
                    self.failure = Some(cause.clone());
                    if records.is_empty() {
                        return Err(self.corrupt(cause));
                    }
                    break;
                }
            }
        }

        Ok(records)
    }

    /// Marks the fetch consumed, and drops its data.
    pub(super) fn drain(&mut self) {
        if !self.consumed {
            self.consumed = true;
            self.failure = None;
            self.current = None;
            self.batches.clear();
        }
    }

    fn corrupt(&self, cause: String) -> ConsumerError {
        ConsumerError::CorruptRecord {
            partition: self.partition.clone(),
            offset: self.next_fetch_offset,
            cause,
        }
    }

    /// Returns the next record that the application sees, as Kafka's `nextFetchedRecord` does,
    /// or `None` at the end of the fetch.
    fn next_fetched_record(&mut self) -> Result<Option<ConsumerRecord>, String> {
        loop {
            if let Some(current) = self.current.as_mut()
                && let Some(record) = current.batch.records.get(current.next_record)
            {
                current.next_record = current.next_record.saturating_add(1);

                let offset = current
                    .batch
                    .base_offset
                    .checked_add(i64::from(record.offset_delta))
                    .ok_or_else(|| "the offset of a record overflows".to_owned())?;

                // A batch can start before the fetch offset, so the consumer skips each record
                // below it.
                if offset < self.next_fetch_offset {
                    continue;
                }

                if !current.batch.is_control() {
                    return consumer_record(
                        &self.partition,
                        &current.batch,
                        record,
                        offset,
                        self.last_epoch,
                    )
                    .map(Some);
                }

                self.next_fetch_offset = offset.saturating_add(1);
                continue;
            }

            let Some(batch) = self.batches.pop_front() else {
                // A batch keeps its last offset when compaction removes its last records, so the
                // position moves past them.
                if let Some(current) = self.current.take() {
                    self.next_fetch_offset = current.next_offset;
                }
                self.drain();
                return Ok(None);
            };

            self.current = None;
            self.last_epoch = (batch.partition_leader_epoch != NO_PARTITION_LEADER_EPOCH)
                .then_some(batch.partition_leader_epoch);

            let next_offset = batch
                .base_offset
                .checked_add(i64::from(batch.last_offset_delta))
                .and_then(|last_offset| last_offset.checked_add(1))
                .ok_or_else(|| {
                    format!(
                        "the last offset of the batch at {} overflows",
                        batch.base_offset
                    )
                })?;

            if batch.magic != MAGIC {
                return Err(format!(
                    "record batch at offsets {} to {} has unsupported magic {}",
                    batch.base_offset,
                    next_offset.saturating_sub(1),
                    batch.magic
                ));
            }

            if self.check_crcs && batch.computed_crc() != batch.crc {
                return Err(format!(
                    "record batch at offsets {} to {} is invalid: its CRC does not match its \
                     contents",
                    batch.base_offset,
                    next_offset.saturating_sub(1)
                ));
            }

            if self.isolation == IsolationLevel::ReadCommitted
                && batch.producer_id != NO_PRODUCER_ID
            {
                self.consume_aborted_transactions_up_to(next_offset.saturating_sub(1));

                if !batch.is_control()
                    && batch.is_transactional()
                    && self.aborted_producer_ids.contains(&batch.producer_id)
                {
                    self.next_fetch_offset = next_offset;
                    continue;
                }
            }

            let decoded = self.decode(&batch, next_offset.saturating_sub(1))?;

            if self.isolation == IsolationLevel::ReadCommitted
                && batch.producer_id != NO_PRODUCER_ID
                && contains_abort_marker(&decoded)?
            {
                _ = self.aborted_producer_ids.remove(&batch.producer_id);
            }

            self.current = Some(CurrentBatch {
                source: batch,
                batch: decoded,
                next_record: 0,
                next_offset,
            });
        }
    }

    /// Returns `batch` decoded, within the decoding budget of the consumer:
    /// `min(MAX_DECODED_BATCH_BYTES, max(configured budget, 16 × record data))`, where the
    /// record data is the batch's encoded records, `batch.record_data`, without its header.
    ///
    /// The budget grows with the record data, so that a large batch that a broker returns
    /// beyond `max.partition.fetch.bytes` still decodes, unless it compresses better than 16
    /// to 1 or decodes beyond the codec's limit of 100 MiB.
    ///
    /// A batch over the budget is not corrupt, so its error names the setting that raises the
    /// budget, and the batch's offsets, which a seek skips.
    fn decode(&self, batch: &deflated::Batch, last_offset: i64) -> Result<inflated::Batch, String> {
        let limit = self
            .max_decoded_batch_bytes
            .max(batch.record_data.len().saturating_mul(16))
            .min(MAX_DECODED_BATCH_BYTES);

        let records = batch.records_within(limit).map_err(|error| {
            format!(
                "record batch at offsets {} to {last_offset} failed to decode within {limit} \
                 bytes: 16 times the larger of max.partition.fetch.bytes and the batch's record \
                 data ({} bytes), at most 100 MiB: {error}",
                batch.base_offset,
                batch.record_data.len()
            )
        })?;

        Ok(inflated::Batch {
            base_offset: batch.base_offset,
            batch_length: batch.batch_length,
            partition_leader_epoch: batch.partition_leader_epoch,
            magic: batch.magic,
            crc: batch.crc,
            attributes: batch.attributes,
            last_offset_delta: batch.last_offset_delta,
            base_timestamp: batch.base_timestamp,
            max_timestamp: batch.max_timestamp,
            producer_id: batch.producer_id,
            producer_epoch: batch.producer_epoch,
            base_sequence: batch.base_sequence,
            records,
        })
    }

    /// Drops the decoded batch, and keeps its encoding to decode it again at the next read.
    /// The next read skips the records before the next fetch offset, as it skips those of any
    /// batch that starts before the fetch offset.
    pub(super) fn release_decoded(&mut self) {
        if let Some(current) = self.current.take() {
            self.batches.push_front(current.source);
        }
    }

    /// Moves each aborted transaction that starts at or before `offset` into the set of aborted
    /// producers.
    fn consume_aborted_transactions_up_to(&mut self, offset: i64) {
        while let Some(Reverse((first_offset, producer_id))) = self.aborted_transactions.peek()
            && *first_offset <= offset
        {
            _ = self.aborted_producer_ids.insert(*producer_id);
            _ = self.aborted_transactions.pop();
        }
    }
}

/// Returns whether `batch` is a control batch whose first record ends a transaction with an
/// abort, as Kafka's [`containsAbortMarker`] does. A control batch without records holds no
/// marker.
///
/// Returns an error for a first record whose key is not a control key, as Kafka's
/// [`ControlRecordType.parse`] throws for a missing or short key, or a negative version, so that
/// the consumer stops at the batch instead of skipping the producer's later records.
///
/// [`containsAbortMarker`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L379-L389
/// [`ControlRecordType.parse`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/record/ControlRecordType.java#L88-L101
fn contains_abort_marker(batch: &inflated::Batch) -> Result<bool, String> {
    if !batch.is_control() {
        return Ok(false);
    }

    let Some(record) = batch.records.first() else {
        return Ok(false);
    };

    let invalid = |reason: &str| {
        format!(
            "the control batch at offset {} is invalid: {reason}",
            batch.base_offset
        )
    };

    let key = record
        .key
        .clone()
        .ok_or_else(|| invalid("its first record has no key"))?;
    let marker = ControlBatch::try_from(key)
        .map_err(|error| invalid(&format!("its first record's key fails to decode: {error}")))?;

    if marker.version < 0 {
        return Err(invalid(&format!(
            "its first record's key has the version {}",
            marker.version
        )));
    }

    Ok(marker.is_abort())
}

fn consumer_record(
    partition: &Partition,
    batch: &inflated::Batch,
    record: &crate::record::Record,
    offset: i64,
    leader_epoch: Option<i32>,
) -> Result<ConsumerRecord, String> {
    let headers = record
        .headers
        .iter()
        .map(|header| {
            header
                .key
                .as_ref()
                .map(|key| {
                    (
                        String::from_utf8_lossy(key).into_owned(),
                        header.value.clone(),
                    )
                })
                .ok_or_else(|| format!("the record at offset {offset} has a null header key"))
        })
        .collect::<Result<Vec<(String, Option<Bytes>)>, String>>()?;

    Ok(ConsumerRecord {
        topic: partition.topic.clone(),
        partition: partition.index,
        offset,
        timestamp: batch.record_timestamp(record),
        timestamp_type: TimestampType::from(batch.attributes),
        key: record.key.clone(),
        value: record.value.clone(),
        headers,
        leader_epoch,
    })
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;
    use crate::{
        Error,
        consumer::classic::tests::{control, partition_data, records, tp, transactional},
        fetch_response::AbortedTransaction,
    };

    fn completed(
        batches: Vec<deflated::Batch>,
        aborted: Vec<AbortedTransaction>,
        isolation: IsolationLevel,
    ) -> CompletedFetch {
        CompletedFetch::new(
            tp(0),
            0,
            partition_data(0, batches, 100).aborted_transactions(Some(aborted)),
            isolation,
            true,
            MAX_DECODED_BATCH_BYTES,
        )
    }

    /// A transaction of producer 1 at offset 0, of three records and an abort marker.
    fn aborted_transaction() -> Result<Vec<deflated::Batch>, Error> {
        Ok(vec![
            transactional(0, 1, &["a", "b", "c"])?,
            control(3, 1, false)?,
        ])
    }

    fn aborted_by_producer_1() -> Vec<AbortedTransaction> {
        vec![AbortedTransaction::default().producer_id(1).first_offset(0)]
    }

    fn offsets(records: &[ConsumerRecord]) -> Vec<i64> {
        records.iter().map(|record| record.offset).collect()
    }

    /// Kafka's [`testSimple`]: a read returns at most the records that it asks for, and the
    /// fetch is consumed after the last.
    ///
    /// [`testSimple`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/CompletedFetchTest.java#L67-L92
    #[test]
    fn read_returns_at_most_the_records_asked_for() -> Result<(), Error> {
        let mut fetch = completed(
            vec![records(0, 10)?],
            Vec::new(),
            IsolationLevel::ReadUncommitted,
        );

        assert_eq!(vec![0, 1, 2, 3, 4], offsets(&fetch.fetch_records(5)?));
        assert_eq!(5, fetch.next_fetch_offset());
        assert_eq!(vec![5, 6, 7, 8, 9], offsets(&fetch.fetch_records(10)?));
        assert!(fetch.is_consumed());
        assert_eq!(10, fetch.next_fetch_offset());
        assert!(fetch.fetch_records(10)?.is_empty());
        Ok(())
    }

    /// Kafka's [`testAbortedTransactionRecordsRemoved`] and
    /// [`testCommittedTransactionRecordsIncluded`]: `read_committed` drops the records of an
    /// aborted transaction, and `read_uncommitted` keeps them.
    ///
    /// [`testAbortedTransactionRecordsRemoved`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/CompletedFetchTest.java#L94-L114
    /// [`testCommittedTransactionRecordsIncluded`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/CompletedFetchTest.java#L116-L128
    #[test]
    fn aborted_transaction_records_are_removed() -> Result<(), Error> {
        let mut fetch = completed(
            aborted_transaction()?,
            aborted_by_producer_1(),
            IsolationLevel::ReadCommitted,
        );
        assert!(fetch.fetch_records(10)?.is_empty());
        assert_eq!(4, fetch.next_fetch_offset());

        let mut fetch = completed(
            aborted_transaction()?,
            aborted_by_producer_1(),
            IsolationLevel::ReadUncommitted,
        );
        assert_eq!(vec![0, 1, 2], offsets(&fetch.fetch_records(10)?));

        let mut fetch = completed(
            vec![transactional(0, 1, &["a"])?, control(1, 1, true)?],
            Vec::new(),
            IsolationLevel::ReadCommitted,
        );
        assert_eq!(vec![0], offsets(&fetch.fetch_records(10)?));
        Ok(())
    }

    /// Kafka's [`testNoRecordsInFetch`]: a fetch without records is consumed at once, and
    /// keeps its offset.
    ///
    /// [`testNoRecordsInFetch`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/CompletedFetchTest.java#L147-L161
    #[test]
    fn fetch_without_records_returns_none() -> Result<(), Error> {
        let mut fetch = completed(Vec::new(), Vec::new(), IsolationLevel::ReadUncommitted);

        assert!(fetch.has_no_records());
        assert!(fetch.fetch_records(10)?.is_empty());
        assert!(fetch.is_consumed());
        assert_eq!(0, fetch.next_fetch_offset());
        Ok(())
    }

    /// Kafka's [`testCorruptedMessage`]: a corrupt batch fails each read at its offset.
    ///
    /// [`testCorruptedMessage`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/CompletedFetchTest.java#L163-L214
    #[test]
    fn corrupt_batch_fails_each_read() -> Result<(), Error> {
        let mut corrupt = records(0, 2)?;
        corrupt.crc ^= 1;
        let mut fetch = completed(vec![corrupt], Vec::new(), IsolationLevel::ReadUncommitted);

        for _ in 0..2 {
            assert_matches!(
                fetch.fetch_records(10),
                Err(ConsumerError::CorruptRecord { offset: 0, ref cause, .. })
                    if cause.contains("offsets 0 to 1")
            );
        }

        fetch.drain();
        assert!(fetch.fetch_records(10)?.is_empty());
        Ok(())
    }

    /// A control batch of producer 1 at `offset` whose first record has `key`.
    fn control_with_key(offset: i64, key: Option<Bytes>) -> Result<deflated::Batch, Error> {
        inflated::Batch::builder()
            .base_offset(offset)
            .producer_id(1)
            .producer_epoch(0)
            .attributes(
                crate::BatchAttribute::default()
                    .transaction(true)
                    .control(true)
                    .into(),
            )
            .record(
                crate::record::Record::builder()
                    .key(key)
                    .value(Some(Bytes::try_from(
                        crate::EndTransactionMarker::default(),
                    )?)),
            )
            .build()
            .and_then(deflated::Batch::try_from)
    }

    /// A `read_committed` fetch stops at a control batch whose key is not a control key, as
    /// Kafka's `ControlRecordType.parse` throws, instead of leaving the producer aborted and
    /// skipping its committed records after the batch.
    #[test]
    fn malformed_control_key_is_corrupt() -> Result<(), Error> {
        let negative_version = Bytes::try_from(ControlBatch::default().abort().version(-1))?;

        for key in [None, Some(Bytes::from_static(&[0])), Some(negative_version)] {
            let mut fetch = completed(
                vec![
                    transactional(0, 1, &["a"])?,
                    control_with_key(1, key.clone())?,
                    transactional(2, 1, &["c"])?,
                ],
                aborted_by_producer_1(),
                IsolationLevel::ReadCommitted,
            );

            assert_matches!(
                fetch.fetch_records(10),
                Err(ConsumerError::CorruptRecord { ref cause, .. })
                    if cause.contains("control batch at offset 1"),
                "{key:?}"
            );
        }
        Ok(())
    }

    /// A fetch that releases its decoded batch keeps none, and returns the rest of the batch
    /// from its next fetch offset after it decodes the batch again.
    #[test]
    fn released_batch_continues_from_the_next_fetch_offset() -> Result<(), Error> {
        let mut fetch = completed(
            vec![records(0, 3)?],
            Vec::new(),
            IsolationLevel::ReadUncommitted,
        );
        assert_eq!(vec![0], offsets(&fetch.fetch_records(1)?));

        fetch.release_decoded();
        assert!(fetch.current.is_none());

        assert_eq!(vec![1, 2], offsets(&fetch.fetch_records(10)?));
        Ok(())
    }

    /// A record with a null header key is corrupt, as in Kafka's `DefaultRecord`.
    #[test]
    fn null_header_key_is_corrupt() -> Result<(), Error> {
        let batch = inflated::Batch::builder()
            .record(
                crate::record::Record::builder()
                    .value(Some(Bytes::from_static(b"v")))
                    .header(crate::record::Header::builder().value(Bytes::from_static(b"h"))),
            )
            .build()
            .and_then(deflated::Batch::try_from)?;
        let mut fetch = completed(vec![batch], Vec::new(), IsolationLevel::ReadUncommitted);

        assert_matches!(
            fetch.fetch_records(10),
            Err(ConsumerError::CorruptRecord { offset: 0, .. })
        );
        Ok(())
    }
}
