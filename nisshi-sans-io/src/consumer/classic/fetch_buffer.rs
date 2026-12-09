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

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use tracing::{debug, info, warn};

use crate::{
    ErrorCode,
    consumer::{
        classic::{
            ConsumerError, ConsumerRecord,
            completed_fetch::CompletedFetch,
            subscription::{FetchPosition, Subscriptions},
        },
        member::Partition,
    },
};

/// The completed fetches that a consumer has not returned yet, in the order of their responses:
/// Kafka's [`FetchBuffer`], with the collection of Kafka's [`FetchCollector`].
///
/// The consumer fetches a partition only while the buffer holds no data for it, so the buffer
/// holds at most one completed fetch for each assigned partition.
///
/// [`FetchBuffer`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchBuffer.java
/// [`FetchCollector`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java
#[derive(Debug, Default)]
pub(super) struct FetchBuffer {
    completed: VecDeque<CompletedFetch>,
    next_in_line: Option<CompletedFetch>,
    /// The partitions whose data the buffer holds and the consumer has not returned. Each
    /// change of `completed` or `next_in_line` updates it, so that a fetch finds the partitions
    /// to ask for without a scan of the buffer for each.
    buffered: BTreeSet<Partition>,
}

/// What one collection from a fetch buffer returns.
#[derive(Debug, Default)]
pub(super) struct Collected {
    pub(super) records: Vec<ConsumerRecord>,
    /// The error that ended the collection before it returned a record. An error after a
    /// record waits for the next collection, as Kafka's `collectFetch` defers it.
    pub(super) error: Option<ConsumerError>,
    /// Set when a partition error asks for fresh metadata.
    pub(super) metadata_update_needed: bool,
}

impl FetchBuffer {
    pub(super) fn add(&mut self, completed: CompletedFetch) {
        _ = self.buffered.insert(completed.partition.clone());
        self.completed.push_back(completed);
    }

    /// Returns whether the buffer holds data of `partition` that the consumer has not returned.
    pub(super) fn has_data_for(&self, partition: &Partition) -> bool {
        self.buffered.contains(partition)
    }

    fn refresh_buffered(&mut self) {
        self.buffered = self
            .completed
            .iter()
            .chain(self.next_in_line.iter())
            .filter(|completed| !completed.is_consumed())
            .map(|completed| completed.partition.clone())
            .collect();
    }

    /// Drops the data of each partition that `keep` refuses.
    pub(super) fn retain(&mut self, keep: impl Fn(&Partition) -> bool) {
        self.completed
            .retain(|completed| keep(&completed.partition));
        if self
            .next_in_line
            .as_ref()
            .is_some_and(|completed| !keep(&completed.partition))
        {
            self.next_in_line = None;
        }
        self.refresh_buffered();
    }

    pub(super) fn clear(&mut self) {
        self.completed.clear();
        self.next_in_line = None;
        self.buffered.clear();
    }

    /// Returns up to `maximum` records, and moves the position of each partition past the
    /// records that it returns, as Kafka's [`collectFetch`] does.
    ///
    /// [`collectFetch`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L94-L150
    pub(super) fn collect(
        &mut self,
        subscriptions: &mut Subscriptions,
        maximum: usize,
    ) -> Collected {
        let mut collected = Collected::default();
        let mut paused = Vec::new();

        while collected.records.len() < maximum {
            let consumed = self
                .next_in_line
                .as_ref()
                .is_none_or(CompletedFetch::is_consumed);

            if consumed {
                let Some(mut head) = self.completed.pop_front() else {
                    break;
                };

                if head.initialized {
                    self.next_in_line = Some(head);
                    continue;
                }

                match initialize(
                    &mut head,
                    subscriptions,
                    &mut collected.metadata_update_needed,
                ) {
                    Ok(true) => self.next_in_line = Some(head),
                    Ok(false) => self.next_in_line = None,
                    Err(error) => {
                        // Kafka drops a fetch that failed to initialize only when it holds no
                        // records and the collection has returned none, so that a fetch with
                        // records fails again on the next poll.
                        if !(collected.records.is_empty() && head.has_no_records()) {
                            self.completed.push_front(head);
                        }
                        if collected.records.is_empty() {
                            collected.error = Some(error);
                        }
                        break;
                    }
                }
            } else if let Some(mut next_in_line) = self
                .next_in_line
                .take_if(|next_in_line| subscriptions.is_paused(&next_in_line.partition))
            {
                debug!(
                    partition = %next_in_line.partition,
                    "skipping the fetched records of a paused partition"
                );
                // The consumer keeps the encoded batch of a paused partition only, so that the
                // fetches of many paused partitions do not hold many decoded batches.
                next_in_line.release_decoded();
                paused.push(next_in_line);
            } else if let Some(next_in_line) = self.next_in_line.as_mut() {
                let remaining = maximum.saturating_sub(collected.records.len());
                match fetch_records(next_in_line, subscriptions, remaining) {
                    Ok(records) => collected.records.extend(records),
                    Err(error) => {
                        if collected.records.is_empty() {
                            collected.error = Some(error);
                        }
                        break;
                    }
                }
            }
        }

        self.completed.extend(paused);
        self.refresh_buffered();
        collected
    }
}

/// Returns the records of `completed` that the application sees next, up to `maximum`, and
/// moves the position of the partition past them, as Kafka's `fetchRecords` does.
fn fetch_records(
    completed: &mut CompletedFetch,
    subscriptions: &mut Subscriptions,
    maximum: usize,
) -> Result<Vec<ConsumerRecord>, ConsumerError> {
    let partition = completed.partition.clone();

    let position = subscriptions
        .is_fetchable(&partition)
        .then(|| subscriptions.position(&partition))
        .flatten();

    match position {
        Some(position) if completed.next_fetch_offset() == position.offset => {
            let records = completed.fetch_records(maximum)?;

            if completed.next_fetch_offset() > position.offset {
                subscriptions.seek(
                    &partition,
                    FetchPosition {
                        offset: completed.next_fetch_offset(),
                        offset_epoch: completed.last_epoch(),
                    },
                );
            }

            if completed.is_consumed() {
                moved_after_drain(completed, subscriptions);
            }

            return Ok(records);
        }

        Some(position) => debug!(
            %partition,
            fetched = completed.next_fetch_offset(),
            position = position.offset,
            "ignoring fetched records, because the position has moved"
        ),

        None => debug!(
            %partition,
            "ignoring fetched records of a partition that is not fetchable"
        ),
    }

    completed.drain();
    moved_after_drain(completed, subscriptions);
    Ok(Vec::new())
}

/// Moves the partition of a drained fetch to the end of the order of fetching when the fetch
/// returned records, as Kafka's `drain` does, so that the next fetch serves the other
/// partitions first.
fn moved_after_drain(completed: &mut CompletedFetch, subscriptions: &mut Subscriptions) {
    if completed.records_read() > 0 && !completed.moved_to_end {
        completed.moved_to_end = true;
        subscriptions.move_to_end(&completed.partition);
    }
}

/// Prepares `completed` to return records, as Kafka's [`initialize`] does.
///
/// Returns `Ok(false)` for a fetch that the consumer drops, and an error for a partition error
/// that Kafka raises to the application.
///
/// [`initialize`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L216-L244
fn initialize(
    completed: &mut CompletedFetch,
    subscriptions: &mut Subscriptions,
    metadata_update_needed: &mut bool,
) -> Result<bool, ConsumerError> {
    let partition = completed.partition.clone();
    let error = ErrorCode::try_from(completed.error_code).unwrap_or(ErrorCode::UnknownServerError);

    if error != ErrorCode::None {
        subscriptions.move_to_end(&partition);
    }

    if !subscriptions.has_valid_position(&partition) {
        debug!(%partition, "ignoring fetched records of a partition without a valid position");
        return Ok(false);
    }

    if error == ErrorCode::None {
        return Ok(initialize_success(completed, subscriptions));
    }

    let fetch_offset = completed.fetch_offset;

    match error {
        ErrorCode::NotLeaderOrFollower
        | ErrorCode::ReplicaNotAvailable
        | ErrorCode::KafkaStorageError
        | ErrorCode::FencedLeaderEpoch
        | ErrorCode::OffsetNotAvailable => {
            debug!(%partition, ?error, "fetch failed");
            *metadata_update_needed = true;
            Ok(false)
        }

        ErrorCode::UnknownTopicOrPartition
        | ErrorCode::UnknownTopicId
        | ErrorCode::InconsistentTopicId => {
            warn!(%partition, ?error, "fetch failed");
            *metadata_update_needed = true;
            Ok(false)
        }

        ErrorCode::OffsetOutOfRange => {
            match subscriptions.position(&partition) {
                Some(position) if position.offset == fetch_offset => {
                    if let Some(strategy) = subscriptions.default_reset() {
                        info!(%partition, offset = fetch_offset, "fetch position is out of range, resetting");
                        subscriptions.reset(&partition, strategy);
                    } else {
                        return Err(ConsumerError::OffsetOutOfRange(BTreeMap::from([(
                            partition,
                            fetch_offset,
                        )])));
                    }
                }
                _ => debug!(%partition, "discarding a stale out of range error"),
            }
            Ok(false)
        }

        ErrorCode::TopicAuthorizationFailed => {
            warn!(%partition, "not authorized to read from the partition");
            Err(ConsumerError::TopicAuthorization(BTreeSet::from([
                partition.topic,
            ])))
        }

        ErrorCode::UnknownLeaderEpoch => {
            debug!(%partition, "fetch failed with an unknown leader epoch");
            Ok(false)
        }

        ErrorCode::UnknownServerError => {
            warn!(%partition, offset = fetch_offset, "unknown server error while fetching");
            Ok(false)
        }

        ErrorCode::CorruptMessage => Err(ConsumerError::CorruptMessage {
            partition,
            offset: fetch_offset,
        }),

        error => Err(ConsumerError::UnexpectedFetchError {
            partition,
            offset: fetch_offset,
            error,
        }),
    }
}

/// Takes the offsets of a successful fetch, and returns whether its records are still wanted.
fn initialize_success(completed: &mut CompletedFetch, subscriptions: &mut Subscriptions) -> bool {
    let partition = completed.partition.clone();

    let Some(state) = subscriptions.state_mut(&partition).filter(|state| {
        state
            .position
            .is_some_and(|position| position.offset == completed.fetch_offset)
    }) else {
        debug!(%partition, "discarding a stale fetch response");
        return false;
    };

    if completed.high_watermark >= 0 {
        state.high_watermark = Some(completed.high_watermark);
        state.end_offset_requested = false;
    }

    if completed.log_start_offset >= 0 {
        state.log_start_offset = Some(completed.log_start_offset);
    }

    if completed.last_stable_offset >= 0 {
        state.last_stable_offset = Some(completed.last_stable_offset);
        state.end_offset_requested = false;
    }

    completed.initialized = true;
    true
}
