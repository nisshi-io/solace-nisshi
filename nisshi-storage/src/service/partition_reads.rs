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

use nisshi_sans_io::ErrorCode;
use tokio::time::{Duration, Instant};
use tracing::{debug, error, warn};

use super::{
    PARTITION_SAMPLE,
    read_deadline::{
        DESCRIBE_PRODUCERS_READ_DEADLINE, LIST_OFFSETS_READ_DEADLINE,
        OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE, TimedOut,
    },
    read_share::ClientIdentity,
};
use crate::{Error, Result, StorageOperation, Topition, service};

#[derive(Clone, Copy, Debug)]
pub(super) enum ReadRequest {
    ListOffsets,
    DescribeProducers,
    OffsetForLeaderEpoch,
}

impl ReadRequest {
    fn timeout(self) -> Duration {
        match self {
            Self::ListOffsets => LIST_OFFSETS_READ_DEADLINE,
            Self::DescribeProducers => DESCRIBE_PRODUCERS_READ_DEADLINE,
            Self::OffsetForLeaderEpoch => OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE,
        }
    }
}

struct FailedPartitions<C> {
    count: usize,
    sample: Vec<(Topition, C)>,
}

impl<C> Default for FailedPartitions<C> {
    fn default() -> Self {
        Self {
            count: 0,
            sample: Vec::new(),
        }
    }
}

impl<C: Copy> FailedPartitions<C> {
    fn record(&mut self, partitions: impl ExactSizeIterator<Item = Topition>, cause: C) {
        self.count += partitions.len();
        self.sample.extend(
            partitions
                .take(PARTITION_SAMPLE - self.sample.len())
                .map(|partition| (partition, cause)),
        );
    }
}

/// The deadline and failures of one request's concurrent partition reads.
///
/// Each read needs its own timer at the same deadline. A single timer around the whole request
/// would discard the answers that arrived before the deadline.
pub(super) struct PartitionReads {
    request: ReadRequest,
    started_at: Instant,
    failed: FailedPartitions<(StorageOperation, ErrorCode)>,
    first_error: Option<Error>,
    timed_out: FailedPartitions<TimedOut>,
    first_timeout: Option<TimedOut>,
    reading: usize,
    queued: usize,
    not_started: usize,
}

impl PartitionReads {
    pub(super) fn new(request: ReadRequest) -> Self {
        Self {
            request,
            started_at: Instant::now(),
            failed: FailedPartitions::default(),
            first_error: None,
            timed_out: FailedPartitions::default(),
            first_timeout: None,
            reading: 0,
            queued: 0,
            not_started: 0,
        }
    }

    pub(super) fn deadline(&self) -> Instant {
        self.started_at + self.request.timeout()
    }

    /// Returns the read's answer or the error code for every partition it covers.
    /// A failed metadata read counts once for every requested partition of its topic.
    pub(super) fn outcome<T>(
        &mut self,
        operation: StorageOperation,
        read: Result<Result<T>, TimedOut>,
        partitions: impl ExactSizeIterator<Item = Topition> + Clone,
    ) -> Result<T, ErrorCode> {
        match read {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(error)) => {
                let error_code = service::storage_error_code(&error);
                debug!(
                    request = ?self.request,
                    %operation,
                    topition = ?partitions.clone().next(),
                    ?error,
                    ?error_code,
                    "partition read failed"
                );
                self.failed.record(partitions, (operation, error_code));
                _ = self.first_error.get_or_insert(error);
                Err(error_code)
            }
            Err(reason) => {
                match reason {
                    TimedOut::Reading => self.reading += partitions.len(),
                    TimedOut::Queued(_) => self.queued += partitions.len(),
                    TimedOut::NotStarted => self.not_started += partitions.len(),
                }
                self.timed_out.record(partitions, reason);
                _ = self.first_timeout.get_or_insert(reason);
                Err(ErrorCode::RequestTimedOut)
            }
        }
    }

    /// Reports each kind of failure once per request so retries during an outage do not log
    /// a warning for every partition.
    pub(super) fn report(self, partitions: usize) {
        if let Some(first_timeout) = self.first_timeout {
            let client = ClientIdentity::current();
            warn!(
                request = ?self.request,
                client_id = ?client.as_ref().and_then(ClientIdentity::client_id),
                principal = ?client.as_ref().and_then(ClientIdentity::principal),
                deadline = ?self.request.timeout(),
                elapsed = ?self.started_at.elapsed(),
                timed_out = self.timed_out.count,
                partitions,
                reading = self.reading,
                queued = self.queued,
                not_started = self.not_started,
                sample = ?self.timed_out.sample,
                ?first_timeout,
                "partition reads timed out"
            );
        }
        if let Some(first_error) = self.first_error {
            match self.request {
                ReadRequest::ListOffsets => error!(
                    failed = self.failed.count,
                    partitions,
                    sample = ?self.failed.sample,
                    ?first_error,
                    "list offsets answered an error for partitions whose storage read failed"
                ),
                ReadRequest::DescribeProducers | ReadRequest::OffsetForLeaderEpoch => warn!(
                    request = ?self.request,
                    failed = self.failed.count,
                    partitions,
                    sample = ?self.failed.sample,
                    ?first_error,
                    "partition reads failed"
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::Level;
    use tracing_subscriber::layer::SubscriberExt as _;

    use super::*;
    use crate::service::read_deadline::ReadWait;

    #[derive(Clone, Default)]
    struct Reports(Arc<Mutex<Vec<Level>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Reports {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _context: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let level = *event.metadata().level();
            if matches!(level, Level::WARN | Level::ERROR) {
                self.0.lock().unwrap().push(level);
            }
        }
    }

    #[test]
    fn one_report_per_request_for_timeouts_and_one_for_storage_errors() {
        for (request, operation, failure_level) in [
            (
                ReadRequest::ListOffsets,
                StorageOperation::ListOffsets,
                Level::ERROR,
            ),
            (
                ReadRequest::DescribeProducers,
                StorageOperation::DescribeProducers,
                Level::WARN,
            ),
            (
                ReadRequest::OffsetForLeaderEpoch,
                StorageOperation::CurrentOffsetStage,
                Level::WARN,
            ),
        ] {
            let reports = Reports::default();
            let _guard = tracing::subscriber::set_default(
                tracing_subscriber::registry().with(reports.clone()),
            );
            let mut reads = PartitionReads::new(request);
            let partition = std::iter::once(Topition::new("t", 0));
            for reason in [
                TimedOut::Reading,
                TimedOut::NotStarted,
                TimedOut::Queued(ReadWait::EngineReadLimit),
            ] {
                _ = reads.outcome::<()>(operation, Err(reason), partition.clone());
                _ = reads.outcome::<()>(
                    operation,
                    Ok(Err(Error::Api(ErrorCode::KafkaStorageError))),
                    partition.clone(),
                );
            }
            assert_eq!(1, reads.reading);
            assert_eq!(1, reads.queued);
            assert_eq!(1, reads.not_started);
            reads.report(6);
            PartitionReads::new(request).report(0);
            assert_eq!(
                &[Level::WARN, failure_level],
                reports.0.lock().unwrap().as_slice()
            );
        }
    }

    #[test]
    fn failed_reads_keep_only_a_sample_and_the_first_cause() {
        let mut failures = PartitionReads::new(ReadRequest::OffsetForLeaderEpoch);
        let partitions = (0..20).map(|index| Topition::new("t", index));
        let timed_out = failures.outcome::<()>(
            StorageOperation::Metadata,
            Err(TimedOut::Reading),
            partitions.clone(),
        );
        assert_eq!(Err(ErrorCode::RequestTimedOut), timed_out);
        let failed = failures.outcome::<()>(
            StorageOperation::Metadata,
            Ok(Err(Error::Api(ErrorCode::KafkaStorageError))),
            partitions.clone(),
        );
        assert_eq!(Err(ErrorCode::KafkaStorageError), failed);

        let extra = std::iter::once(Topition::new("other", 0));
        _ = failures.outcome::<()>(
            StorageOperation::Metadata,
            Err(TimedOut::NotStarted),
            extra.clone(),
        );
        _ = failures.outcome::<()>(
            StorageOperation::Metadata,
            Ok(Err(Error::Api(ErrorCode::UnknownServerError))),
            extra,
        );

        let sample = partitions.take(PARTITION_SAMPLE);
        assert_eq!(21, failures.failed.count);
        assert_eq!(
            sample
                .clone()
                .map(|partition| (
                    partition,
                    (StorageOperation::Metadata, ErrorCode::KafkaStorageError)
                ))
                .collect::<Vec<_>>(),
            failures.failed.sample
        );
        assert_eq!(21, failures.timed_out.count);
        assert_eq!(
            sample
                .map(|partition| (partition, TimedOut::Reading))
                .collect::<Vec<_>>(),
            failures.timed_out.sample
        );
        std::assert_matches!(failures.first_timeout, Some(TimedOut::Reading));
        std::assert_matches!(
            failures.first_error,
            Some(Error::Api(ErrorCode::KafkaStorageError))
        );
    }
}
