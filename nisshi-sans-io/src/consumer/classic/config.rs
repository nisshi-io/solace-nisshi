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

use std::time::Duration;

use crate::{
    Error, IsolationLevel,
    consumer::{
        classic::ConsumerError,
        member::{MemberConfig, config::milliseconds},
    },
    record::MAX_DECODED_BATCH_BYTES,
};

/// Where a consumer starts to read a partition that has no position: Kafka's
/// `OffsetResetStrategy`, without its `none`.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum OffsetResetStrategy {
    /// The first offset of the partition.
    Earliest,
    /// The offset after the last record of the partition.
    Latest,
}

impl OffsetResetStrategy {
    /// Returns the timestamp that a ListOffsets request sends for the strategy, as Kafka's
    /// [`ListOffsetsRequest`] defines it.
    ///
    /// [`ListOffsetsRequest`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/ListOffsetsRequest.java#L41-L42
    pub(super) fn timestamp(self) -> i64 {
        match self {
            Self::Earliest => -2,
            Self::Latest => -1,
        }
    }
}

/// The configuration of a classic consumer: the settings of its group membership in `member`,
/// and those of fetching and committing offsets.
///
/// [`ConsumerConfig::new`] gives each field the default of Kafka's consumer configuration of
/// the same name.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct ConsumerConfig {
    /// The settings of the group membership, and the settings of every request:
    /// `request.timeout.ms`, `retry.backoff.ms`, `retry.backoff.max.ms` and
    /// `allow.auto.create.topics`.
    ///
    /// An empty `member.group_id` is Kafka's null `group.id`: the consumer then has no group,
    /// and assigns its partitions itself.
    pub member: MemberConfig,
    /// `fetch.min.bytes`.
    pub fetch_min_bytes: i32,
    /// `fetch.max.bytes`.
    pub fetch_max_bytes: i32,
    /// `fetch.max.wait.ms`.
    pub fetch_max_wait: Duration,
    /// `max.partition.fetch.bytes`.
    pub max_partition_fetch_bytes: i32,
    /// `max.poll.records`, which must be at least 1.
    pub max_poll_records: usize,
    /// `auto.offset.reset`, where `None` is Kafka's `none`.
    pub auto_offset_reset: Option<OffsetResetStrategy>,
    /// `enable.auto.commit`, which a consumer without a group must not set.
    pub enable_auto_commit: bool,
    /// `auto.commit.interval.ms`.
    pub auto_commit_interval: Duration,
    /// `isolation.level`.
    pub isolation_level: IsolationLevel,
    /// `check.crcs`.
    pub check_crcs: bool,
    /// `default.api.timeout.ms`.
    pub default_api_timeout: Duration,
    /// `metadata.max.age.ms`: the age at which the consumer refreshes its metadata, also when
    /// nothing else asks for a refresh.
    pub metadata_max_age: Duration,
    /// `client.rack`, which must be empty.
    ///
    /// A broker with a `replica.selector.class` answers a fetch from a consumer in a rack with
    /// the replica to read from instead, and Kafka's consumer then fetches from that replica.
    /// This consumer always fetches from the leader, which then returns no records, so it
    /// refuses a rack rather than stall.
    pub client_rack: String,
    /// `reconnect.backoff.ms`: how long the consumer sends nothing to a broker after a request
    /// to it failed, doubled with each failure.
    pub reconnect_backoff: Duration,
    /// `reconnect.backoff.max.ms`.
    pub reconnect_backoff_max: Duration,
}

impl ConsumerConfig {
    /// Returns the configuration of a consumer in the group `group_id`, or of a consumer
    /// without a group for `None` or an empty id, with Kafka's defaults.
    ///
    /// The defaults are those of Kafka's [`ConsumerConfig`]. Without a group, auto-commit is
    /// off, as Kafka [turns it off].
    ///
    /// [`ConsumerConfig`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L403-L634
    /// [turns it off]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L711-L722
    pub fn new(group_id: Option<String>) -> Self {
        // An empty group id is no group, as `group_id` reads it, so auto-commit is off for it.
        let group_id = group_id.filter(|group_id| !group_id.is_empty());
        let enable_auto_commit = group_id.is_some();

        Self {
            member: MemberConfig::new(group_id.unwrap_or_default()),
            fetch_min_bytes: 1,
            fetch_max_bytes: 52_428_800,
            fetch_max_wait: Duration::from_millis(500),
            max_partition_fetch_bytes: 1_048_576,
            max_poll_records: 500,
            auto_offset_reset: Some(OffsetResetStrategy::Latest),
            enable_auto_commit,
            auto_commit_interval: Duration::from_secs(5),
            isolation_level: IsolationLevel::ReadUncommitted,
            check_crcs: true,
            default_api_timeout: Duration::from_secs(60),
            metadata_max_age: Duration::from_secs(300),
            client_rack: String::new(),
            reconnect_backoff: Duration::from_millis(50),
            reconnect_backoff_max: Duration::from_secs(1),
        }
    }

    /// Returns how many bytes the consumer decodes from one record batch: 16 times
    /// `max.partition.fetch.bytes`, and at most the limit of the record codec.
    ///
    /// Kafka decompresses a batch as a stream, so its memory does not grow with the ratio of
    /// the compression. This consumer decodes a whole batch at once, so it bounds that
    /// memory instead, and refuses a batch that decodes to more. A batch whose record data
    /// alone exceeds the bound can still decode, because the consumer raises the bound to 16
    /// times the batch's record data, so that a fetch of one large batch, which Kafka's broker
    /// returns beyond `max.partition.fetch.bytes`, makes progress.
    pub(super) fn max_decoded_batch_bytes(&self) -> usize {
        usize::try_from(self.max_partition_fetch_bytes)
            .unwrap_or_default()
            .saturating_mul(16)
            .min(MAX_DECODED_BATCH_BYTES)
    }

    /// Returns the group id, or `None` for a consumer without a group.
    pub fn group_id(&self) -> Option<&str> {
        Some(self.member.group_id.as_str()).filter(|group_id| !group_id.is_empty())
    }

    /// Returns `Ok` for a configuration that a consumer can use, as Kafka checks it.
    pub(super) fn validate(&self) -> Result<(), Error> {
        if self.group_id().is_some() {
            _ = self.member.validate()?;
        } else if self.enable_auto_commit {
            return Err(ConsumerError::AutoCommitWithoutGroup.into());
        }

        for (name, value) in [
            ("fetch.min.bytes", self.fetch_min_bytes),
            ("fetch.max.bytes", self.fetch_max_bytes),
            ("max.partition.fetch.bytes", self.max_partition_fetch_bytes),
        ] {
            if value < 0 {
                return Err(ConsumerError::NegativeSetting(name).into());
            }
        }

        if !self.client_rack.is_empty() {
            return Err(ConsumerError::ClientRackUnsupported.into());
        }

        if self.max_poll_records == 0 {
            return Err(ConsumerError::NoPollRecords.into());
        }

        for (name, duration) in [
            ("fetch.max.wait.ms", self.fetch_max_wait),
            ("auto.commit.interval.ms", self.auto_commit_interval),
            ("default.api.timeout.ms", self.default_api_timeout),
            ("metadata.max.age.ms", self.metadata_max_age),
            ("request.timeout.ms", self.member.request_timeout),
            ("retry.backoff.ms", self.member.retry_backoff),
            ("retry.backoff.max.ms", self.member.retry_backoff_max),
            ("close timeout", self.member.close_timeout),
            ("reconnect.backoff.ms", self.reconnect_backoff),
            ("reconnect.backoff.max.ms", self.reconnect_backoff_max),
        ] {
            _ = milliseconds(name, duration)?;
        }

        Ok(())
    }
}
