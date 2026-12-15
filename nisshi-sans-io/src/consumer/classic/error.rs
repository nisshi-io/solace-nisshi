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

use std::collections::{BTreeMap, BTreeSet};

use crate::{ErrorCode, consumer::member::Partition};

/// Why a consumer refused a call or its configuration, or stopped on a response.
///
/// Each variant names the Java exception that Kafka's consumer throws in its place.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum ConsumerError {
    /// A response of `api` carried `error`, which Kafka's consumer raises to the application.
    #[error("{api} response: {error:?} ({code}): {error}", code = i16::from(*error))]
    Response { api: &'static str, error: ErrorCode },
    /// The error of `partition` in a response of `api`, which Kafka's consumer raises to the
    /// application.
    #[error("{api} response for {partition}: {error:?} ({code}): {error}", code = i16::from(*error))]
    PartitionResponse {
        api: &'static str,
        partition: Partition,
        error: ErrorCode,
    },
    /// Kafka's `TopicAuthorizationException`.
    #[error("not authorized to access topics: {0:?}")]
    TopicAuthorization(BTreeSet<String>),
    /// Kafka's `NoOffsetForPartitionException`: these partitions have no position, and
    /// `auto.offset.reset` is `none`.
    #[error("undefined offset with no reset policy for partitions: {0:?}")]
    NoOffsetForPartition(BTreeSet<Partition>),
    /// Kafka's `OffsetOutOfRangeException`: the fetch position is out of range, and
    /// `auto.offset.reset` is `none`.
    #[error("fetch positions out of range with no reset policy: {0:?}")]
    OffsetOutOfRange(BTreeMap<Partition, i64>),
    /// The coordinator does not know a partition whose committed offset the consumer fetched.
    #[error("topic or partition {0} does not exist")]
    UnknownTopicOrPartition(Partition),
    /// The consumer failed to read `partition` at `offset`, its position. `cause` names what
    /// failed: a record, or a whole batch with its offsets, such as one whose CRC does not
    /// match, which fails at each of its records. A seek past what `cause` names continues the
    /// consumption, as Kafka's `RecordDeserializationException` and `KafkaException` advise.
    #[error(
        "received exception when fetching the next record from {partition} at position \
         {offset}: {cause}. If needed, please seek past the record or batch that failed to \
         continue consumption"
    )]
    CorruptRecord {
        partition: Partition,
        offset: i64,
        cause: String,
    },
    /// A fetch response carried `CORRUPT_MESSAGE` for `partition`.
    #[error(
        "encountered corrupt message when fetching offset {offset} for topic-partition {partition}"
    )]
    CorruptMessage { partition: Partition, offset: i64 },
    /// Kafka's `IllegalStateException` for a fetch error that it does not expect.
    #[error(
        "unexpected error code {error:?} while fetching at offset {offset} from topic-partition \
         {partition}"
    )]
    UnexpectedFetchError {
        partition: Partition,
        offset: i64,
        error: ErrorCode,
    },
    /// Kafka's `IllegalStateException` for a poll without a subscription or an assignment.
    #[error("consumer is not subscribed to any topics or assigned any partitions")]
    NotSubscribed,
    /// Kafka's `IllegalStateException` for an operation on a partition that the consumer does
    /// not own.
    #[error("no current assignment for partition {0}")]
    NotAssigned(Partition),
    /// Kafka's `IllegalStateException` for a subscription while partitions are assigned by
    /// hand, or the reverse.
    #[error("subscription to topics, partitions and pattern are mutually exclusive")]
    SubscriptionsMutuallyExclusive,
    /// Kafka's `IllegalArgumentException` for a topic name that is empty or blank.
    #[error("topic name is empty or blank")]
    BlankTopic,
    /// Kafka's `IllegalArgumentException` for a negative offset.
    #[error("invalid negative offset {0}")]
    NegativeOffset(i64),
    /// Kafka's `InvalidGroupIdException`: the operation needs a group, and the consumer has none.
    #[error("to use the group management or offset commit APIs, you must provide a valid group.id")]
    NoGroupId,
    /// Kafka's `InvalidConfigurationException` for auto-commit without a group.
    #[error("enable.auto.commit cannot be set to true when no group.id is configured")]
    AutoCommitWithoutGroup,
    /// Kafka's `ConfigException` for a negative size.
    #[error("{0} must not be negative")]
    NegativeSetting(&'static str),
    /// A `client.rack` that is not empty: the consumer cannot fetch from the follower that a
    /// broker prefers for the rack, so it refuses the setting.
    #[error("client.rack is not supported: the consumer fetches only from partition leaders")]
    ClientRackUnsupported,
    /// A timeout too long for the consumer to compute its deadline.
    #[error("the timeout {0:?} is too long")]
    TimeoutTooLong(std::time::Duration),
    /// Kafka's `InvalidTopicException`: a Metadata response refused these topic names.
    #[error("invalid topics: {0:?}")]
    InvalidTopics(BTreeSet<String>),
    /// An OffsetFetch response that has results by group, but none for the consumer's group.
    #[error("the OffsetFetch response has no result for the group {0}")]
    GroupMissingFromResponse(String),
    /// Kafka's `ConfigException` for `max.poll.records` of 0.
    #[error("max.poll.records must be at least 1")]
    NoPollRecords,
    /// Kafka's `CommitFailedException`: the member is no longer in the generation of the
    /// commit, so another member may own the partitions.
    #[error("commit cannot be completed since the consumer is not part of an active group")]
    CommitFailed,
    /// Kafka's `RebalanceInProgressException`: the group rebalances, and a commit after the
    /// rebalance may succeed.
    #[error("commit cannot be completed since the group is rebalancing")]
    RebalanceInProgress,
    /// Kafka's `FencedInstanceIdException`: another consumer with the same group instance id
    /// joined the group.
    #[error("the group instance id of this consumer is fenced by another consumer")]
    FencedInstanceId,
    /// Kafka's `RetriableCommitFailedException`: an asynchronous commit failed with a
    /// retriable error, or, for `None`, without a response.
    #[error("asynchronous commit failed with a retriable error: {}", cause(.0))]
    RetriableCommitFailed(Option<ErrorCode>),
    /// Kafka's `TimeoutException`: `operation` did not end before its timeout. `last_error` is
    /// the error of its last attempt, or `None` for an attempt without a response.
    #[error("{operation} timed out, after {}", cause(.last_error))]
    TimedOut {
        operation: &'static str,
        last_error: Option<ErrorCode>,
    },
    /// The driver answered a request with the response of another API.
    #[error("expected a response to {expected}, received {received}")]
    UnexpectedResponse {
        expected: &'static str,
        received: &'static str,
    },
    /// Kafka's `IllegalStateException` for a call after `close`.
    #[error("this consumer has already been closed")]
    Closed,
}

/// Returns the cause of a failed attempt: its error, or that it had no response.
fn cause(error: &Option<ErrorCode>) -> String {
    match error {
        Some(error) => format!("{error:?} ({})", i16::from(*error)),
        None => "no response".into(),
    }
}
