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

//! The errors of rust-rdkafka's `rdkafka::error`, and how each error of `nisshi_client`
//! becomes one. The [crate documentation][crate#errors] gives the mapping.

use std::{error::Error, ffi, fmt};

use nisshi_sans_io::consumer::{classic::ConsumerError, member::MemberError};
use tracing::{debug, warn};

use crate::types::RDKafkaConfRes;
pub use crate::types::RDKafkaErrorCode;

/// The result of an operation that can fail with a [`KafkaError`].
pub type KafkaResult<T> = Result<T, KafkaError>;

/// An error of the client, with the [`RDKafkaErrorCode`] that names its cause where it has
/// one.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum KafkaError {
    /// The creation of an admin operation failed.
    AdminOpCreation(String),
    /// An admin operation failed.
    AdminOp(RDKafkaErrorCode),
    /// The client closed before the operation ended.
    Canceled,
    /// A configuration key or its value was refused: the result, a description, the key and
    /// the value.
    ClientConfig(RDKafkaConfRes, String, String, String),
    /// The client could not be created.
    ClientCreation(String),
    /// A commit failed.
    ConsumerCommit(RDKafkaErrorCode),
    /// The consumer's queue could not be closed.
    ConsumerQueueClose(RDKafkaErrorCode),
    /// A flush failed.
    Flush(RDKafkaErrorCode),
    /// An error of the client that no operation raised.
    Global(RDKafkaErrorCode),
    /// A lookup of the list of groups failed.
    GroupListFetch(RDKafkaErrorCode),
    /// A poll failed, and a later poll may succeed.
    MessageConsumption(RDKafkaErrorCode),
    /// A poll failed, and every later poll fails.
    MessageConsumptionFatal(RDKafkaErrorCode),
    /// A produce failed.
    MessageProduction(RDKafkaErrorCode),
    /// A lookup of metadata, of the assignment or of the subscription failed.
    MetadataFetch(RDKafkaErrorCode),
    /// No message arrived before the timeout.
    NoMessageReceived,
    /// A string held a nul byte.
    Nul(ffi::NulError),
    /// A lookup of offsets failed.
    OffsetFetch(RDKafkaErrorCode),
    /// The consumer reached the end of this partition.
    PartitionEOF(i32),
    /// A pause or a resume failed.
    PauseResume(String),
    /// A rebalance failed.
    Rebalance(RDKafkaErrorCode),
    /// A seek failed.
    Seek(String),
    /// The offset of a partition can't be set.
    SetPartitionOffset(RDKafkaErrorCode),
    /// An offset could not be stored.
    StoreOffset(RDKafkaErrorCode),
    /// A subscription or an assignment failed.
    Subscription(String),
    /// An operation on a mock cluster failed.
    MockCluster(RDKafkaErrorCode),
}

impl KafkaError {
    /// Returns the [`RDKafkaErrorCode`] of this error, when it has one.
    pub fn rdkafka_error_code(&self) -> Option<RDKafkaErrorCode> {
        match self {
            Self::AdminOp(code)
            | Self::ConsumerCommit(code)
            | Self::ConsumerQueueClose(code)
            | Self::Flush(code)
            | Self::Global(code)
            | Self::GroupListFetch(code)
            | Self::MessageConsumption(code)
            | Self::MessageConsumptionFatal(code)
            | Self::MessageProduction(code)
            | Self::MetadataFetch(code)
            | Self::OffsetFetch(code)
            | Self::Rebalance(code)
            | Self::SetPartitionOffset(code)
            | Self::StoreOffset(code)
            | Self::MockCluster(code) => Some(*code),
            Self::AdminOpCreation(_)
            | Self::Canceled
            | Self::ClientConfig(..)
            | Self::ClientCreation(_)
            | Self::NoMessageReceived
            | Self::Nul(_)
            | Self::PartitionEOF(_)
            | Self::PauseResume(_)
            | Self::Seek(_)
            | Self::Subscription(_) => None,
        }
    }

    /// Returns the error of a poll that failed with `error`: fatal when the consumer can't
    /// recover.
    pub(crate) fn consumption(error: &nisshi_client::Error) -> Self {
        let code = logged_code(error, "poll");
        if is_fatal(error) {
            Self::MessageConsumptionFatal(code)
        } else {
            Self::MessageConsumption(code)
        }
    }

    /// Returns the error of a commit that failed with `error`.
    pub(crate) fn commit(error: &nisshi_client::Error) -> Self {
        Self::ConsumerCommit(logged_code(error, "commit"))
    }

    /// Returns the error of a lookup of offsets, the assignment or the subscription that
    /// failed with `error`, as rust-rdkafka reports each of them.
    pub(crate) fn metadata(error: &nisshi_client::Error) -> Self {
        Self::MetadataFetch(logged_code(error, "lookup"))
    }
}

/// Returns the [`RDKafkaErrorCode`] of `error`, and logs `error` with its code, because the
/// [`KafkaError`] that carries the code keeps rust-rdkafka's shape, which has no room for the
/// cause. The log line is the only record of the cause, so a code without a cause of its own,
/// [`RDKafkaErrorCode::Fail`], logs a warning.
fn logged_code(error: &nisshi_client::Error, operation: &str) -> RDKafkaErrorCode {
    let code = code(error);
    if code == RDKafkaErrorCode::Fail {
        warn!(%error, ?code, operation, "the consumer failed");
    } else {
        debug!(%error, ?code, operation, "the consumer failed");
    }
    code
}

/// Returns the [`RDKafkaErrorCode`] that names the cause of `error`.
pub(crate) fn code(error: &nisshi_client::Error) -> RDKafkaErrorCode {
    use nisshi_client::Error as Client;
    use nisshi_sans_io::Error as Protocol;

    match error {
        Client::Protocol(Protocol::Consumer(error)) => consumer_code(error),
        Client::Protocol(Protocol::Member(error)) => member_code(error),
        Client::Protocol(Protocol::ApiError(error)) => RDKafkaErrorCode::of(*error),
        Client::Authentication(_) | Client::ScramIterations { .. } | Client::SaslNotUsed => {
            RDKafkaErrorCode::Authentication
        }
        Client::Tls(_) | Client::TlsConfiguration(_) | Client::TlsRejected(_) => {
            RDKafkaErrorCode::SSL
        }
        Client::Config(_) => RDKafkaErrorCode::InvalidArgument,
        Client::ConsumerStopped(_) => RDKafkaErrorCode::Fatal,
        Client::ConcurrentPoll => RDKafkaErrorCode::State,
        Client::Io(_) => RDKafkaErrorCode::BrokerTransportFailure,
        Client::Timeout(_) => RDKafkaErrorCode::OperationTimedOut,
        Client::ResponseTooLarge { .. } => RDKafkaErrorCode::MessageSizeTooLarge,
        Client::UnknownHost(_) => RDKafkaErrorCode::Resolve,
        _ => RDKafkaErrorCode::Fail,
    }
}

fn consumer_code(error: &ConsumerError) -> RDKafkaErrorCode {
    match error {
        ConsumerError::Response { error, .. }
        | ConsumerError::PartitionResponse { error, .. }
        | ConsumerError::UnexpectedFetchError { error, .. } => RDKafkaErrorCode::of(*error),
        ConsumerError::TopicAuthorization(_) => RDKafkaErrorCode::TopicAuthorizationFailed,
        ConsumerError::InvalidTopics(_) => RDKafkaErrorCode::InvalidTopic,
        ConsumerError::NoOffsetForPartition(_) => RDKafkaErrorCode::AutoOffsetReset,
        ConsumerError::OffsetOutOfRange(_) => RDKafkaErrorCode::OffsetOutOfRange,
        ConsumerError::UnknownTopicOrPartition(_) => RDKafkaErrorCode::UnknownTopicOrPartition,
        ConsumerError::CorruptRecord { .. } => RDKafkaErrorCode::BadMessage,
        ConsumerError::CorruptMessage { .. } => RDKafkaErrorCode::InvalidMessage,
        ConsumerError::NotSubscribed | ConsumerError::NotAssigned(_) | ConsumerError::Closed => {
            RDKafkaErrorCode::State
        }
        ConsumerError::SubscriptionsMutuallyExclusive => RDKafkaErrorCode::Conflict,
        ConsumerError::BlankTopic
        | ConsumerError::NegativeOffset(_)
        | ConsumerError::AutoCommitWithoutGroup
        | ConsumerError::NegativeSetting(_)
        | ConsumerError::NoPollRecords => RDKafkaErrorCode::InvalidArgument,
        ConsumerError::NoGroupId => RDKafkaErrorCode::UnknownGroup,
        ConsumerError::CommitFailed => RDKafkaErrorCode::IllegalGeneration,
        ConsumerError::RebalanceInProgress => RDKafkaErrorCode::RebalanceInProgress,
        ConsumerError::FencedInstanceId => RDKafkaErrorCode::FencedInstanceId,
        ConsumerError::RetriableCommitFailed(Some(error)) => RDKafkaErrorCode::of(*error),
        ConsumerError::RetriableCommitFailed(None) | ConsumerError::TimedOut { .. } => {
            RDKafkaErrorCode::OperationTimedOut
        }
        _ => RDKafkaErrorCode::Fail,
    }
}

fn member_code(error: &MemberError) -> RDKafkaErrorCode {
    match error {
        MemberError::Response { error, .. } => RDKafkaErrorCode::of(*error),
        MemberError::HeartbeatIntervalNotBelowSessionTimeout
        | MemberError::NoAssignors
        | MemberError::NoCommonRebalanceProtocol
        | MemberError::DurationOutOfRange(_) => RDKafkaErrorCode::InvalidArgument,
        MemberError::UnknownProtocol(_) => RDKafkaErrorCode::UnknownProtocol,
        MemberError::TopicAuthorization(_) => RDKafkaErrorCode::TopicAuthorizationFailed,
        MemberError::InvalidTopics(_) => RDKafkaErrorCode::InvalidTopic,
        _ => RDKafkaErrorCode::Fail,
    }
}

/// Returns whether every later poll fails as `error` did: the consumer stopped, or another
/// consumer with its group instance id fenced it, as librdkafka reports both.
fn is_fatal(error: &nisshi_client::Error) -> bool {
    matches!(
        code(error),
        RDKafkaErrorCode::Fatal | RDKafkaErrorCode::FencedInstanceId
    )
}

impl fmt::Display for KafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AdminOp(code) => write!(f, "Admin operation error: {code}"),
            Self::AdminOpCreation(error) => write!(f, "Admin operation creation error: {error}"),
            Self::Canceled => write!(f, "KafkaError (Client dropped)"),
            Self::ClientConfig(_, description, key, value) => {
                write!(f, "Client config error: {description} {key} {value}")
            }
            Self::ClientCreation(error) => write!(f, "Client creation error: {error}"),
            Self::ConsumerCommit(code) => write!(f, "Consumer commit error: {code}"),
            Self::ConsumerQueueClose(code) => write!(f, "Consumer queue close error: {code}"),
            Self::Flush(code) => write!(f, "Flush error: {code}"),
            Self::Global(code) => write!(f, "Global error: {code}"),
            Self::GroupListFetch(code) => write!(f, "Group list fetch error: {code}"),
            Self::MessageConsumption(code) => write!(f, "Message consumption error: {code}"),
            Self::MessageConsumptionFatal(code) => {
                write!(f, "(Fatal) Message consumption error: {code}")
            }
            Self::MessageProduction(code) => write!(f, "Message production error: {code}"),
            Self::MetadataFetch(code) => write!(f, "Meta data fetch error: {code}"),
            Self::NoMessageReceived => {
                write!(f, "No message received within the given poll interval")
            }
            Self::Nul(_) => write!(f, "FFI nul error"),
            Self::OffsetFetch(code) => write!(f, "Offset fetch error: {code}"),
            Self::PartitionEOF(partition) => write!(f, "Partition EOF: {partition}"),
            Self::PauseResume(error) => write!(f, "Pause/resume error: {error}"),
            Self::Rebalance(code) => write!(f, "Rebalance error: {code}"),
            Self::Seek(error) => write!(f, "Seek error: {error}"),
            Self::SetPartitionOffset(code) => write!(f, "Set partition offset error: {code}"),
            Self::StoreOffset(code) => write!(f, "Store offset error: {code}"),
            Self::Subscription(error) => write!(f, "Subscription error: {error}"),
            Self::MockCluster(code) => write!(f, "Mock cluster error: {code}"),
        }
    }
}

impl fmt::Debug for KafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Canceled => write!(f, "KafkaError (Client dropped)"),
            Self::NoMessageReceived => write!(f, "{self}"),
            Self::Nul(_) => write!(f, "FFI null error"),
            _ => write!(f, "KafkaError ({self})"),
        }
    }
}

impl Error for KafkaError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Nul(error) => Some(error),
            Self::AdminOp(code)
            | Self::ConsumerCommit(code)
            | Self::ConsumerQueueClose(code)
            | Self::Flush(code)
            | Self::Global(code)
            | Self::GroupListFetch(code)
            | Self::MessageConsumption(code)
            | Self::MessageConsumptionFatal(code)
            | Self::MessageProduction(code)
            | Self::MetadataFetch(code)
            | Self::OffsetFetch(code)
            | Self::Rebalance(code)
            | Self::SetPartitionOffset(code)
            | Self::StoreOffset(code)
            | Self::MockCluster(code) => Some(code),
            _ => None,
        }
    }
}

impl From<ffi::NulError> for KafkaError {
    fn from(error: ffi::NulError) -> Self {
        Self::Nul(error)
    }
}

#[cfg(test)]
mod tests;
