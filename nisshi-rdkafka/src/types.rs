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

//! The error and configuration result codes of rust-rdkafka's `rdkafka::types`, with
//! librdkafka's names and numbers.

use std::fmt;

use nisshi_sans_io::ErrorCode;

/// Why a configuration key was refused: librdkafka's `rd_kafka_conf_res_t`.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[repr(i32)]
pub enum RDKafkaConfRes {
    /// The key is not a configuration key of Kafka's Java consumer.
    RD_KAFKA_CONF_UNKNOWN = -2,
    /// The value of the key can't be used.
    RD_KAFKA_CONF_INVALID = -1,
    /// The key and its value are valid.
    RD_KAFKA_CONF_OK = 0,
}

/// An error code, with librdkafka's names and numbers: a negative code is an error of the
/// client, and a positive code is the error code of a Kafka response.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
#[repr(i32)]
pub enum RDKafkaErrorCode {
    #[doc(hidden)]
    Begin = -200,
    BadMessage = -199,
    BadCompression = -198,
    BrokerDestroy = -197,
    Fail = -196,
    BrokerTransportFailure = -195,
    CriticalSystemResource = -194,
    Resolve = -193,
    MessageTimedOut = -192,
    PartitionEOF = -191,
    UnknownPartition = -190,
    FileSystem = -189,
    UnknownTopic = -188,
    AllBrokersDown = -187,
    InvalidArgument = -186,
    OperationTimedOut = -185,
    QueueFull = -184,
    ISRInsufficient = -183,
    NodeUpdate = -182,
    SSL = -181,
    WaitingForCoordinator = -180,
    UnknownGroup = -179,
    InProgress = -178,
    PreviousInProgress = -177,
    ExistingSubscription = -176,
    AssignPartitions = -175,
    RevokePartitions = -174,
    Conflict = -173,
    State = -172,
    UnknownProtocol = -171,
    NotImplemented = -170,
    Authentication = -169,
    NoOffset = -168,
    Outdated = -167,
    TimedOutQueue = -166,
    UnsupportedFeature = -165,
    WaitCache = -164,
    Interrupted = -163,
    KeySerialization = -162,
    ValueSerialization = -161,
    KeyDeserialization = -160,
    ValueDeserialization = -159,
    Partial = -158,
    ReadOnly = -157,
    NoEnt = -156,
    Underflow = -155,
    InvalidType = -154,
    Retry = -153,
    PurgeQueue = -152,
    PurgeInflight = -151,
    Fatal = -150,
    Inconsistent = -149,
    GaplessGuarantee = -148,
    PollExceeded = -147,
    UnknownBroker = -146,
    NotConfigured = -145,
    Fenced = -144,
    Application = -143,
    AssignmentLost = -142,
    Noop = -141,
    AutoOffsetReset = -140,
    LogTruncation = -139,
    InvalidDifferentRecord = -138,
    DestroyBroker = -137,
    #[doc(hidden)]
    End = -100,
    Unknown = -1,
    NoError = 0,
    OffsetOutOfRange = 1,
    InvalidMessage = 2,
    UnknownTopicOrPartition = 3,
    InvalidMessageSize = 4,
    LeaderNotAvailable = 5,
    NotLeaderForPartition = 6,
    RequestTimedOut = 7,
    BrokerNotAvailable = 8,
    ReplicaNotAvailable = 9,
    MessageSizeTooLarge = 10,
    StaleControllerEpoch = 11,
    OffsetMetadataTooLarge = 12,
    NetworkException = 13,
    CoordinatorLoadInProgress = 14,
    CoordinatorNotAvailable = 15,
    NotCoordinator = 16,
    InvalidTopic = 17,
    MessageBatchTooLarge = 18,
    NotEnoughReplicas = 19,
    NotEnoughReplicasAfterAppend = 20,
    InvalidRequiredAcks = 21,
    IllegalGeneration = 22,
    InconsistentGroupProtocol = 23,
    InvalidGroupId = 24,
    UnknownMemberId = 25,
    InvalidSessionTimeout = 26,
    RebalanceInProgress = 27,
    InvalidCommitOffsetSize = 28,
    TopicAuthorizationFailed = 29,
    GroupAuthorizationFailed = 30,
    ClusterAuthorizationFailed = 31,
    InvalidTimestamp = 32,
    UnsupportedSASLMechanism = 33,
    IllegalSASLState = 34,
    UnsupportedVersion = 35,
    TopicAlreadyExists = 36,
    InvalidPartitions = 37,
    InvalidReplicationFactor = 38,
    InvalidReplicaAssignment = 39,
    InvalidConfig = 40,
    NotController = 41,
    InvalidRequest = 42,
    UnsupportedForMessageFormat = 43,
    PolicyViolation = 44,
    OutOfOrderSequenceNumber = 45,
    DuplicateSequenceNumber = 46,
    InvalidProducerEpoch = 47,
    InvalidTransactionalState = 48,
    InvalidProducerIdMapping = 49,
    InvalidTransactionTimeout = 50,
    ConcurrentTransactions = 51,
    TransactionCoordinatorFenced = 52,
    TransactionalIdAuthorizationFailed = 53,
    SecurityDisabled = 54,
    OperationNotAttempted = 55,
    KafkaStorageError = 56,
    LogDirNotFound = 57,
    SaslAuthenticationFailed = 58,
    UnknownProducerId = 59,
    ReassignmentInProgress = 60,
    DelegationTokenAuthDisabled = 61,
    DelegationTokenNotFound = 62,
    DelegationTokenOwnerMismatch = 63,
    DelegationTokenRequestNotAllowed = 64,
    DelegationTokenAuthorizationFailed = 65,
    DelegationTokenExpired = 66,
    InvalidPrincipalType = 67,
    NonEmptyGroup = 68,
    GroupIdNotFound = 69,
    FetchSessionIdNotFound = 70,
    InvalidFetchSessionEpoch = 71,
    ListenerNotFound = 72,
    TopicDeletionDisabled = 73,
    FencedLeaderEpoch = 74,
    UnknownLeaderEpoch = 75,
    UnsupportedCompressionType = 76,
    StaleBrokerEpoch = 77,
    OffsetNotAvailable = 78,
    MemberIdRequired = 79,
    PreferredLeaderNotAvailable = 80,
    GroupMaxSizeReached = 81,
    FencedInstanceId = 82,
    EligibleLeadersNotAvailable = 83,
    ElectionNotNeeded = 84,
    NoReassignmentInProgress = 85,
    GroupSubscribedToTopic = 86,
    InvalidRecord = 87,
    UnstableOffsetCommit = 88,
    ThrottlingQuotaExceeded = 89,
    ProducerFenced = 90,
    ResourceNotFound = 91,
    DuplicateResource = 92,
    UnacceptableCredential = 93,
    InconsistentVoterSet = 94,
    InvalidUpdateVersion = 95,
    FeatureUpdateFailed = 96,
    PrincipalDeserializationFailure = 97,
    UnknownTopicId = 100,
    FencedMemberEpoch = 110,
    UnreleasedInstanceId = 111,
    UnsupportedAssignor = 112,
    StaleMemberEpoch = 113,
    UnknownSubscriptionId = 117,
    TelemetryTooLarge = 118,
    RebootstrapRequired = 129,
    #[doc(hidden)]
    EndAll,
}

impl RDKafkaErrorCode {
    /// The codes of Kafka responses that librdkafka names, in the order of their numbers.
    pub(crate) const BROKER: [Self; 107] = [
        Self::Unknown,
        Self::NoError,
        Self::OffsetOutOfRange,
        Self::InvalidMessage,
        Self::UnknownTopicOrPartition,
        Self::InvalidMessageSize,
        Self::LeaderNotAvailable,
        Self::NotLeaderForPartition,
        Self::RequestTimedOut,
        Self::BrokerNotAvailable,
        Self::ReplicaNotAvailable,
        Self::MessageSizeTooLarge,
        Self::StaleControllerEpoch,
        Self::OffsetMetadataTooLarge,
        Self::NetworkException,
        Self::CoordinatorLoadInProgress,
        Self::CoordinatorNotAvailable,
        Self::NotCoordinator,
        Self::InvalidTopic,
        Self::MessageBatchTooLarge,
        Self::NotEnoughReplicas,
        Self::NotEnoughReplicasAfterAppend,
        Self::InvalidRequiredAcks,
        Self::IllegalGeneration,
        Self::InconsistentGroupProtocol,
        Self::InvalidGroupId,
        Self::UnknownMemberId,
        Self::InvalidSessionTimeout,
        Self::RebalanceInProgress,
        Self::InvalidCommitOffsetSize,
        Self::TopicAuthorizationFailed,
        Self::GroupAuthorizationFailed,
        Self::ClusterAuthorizationFailed,
        Self::InvalidTimestamp,
        Self::UnsupportedSASLMechanism,
        Self::IllegalSASLState,
        Self::UnsupportedVersion,
        Self::TopicAlreadyExists,
        Self::InvalidPartitions,
        Self::InvalidReplicationFactor,
        Self::InvalidReplicaAssignment,
        Self::InvalidConfig,
        Self::NotController,
        Self::InvalidRequest,
        Self::UnsupportedForMessageFormat,
        Self::PolicyViolation,
        Self::OutOfOrderSequenceNumber,
        Self::DuplicateSequenceNumber,
        Self::InvalidProducerEpoch,
        Self::InvalidTransactionalState,
        Self::InvalidProducerIdMapping,
        Self::InvalidTransactionTimeout,
        Self::ConcurrentTransactions,
        Self::TransactionCoordinatorFenced,
        Self::TransactionalIdAuthorizationFailed,
        Self::SecurityDisabled,
        Self::OperationNotAttempted,
        Self::KafkaStorageError,
        Self::LogDirNotFound,
        Self::SaslAuthenticationFailed,
        Self::UnknownProducerId,
        Self::ReassignmentInProgress,
        Self::DelegationTokenAuthDisabled,
        Self::DelegationTokenNotFound,
        Self::DelegationTokenOwnerMismatch,
        Self::DelegationTokenRequestNotAllowed,
        Self::DelegationTokenAuthorizationFailed,
        Self::DelegationTokenExpired,
        Self::InvalidPrincipalType,
        Self::NonEmptyGroup,
        Self::GroupIdNotFound,
        Self::FetchSessionIdNotFound,
        Self::InvalidFetchSessionEpoch,
        Self::ListenerNotFound,
        Self::TopicDeletionDisabled,
        Self::FencedLeaderEpoch,
        Self::UnknownLeaderEpoch,
        Self::UnsupportedCompressionType,
        Self::StaleBrokerEpoch,
        Self::OffsetNotAvailable,
        Self::MemberIdRequired,
        Self::PreferredLeaderNotAvailable,
        Self::GroupMaxSizeReached,
        Self::FencedInstanceId,
        Self::EligibleLeadersNotAvailable,
        Self::ElectionNotNeeded,
        Self::NoReassignmentInProgress,
        Self::GroupSubscribedToTopic,
        Self::InvalidRecord,
        Self::UnstableOffsetCommit,
        Self::ThrottlingQuotaExceeded,
        Self::ProducerFenced,
        Self::ResourceNotFound,
        Self::DuplicateResource,
        Self::UnacceptableCredential,
        Self::InconsistentVoterSet,
        Self::InvalidUpdateVersion,
        Self::FeatureUpdateFailed,
        Self::PrincipalDeserializationFailure,
        Self::UnknownTopicId,
        Self::FencedMemberEpoch,
        Self::UnreleasedInstanceId,
        Self::UnsupportedAssignor,
        Self::StaleMemberEpoch,
        Self::UnknownSubscriptionId,
        Self::TelemetryTooLarge,
        Self::RebootstrapRequired,
    ];

    /// Returns the code of the Kafka response error `error`, or [`RDKafkaErrorCode::Unknown`]
    /// for a code that librdkafka does not name.
    pub(crate) fn of(error: ErrorCode) -> Self {
        let number = i32::from(i16::from(error));
        Self::BROKER
            .into_iter()
            .find(|code| *code as i32 == number)
            .unwrap_or(Self::Unknown)
    }
}

impl fmt::Display for RDKafkaErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let number = *self as i32;
        let broker = Self::BROKER
            .contains(self)
            .then(|| i16::try_from(number).ok())
            .flatten()
            .and_then(|number| ErrorCode::try_from(number).ok());

        match broker {
            Some(error) => write!(f, "{self:?} (Broker: {error})"),
            None => write!(f, "{self:?} (Local: {number})"),
        }
    }
}

impl std::error::Error for RDKafkaErrorCode {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_names_a_kafka_code_as_a_broker_error() {
        for code in [
            RDKafkaErrorCode::Unknown,
            RDKafkaErrorCode::OffsetOutOfRange,
        ] {
            let shown = code.to_string();
            assert!(shown.contains("(Broker: "), "{shown}");
        }
        assert_eq!("Fail (Local: -196)", RDKafkaErrorCode::Fail.to_string());
    }
}
