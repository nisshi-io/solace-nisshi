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

use nisshi_client::consumer::Partition;
use nisshi_sans_io::ErrorCode;

use super::*;

fn consumer(error: ConsumerError) -> nisshi_client::Error {
    nisshi_client::Error::Protocol(nisshi_sans_io::Error::Consumer(error))
}

fn member(error: MemberError) -> nisshi_client::Error {
    nisshi_client::Error::Protocol(nisshi_sans_io::Error::Member(error))
}

#[test]
fn every_named_kafka_code_keeps_its_number() {
    let mut named = 0;
    for number in -1..=i16::MAX {
        let Ok(error) = ErrorCode::try_from(number) else {
            continue;
        };
        let code = RDKafkaErrorCode::of(error);
        if code == RDKafkaErrorCode::Unknown {
            assert!(
                number == -1
                    || !RDKafkaErrorCode::BROKER
                        .iter()
                        .any(|known| *known as i32 == i32::from(number)),
                "{number}"
            );
        } else {
            named += 1;
            assert_eq!(i32::from(number), code as i32, "{error:?}");
        }
    }
    // Kafka 3.9.1 has the codes 0 to 119, and librdkafka names most of them.
    assert!(named > 100, "{named}");
}

#[test]
fn response_errors_keep_their_kafka_code() {
    for (error, expected) in [
        (ErrorCode::NotCoordinator, RDKafkaErrorCode::NotCoordinator),
        (
            ErrorCode::UnknownMemberId,
            RDKafkaErrorCode::UnknownMemberId,
        ),
        (
            ErrorCode::GroupAuthorizationFailed,
            RDKafkaErrorCode::GroupAuthorizationFailed,
        ),
    ] {
        assert_eq!(
            expected,
            code(&consumer(ConsumerError::Response {
                api: "OffsetCommit",
                error
            }))
        );
        assert_eq!(
            expected,
            code(&member(MemberError::Response {
                api: "JoinGroup",
                error
            }))
        );
        assert_eq!(
            expected,
            code(&nisshi_client::Error::Protocol(
                nisshi_sans_io::Error::ApiError(error)
            ))
        );
    }

    assert_eq!(
        RDKafkaErrorCode::FencedLeaderEpoch,
        code(&consumer(ConsumerError::PartitionResponse {
            api: "Fetch",
            partition: Partition::new("orders", 0),
            error: ErrorCode::FencedLeaderEpoch,
        }))
    );
    assert_eq!(
        RDKafkaErrorCode::NotLeaderForPartition,
        code(&consumer(ConsumerError::UnexpectedFetchError {
            partition: Partition::new("orders", 0),
            offset: 4,
            error: ErrorCode::NotLeaderOrFollower,
        }))
    );
}

#[test]
fn consumer_errors_map_to_librdkafkas_codes() {
    let partition = Partition::new("orders", 0);
    for (error, expected) in [
        (
            ConsumerError::TopicAuthorization(BTreeSet::from(["orders".to_owned()])),
            RDKafkaErrorCode::TopicAuthorizationFailed,
        ),
        (
            ConsumerError::NoOffsetForPartition(BTreeSet::from([partition.clone()])),
            RDKafkaErrorCode::AutoOffsetReset,
        ),
        (
            ConsumerError::OffsetOutOfRange(BTreeMap::from([(partition.clone(), 9)])),
            RDKafkaErrorCode::OffsetOutOfRange,
        ),
        (
            ConsumerError::UnknownTopicOrPartition(partition.clone()),
            RDKafkaErrorCode::UnknownTopicOrPartition,
        ),
        (
            ConsumerError::CorruptRecord {
                partition: partition.clone(),
                offset: 1,
                cause: "crc".into(),
            },
            RDKafkaErrorCode::BadMessage,
        ),
        (
            ConsumerError::CorruptMessage {
                partition: partition.clone(),
                offset: 1,
            },
            RDKafkaErrorCode::InvalidMessage,
        ),
        (ConsumerError::NotSubscribed, RDKafkaErrorCode::State),
        (
            ConsumerError::NotAssigned(partition.clone()),
            RDKafkaErrorCode::State,
        ),
        (ConsumerError::Closed, RDKafkaErrorCode::State),
        (
            ConsumerError::SubscriptionsMutuallyExclusive,
            RDKafkaErrorCode::Conflict,
        ),
        (ConsumerError::BlankTopic, RDKafkaErrorCode::InvalidArgument),
        (
            ConsumerError::NegativeOffset(-3),
            RDKafkaErrorCode::InvalidArgument,
        ),
        (ConsumerError::NoGroupId, RDKafkaErrorCode::UnknownGroup),
        (
            ConsumerError::CommitFailed,
            RDKafkaErrorCode::IllegalGeneration,
        ),
        (
            ConsumerError::RebalanceInProgress,
            RDKafkaErrorCode::RebalanceInProgress,
        ),
        (
            ConsumerError::FencedInstanceId,
            RDKafkaErrorCode::FencedInstanceId,
        ),
        (
            ConsumerError::RetriableCommitFailed(Some(ErrorCode::CoordinatorNotAvailable)),
            RDKafkaErrorCode::CoordinatorNotAvailable,
        ),
        (
            ConsumerError::RetriableCommitFailed(None),
            RDKafkaErrorCode::OperationTimedOut,
        ),
        (
            ConsumerError::TimedOut {
                operation: "position",
                last_error: None,
            },
            RDKafkaErrorCode::OperationTimedOut,
        ),
        (
            ConsumerError::UnexpectedResponse {
                expected: "Fetch",
                received: "Metadata",
            },
            RDKafkaErrorCode::Fail,
        ),
    ] {
        assert_eq!(expected, code(&consumer(error.clone())), "{error:?}");
    }
}

#[test]
fn client_errors_map_to_librdkafkas_codes() {
    use nisshi_client::Error as Client;

    for (error, expected) in [
        (
            Client::Authentication("refused".into()),
            RDKafkaErrorCode::Authentication,
        ),
        (Client::SaslNotUsed, RDKafkaErrorCode::Authentication),
        (Client::Tls("untrusted".into()), RDKafkaErrorCode::SSL),
        (
            Client::TlsConfiguration("no key".into()),
            RDKafkaErrorCode::SSL,
        ),
        (
            Client::ConsumerStopped("panicked".into()),
            RDKafkaErrorCode::Fatal,
        ),
        (Client::ConcurrentPoll, RDKafkaErrorCode::State),
        (
            Client::Io(std::sync::Arc::new(std::io::Error::from(
                std::io::ErrorKind::ConnectionRefused,
            ))),
            RDKafkaErrorCode::BrokerTransportFailure,
        ),
        (
            Client::Timeout(std::time::Duration::from_secs(1)),
            RDKafkaErrorCode::OperationTimedOut,
        ),
        (
            Client::ResponseTooLarge { size: 2, max: 1 },
            RDKafkaErrorCode::MessageSizeTooLarge,
        ),
        (Client::Message("other".into()), RDKafkaErrorCode::Fail),
        (
            member(MemberError::UnknownProtocol(Some("range".into()))),
            RDKafkaErrorCode::UnknownProtocol,
        ),
        (
            member(MemberError::NoAssignors),
            RDKafkaErrorCode::InvalidArgument,
        ),
    ] {
        assert_eq!(expected, code(&error), "{error:?}");
    }
}

#[test]
fn poll_error_is_fatal_only_when_every_later_poll_fails() {
    assert_eq!(
        KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::Fatal),
        KafkaError::consumption(&nisshi_client::Error::ConsumerStopped("stopped".into()))
    );
    assert_eq!(
        KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::FencedInstanceId),
        KafkaError::consumption(&consumer(ConsumerError::FencedInstanceId))
    );
    assert_eq!(
        KafkaError::MessageConsumption(RDKafkaErrorCode::RebalanceInProgress),
        KafkaError::consumption(&consumer(ConsumerError::RebalanceInProgress))
    );
    assert_eq!(
        KafkaError::ConsumerCommit(RDKafkaErrorCode::IllegalGeneration),
        KafkaError::commit(&consumer(ConsumerError::CommitFailed))
    );
    assert_eq!(
        KafkaError::MetadataFetch(RDKafkaErrorCode::OperationTimedOut),
        KafkaError::metadata(&nisshi_client::Error::Timeout(
            std::time::Duration::from_secs(1)
        ))
    );
}

#[test]
fn error_reports_its_code_and_source() {
    let error = KafkaError::ConsumerCommit(RDKafkaErrorCode::RebalanceInProgress);
    assert_eq!(
        Some(RDKafkaErrorCode::RebalanceInProgress),
        error.rdkafka_error_code()
    );
    assert!(error.source().is_some());
    assert!(
        error
            .to_string()
            .starts_with("Consumer commit error: RebalanceInProgress (Broker: "),
        "{error}"
    );

    let error = KafkaError::Seek("refused".into());
    assert_eq!(None, error.rdkafka_error_code());
    assert!(error.source().is_none());
    assert_eq!("KafkaError (Seek error: refused)", format!("{error:?}"));
    assert_eq!(
        "OperationTimedOut (Local: -185)",
        RDKafkaErrorCode::OperationTimedOut.to_string()
    );
}

#[test]
fn member_topic_authorization_is_topic_authorization_failed() {
    assert_eq!(
        RDKafkaErrorCode::TopicAuthorizationFailed,
        code(&member(MemberError::TopicAuthorization(BTreeSet::from([
            "orders".to_owned()
        ]))))
    );
}

#[test]
fn member_invalid_topics_is_invalid_topic() {
    assert_eq!(
        RDKafkaErrorCode::InvalidTopic,
        code(&member(MemberError::InvalidTopics(BTreeSet::from([
            "bad topic".to_owned()
        ]))))
    );
}

#[test]
fn consumer_invalid_topics_is_invalid_topic() {
    assert_eq!(
        RDKafkaErrorCode::InvalidTopic,
        code(&consumer(ConsumerError::InvalidTopics(BTreeSet::from([
            "bad topic".to_owned()
        ]))))
    );
}
