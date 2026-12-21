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

//! Tests of the consumer, most of them ports of Kafka 3.9.1's `FetcherTest`,
//! `FetchCollectorTest`, `OffsetFetcherTest`, `ConsumerCoordinatorTest` and `KafkaConsumerTest`.
//! Each port names its Java test.

use std::{assert_matches, time::Instant};

use bytes::Bytes;

use super::*;
use crate::{
    BatchAttribute, ControlBatch, EndTransactionMarker, FindCoordinatorRequest,
    FindCoordinatorResponse, IsolationLevel, JoinGroupRequest, JoinGroupResponse, SyncGroupRequest,
    SyncGroupResponse, TimestampType,
    consumer::{
        Assignor, CONSUMER, ConsumerProtocolAssignment, ConsumerProtocolSubscription,
        MemberAssignment, TopicPartition,
        member::{MemberConfig, MemberState},
    },
    fetch_response::{AbortedTransaction, FetchableTopicResponse, PartitionData},
    find_coordinator_response::Coordinator as FoundCoordinator,
    list_offsets_response::{ListOffsetsPartitionResponse, ListOffsetsTopicResponse},
    metadata_response::{MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic},
    offset_fetch_response::{
        OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
    },
    record::{Record, deflated, inflated},
};

mod auto_commit;
mod commit;
mod committed_positions;
mod deadlines;
mod fetch;
mod fetch_errors;
mod membership;
mod pause;
mod reset;
mod transactions;
mod usage;

const TOPIC: &str = "topic";
const GROUP_ID: &str = "group-id";
const MEMBER_ID: &str = "consumer-1";
const NODE_ID: i32 = 1;
const LEADER_EPOCH: i32 = 5;

pub(super) fn tp(index: i32) -> Partition {
    Partition::new(TOPIC, index)
}

/// The configuration of a consumer without a group.
fn manual() -> ConsumerConfig {
    ConsumerConfig::new(None)
}

/// The configuration of a consumer in [`GROUP_ID`], with `range` as its only assignor and
/// without auto-commit.
fn grouped() -> ConsumerConfig {
    let mut config = ConsumerConfig::new(Some(GROUP_ID.into()));
    config.member = MemberConfig {
        assignors: vec![Assignor::Range],
        ..config.member
    };
    config.enable_auto_commit = false;
    config
}

fn next_request(consumer: &mut ClassicConsumer, now: Instant) -> Result<OutboundRequest, Error> {
    consumer
        .next_request(now)
        .ok_or_else(|| Error::Message("the consumer has no request to send".into()))
}

/// Returns the body of `request` as a `T`, and an error for a body of another type.
fn body<T>(request: &OutboundRequest) -> Result<T, Error>
where
    T: TryFrom<Body, Error = Error>,
{
    T::try_from(request.body.clone())
}

fn events(consumer: &mut ClassicConsumer) -> Vec<ConsumerEvent> {
    std::iter::from_fn(|| consumer.next_event()).collect()
}

/// A Metadata response for `topics`, each with its number of partitions, all led by
/// [`NODE_ID`] in [`LEADER_EPOCH`].
fn metadata(topics: &[(&str, i32)]) -> Body {
    MetadataResponse::default()
        .brokers(Some(vec![
            MetadataResponseBroker::default()
                .node_id(NODE_ID)
                .host("localhost".into())
                .port(9092),
        ]))
        .topics(Some(
            topics
                .iter()
                .enumerate()
                .map(|(index, (topic, count))| {
                    MetadataResponseTopic::default()
                        .name(Some((*topic).into()))
                        .topic_id(Some([u8::try_from(index + 1).unwrap_or(u8::MAX); 16]))
                        .partitions(Some(
                            (0..*count)
                                .map(|index| {
                                    MetadataResponsePartition::default()
                                        .partition_index(index)
                                        .leader_id(NODE_ID)
                                        .leader_epoch(Some(LEADER_EPOCH))
                                })
                                .collect(),
                        ))
                })
                .collect(),
        ))
        .into()
}

/// Sends every request of `consumer` at `now`, and checks that its next deadline is then
/// after `now`. A deadline at or before `now` makes a driver call the consumer again at once,
/// and the consumer has no request to send then.
fn settle(consumer: &mut ClassicConsumer, now: Instant) -> Vec<OutboundRequest> {
    let requests = std::iter::from_fn(|| consumer.next_request(now)).collect::<Vec<_>>();
    let deadline = consumer.next_deadline();
    assert!(
        deadline.is_none_or(|deadline| deadline > now),
        "the deadline {deadline:?} is not after {now:?}"
    );
    requests
}

/// Answers the Metadata request of `consumer` with `topics`.
fn answer_metadata(
    consumer: &mut ClassicConsumer,
    now: Instant,
    topics: &[(&str, i32)],
) -> Result<(), Error> {
    let request = next_request(consumer, now)?;
    _ = body::<MetadataRequest>(&request)?;
    consumer.on_response(request.id, Ok(metadata(topics)), now);
    Ok(())
}

/// Returns a consumer of `config`, which has assigned itself `partitions` of [`TOPIC`] by hand
/// and has its metadata.
fn assigned(
    config: ConsumerConfig,
    partitions: &[i32],
    now: Instant,
) -> Result<ClassicConsumer, Error> {
    let mut consumer = ClassicConsumer::new(config)?;
    consumer.assign(partitions.iter().map(|index| tp(*index)), now)?;
    answer_metadata(&mut consumer, now, &[(TOPIC, 4)])?;
    Ok(consumer)
}

/// Returns a consumer of `config`, which has assigned itself `partitions` of [`TOPIC`], each at
/// `offset`.
fn positioned(
    config: ConsumerConfig,
    partitions: &[i32],
    offset: i64,
    now: Instant,
) -> Result<ClassicConsumer, Error> {
    let mut consumer = assigned(config, partitions, now)?;
    for index in partitions {
        consumer.seek(&tp(*index), offset)?;
    }
    Ok(consumer)
}

/// Returns the next request of `consumer`, and its Fetch request.
fn fetch_request(
    consumer: &mut ClassicConsumer,
    now: Instant,
) -> Result<(OutboundRequest, FetchRequest), Error> {
    let request = next_request(consumer, now)?;
    let fetch = body::<FetchRequest>(&request)?;
    Ok((request, fetch))
}

/// Returns the offset and the partition of each partition in `fetch`.
fn fetched_offsets(fetch: &FetchRequest) -> Vec<(i32, i64)> {
    fetch
        .topics
        .as_deref()
        .unwrap_or_default()
        .iter()
        .flat_map(|topic| topic.partitions.as_deref().unwrap_or_default())
        .map(|partition| (partition.partition, partition.fetch_offset))
        .collect()
}

/// A batch at `base_offset` of a record for each of `values`, each value its own key.
fn batch_builder(base_offset: i64, values: &[&str]) -> inflated::Builder {
    values.iter().enumerate().fold(
        inflated::Batch::builder()
            .base_offset(base_offset)
            .base_timestamp(1_000)
            .last_offset_delta(i32::try_from(values.len()).unwrap_or(1) - 1),
        |builder, (delta, value)| {
            builder.record(
                Record::builder()
                    .offset_delta(i32::try_from(delta).unwrap_or_default())
                    .timestamp_delta(i64::try_from(delta).unwrap_or_default())
                    .key(Some(Bytes::copy_from_slice(value.as_bytes())))
                    .value(Some(Bytes::copy_from_slice(value.as_bytes()))),
            )
        },
    )
}

fn batch(base_offset: i64, values: &[&str]) -> Result<deflated::Batch, Error> {
    batch_builder(base_offset, values)
        .build()
        .and_then(deflated::Batch::try_from)
}

/// A batch at `base_offset` of `count` records, whose values are their offsets.
pub(super) fn records(base_offset: i64, count: i64) -> Result<deflated::Batch, Error> {
    let values = (base_offset..base_offset + count)
        .map(|offset| offset.to_string())
        .collect::<Vec<_>>();
    batch(
        base_offset,
        &values.iter().map(String::as_str).collect::<Vec<_>>(),
    )
}

/// A control batch at `offset` of `producer_id` that ends a transaction: with a commit when
/// `commit` is set, and with an abort otherwise.
pub(super) fn control(
    offset: i64,
    producer_id: i64,
    commit: bool,
) -> Result<deflated::Batch, Error> {
    let marker = if commit {
        ControlBatch::default().commit()
    } else {
        ControlBatch::default().abort()
    };

    inflated::Batch::builder()
        .base_offset(offset)
        .producer_id(producer_id)
        .producer_epoch(0)
        .attributes(
            BatchAttribute::default()
                .transaction(true)
                .control(true)
                .into(),
        )
        .record(
            Record::builder()
                .key(Some(Bytes::try_from(marker)?))
                .value(Some(Bytes::try_from(EndTransactionMarker::default())?)),
        )
        .build()
        .and_then(deflated::Batch::try_from)
}

/// A transactional batch of `producer_id` at `base_offset`, of a record for each of `values`.
pub(super) fn transactional(
    base_offset: i64,
    producer_id: i64,
    values: &[&str],
) -> Result<deflated::Batch, Error> {
    batch_builder(base_offset, values)
        .producer_id(producer_id)
        .producer_epoch(0)
        .base_sequence(0)
        .attributes(BatchAttribute::default().transaction(true).into())
        .build()
        .and_then(deflated::Batch::try_from)
}

/// The data of partition `index` in a fetch response, with `batches`, and with `high_watermark`
/// as its high watermark and its last stable offset.
pub(super) fn partition_data(
    index: i32,
    batches: Vec<deflated::Batch>,
    high_watermark: i64,
) -> PartitionData {
    PartitionData::default()
        .partition_index(index)
        .high_watermark(high_watermark)
        .last_stable_offset(Some(high_watermark))
        .log_start_offset(Some(0))
        .aborted_transactions(Some(Vec::new()))
        .records(Some(deflated::Frame { batches }))
}

fn partition_error(index: i32, error: ErrorCode) -> PartitionData {
    PartitionData::default()
        .partition_index(index)
        .error_code(error.into())
        .high_watermark(-1)
}

/// A Fetch response for [`TOPIC`] with `partitions`.
fn fetched(partitions: Vec<PartitionData>) -> Body {
    FetchResponse::default()
        .error_code(Some(0))
        .session_id(Some(0))
        .responses(Some(vec![
            FetchableTopicResponse::default()
                .topic(Some(TOPIC.into()))
                .partitions(Some(partitions)),
        ]))
        .into()
}

/// Sends the next Fetch request of `consumer`, and answers it with `partitions`.
fn answer_fetch(
    consumer: &mut ClassicConsumer,
    now: Instant,
    partitions: Vec<PartitionData>,
) -> Result<(), Error> {
    let (request, _) = fetch_request(consumer, now)?;
    consumer.on_response(request.id, Ok(fetched(partitions)), now);
    Ok(())
}

fn offsets(records: &[ConsumerRecord]) -> Vec<i64> {
    records.iter().map(|record| record.offset).collect()
}

/// A ListOffsets response for [`TOPIC`] with the error and the offset of each partition.
fn listed_offsets(partitions: &[(i32, ErrorCode, i64)]) -> Body {
    ListOffsetsResponse::default()
        .topics(Some(vec![
            ListOffsetsTopicResponse::default()
                .name(TOPIC.into())
                .partitions(Some(
                    partitions
                        .iter()
                        .map(|(index, error, offset)| {
                            ListOffsetsPartitionResponse::default()
                                .partition_index(*index)
                                .error_code((*error).into())
                                .timestamp(Some(-1))
                                .offset(Some(*offset))
                                .leader_epoch(Some(LEADER_EPOCH))
                        })
                        .collect(),
                )),
        ]))
        .into()
}

/// An OffsetFetch response of version 8 for [`GROUP_ID`], with `group_error`, and with the
/// error and the committed offset of each partition of [`TOPIC`].
fn committed_offsets(group_error: ErrorCode, partitions: &[(i32, ErrorCode, i64)]) -> Body {
    OffsetFetchResponse::default()
        .groups(Some(vec![
            OffsetFetchResponseGroup::default()
                .group_id(GROUP_ID.into())
                .error_code(group_error.into())
                .topics(Some(vec![
                    OffsetFetchResponseTopics::default()
                        .name(TOPIC.into())
                        .partitions(Some(
                            partitions
                                .iter()
                                .map(|(index, error, offset)| {
                                    OffsetFetchResponsePartitions::default()
                                        .partition_index(*index)
                                        .error_code((*error).into())
                                        .committed_offset(*offset)
                                        .committed_leader_epoch(-1)
                                })
                                .collect(),
                        )),
                ])),
        ]))
        .into()
}

fn found_coordinator() -> Body {
    FindCoordinatorResponse::default()
        .coordinators(Some(vec![
            FoundCoordinator::default()
                .key(GROUP_ID.into())
                .node_id(NODE_ID)
                .host("localhost".into())
                .port(9092),
        ]))
        .into()
}

/// The bytes of an assignment of `partitions` of [`TOPIC`].
fn assignment(partitions: &[i32]) -> Result<Bytes, Error> {
    Bytes::try_from(
        &MemberAssignment::default()
            .version(ConsumerProtocolSubscription::V3)
            .assignment(
                ConsumerProtocolAssignment::default().assigned_partitions(vec![TopicPartition {
                    topic: TOPIC.into(),
                    partitions: partitions.to_vec(),
                }]),
            ),
    )
}

/// Answers the requests of `consumer` that look up the coordinator and the metadata, and join
/// the group as a follower in `generation_id` with `partitions` of [`TOPIC`]. Returns the first
/// request of another kind.
fn join_group(
    consumer: &mut ClassicConsumer,
    now: Instant,
    generation_id: i32,
    partitions: &[i32],
) -> Result<Option<OutboundRequest>, Error> {
    let protocol = match consumer
        .member()
        .map(ClassicGroupMember::rebalance_protocol)
    {
        Some(crate::consumer::RebalanceProtocol::Cooperative) => Assignor::COOPERATIVE_STICKY,
        _ => Assignor::RANGE,
    };

    for _ in 0..16 {
        let Some(request) = consumer.next_request(now) else {
            return Ok(None);
        };

        let response: Body = match &request.body {
            Body::FindCoordinatorRequest(_) => found_coordinator(),
            Body::MetadataRequest(_) => metadata(&[(TOPIC, 4)]),
            Body::JoinGroupRequest(_) => JoinGroupResponse::default()
                .generation_id(generation_id)
                .protocol_type(Some(CONSUMER.into()))
                .protocol_name(Some(protocol.into()))
                .leader("leader".into())
                .member_id(MEMBER_ID.into())
                .members(Some(Vec::new()))
                .into(),
            Body::SyncGroupRequest(_) => SyncGroupResponse::default()
                .protocol_type(Some(CONSUMER.into()))
                .assignment(assignment(partitions)?)
                .into(),
            _ => return Ok(Some(request)),
        };

        consumer.on_response(request.id, Ok(response), now);
    }

    Err(Error::Message("the consumer did not settle".into()))
}

/// Returns the JoinGroup response that makes the consumer under test lead `generation_id`,
/// alone, subscribed to [`TOPIC`].
fn leading(generation_id: i32) -> Result<Body, Error> {
    let subscription = Bytes::try_from(
        &crate::consumer::MemberMetadata::default()
            .version(ConsumerProtocolSubscription::V3)
            .subscription(ConsumerProtocolSubscription::default().topics([TOPIC.to_owned()])),
    )?;
    Ok(JoinGroupResponse::default()
        .generation_id(generation_id)
        .protocol_type(Some(CONSUMER.into()))
        .protocol_name(Some(Assignor::RANGE.into()))
        .leader(MEMBER_ID.into())
        .member_id(MEMBER_ID.into())
        .members(Some(vec![
            crate::join_group_response::JoinGroupResponseMember::default()
                .member_id(MEMBER_ID.into())
                .metadata(subscription),
        ]))
        .into())
}

/// Returns the topics of each Metadata request among `requests`.
fn requested_topics(requests: &[OutboundRequest]) -> Result<Vec<Vec<String>>, Error> {
    requests
        .iter()
        .filter(|request| matches!(request.body, Body::MetadataRequest(_)))
        .map(|request| {
            Ok(body::<MetadataRequest>(request)?
                .topics
                .unwrap_or_default()
                .into_iter()
                .filter_map(|topic| topic.name)
                .collect())
        })
        .collect()
}

/// Returns a consumer of `config` that subscribes to [`TOPIC`], and is stable in generation 1
/// with `partitions`, with its events read. Returns the first request after the join.
fn joined(
    config: ConsumerConfig,
    partitions: &[i32],
    now: Instant,
) -> Result<(ClassicConsumer, Option<OutboundRequest>), Error> {
    let mut consumer = ClassicConsumer::new(config)?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;
    let request = join_group(&mut consumer, now, 1, partitions)?;
    assert_eq!(
        Some(MemberState::Stable),
        consumer.member().map(ClassicGroupMember::state)
    );
    _ = events(&mut consumer);
    Ok((consumer, request))
}

/// Answers `request`, an OffsetFetch request, with a committed offset for each of
/// `partitions`.
fn answer_committed(
    consumer: &mut ClassicConsumer,
    request: &OutboundRequest,
    now: Instant,
    partitions: &[(i32, i64)],
) -> Result<(), Error> {
    _ = body::<OffsetFetchRequest>(request)?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(
            ErrorCode::None,
            &partitions
                .iter()
                .map(|(index, offset)| (*index, ErrorCode::None, *offset))
                .collect::<Vec<_>>(),
        )),
        now,
    );
    Ok(())
}

/// Returns a consumer of `config` in the group with `partitions` of [`TOPIC`], each at its
/// committed offset 0.
fn consuming(
    config: ConsumerConfig,
    partitions: &[i32],
    now: Instant,
) -> Result<ClassicConsumer, Error> {
    let (mut consumer, request) = joined(config, partitions, now)?;
    let request = request.ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    answer_committed(
        &mut consumer,
        &request,
        now,
        &partitions
            .iter()
            .map(|index| (*index, 0))
            .collect::<Vec<_>>(),
    )?;
    Ok(consumer)
}

#[test]
fn consumer_without_a_group_refuses_auto_commit() {
    let config = ConsumerConfig {
        enable_auto_commit: true,
        ..manual()
    };

    assert_matches!(
        ClassicConsumer::new(config),
        Err(Error::Consumer(ConsumerError::AutoCommitWithoutGroup))
    );
}

#[test]
fn configuration_refuses_zero_poll_records_and_negative_sizes() {
    assert_matches!(
        ClassicConsumer::new(ConsumerConfig {
            max_poll_records: 0,
            ..manual()
        }),
        Err(Error::Consumer(ConsumerError::NoPollRecords))
    );

    for config in [
        ConsumerConfig {
            fetch_min_bytes: -1,
            ..manual()
        },
        ConsumerConfig {
            fetch_max_bytes: -1,
            ..manual()
        },
        ConsumerConfig {
            max_partition_fetch_bytes: -1,
            ..manual()
        },
    ] {
        assert_matches!(
            ClassicConsumer::new(config),
            Err(Error::Consumer(ConsumerError::NegativeSetting(_)))
        );
    }
}

/// The consumer refuses a `client.rack`: it cannot fetch from the follower that a broker
/// prefers for the rack, and the leader returns no records to a consumer that it redirects.
#[test]
fn client_rack_is_refused() {
    assert_matches!(
        ClassicConsumer::new(ConsumerConfig {
            client_rack: "rack-1".into(),
            ..manual()
        }),
        Err(Error::Consumer(ConsumerError::ClientRackUnsupported))
    );
}

/// An empty group id is no group, so its configuration has auto-commit off, as for `None`, and
/// a consumer accepts it.
#[test]
fn empty_group_id_is_no_group() -> Result<(), Error> {
    for group_id in [None, Some(String::new())] {
        let config = ConsumerConfig::new(group_id);
        assert_eq!(None, config.group_id());
        assert!(!config.enable_auto_commit);
        let consumer = ClassicConsumer::new(config)?;
        assert!(consumer.member().is_none());
    }
    Ok(())
}

#[test]
fn defaults_are_kafkas() {
    let config = ConsumerConfig::new(Some(GROUP_ID.into()));

    assert_eq!(1, config.fetch_min_bytes);
    assert_eq!(52_428_800, config.fetch_max_bytes);
    assert_eq!(Duration::from_millis(500), config.fetch_max_wait);
    assert_eq!(1_048_576, config.max_partition_fetch_bytes);
    assert_eq!(500, config.max_poll_records);
    assert_eq!(Some(OffsetResetStrategy::Latest), config.auto_offset_reset);
    assert!(config.enable_auto_commit);
    assert_eq!(Duration::from_secs(5), config.auto_commit_interval);
    assert_eq!(IsolationLevel::ReadUncommitted, config.isolation_level);
    assert_eq!(Duration::from_secs(60), config.default_api_timeout);
    assert_eq!(Duration::from_secs(30), config.member.request_timeout);
    assert!(config.member.allow_auto_create_topics);
    assert!(!ConsumerConfig::new(None).enable_auto_commit);
    assert_eq!(None, ConsumerConfig::new(None).group_id());
}

/// A driver that answers a request with the response of another API has a bug. The consumer
/// raises it from the next poll.
#[test]
fn response_of_another_api_is_raised() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    let (request, _) = fetch_request(&mut consumer, now)?;

    consumer.on_response(request.id, Ok(listed_offsets(&[])), now);

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::UnexpectedResponse {
            expected: "FetchResponse",
            received: "ListOffsetsResponse",
        }))
    );
    Ok(())
}

/// An OffsetCommit response for [`TOPIC`] with the error of each partition.
fn commit_response(partitions: &[(i32, ErrorCode)]) -> Body {
    OffsetCommitResponse::default()
        .topics(Some(vec![
            crate::offset_commit_response::OffsetCommitResponseTopic::default()
                .name(TOPIC.into())
                .partitions(Some(
                    partitions
                        .iter()
                        .map(|(index, error)| {
                            crate::offset_commit_response::OffsetCommitResponsePartition::default()
                                .partition_index(*index)
                                .error_code((*error).into())
                        })
                        .collect(),
                )),
        ]))
        .into()
}

/// Returns the next request of `consumer`, an OffsetCommit request, with the offset of each
/// partition in it.
fn commit_request(
    consumer: &mut ClassicConsumer,
    now: Instant,
) -> Result<(OutboundRequest, Vec<(i32, i64)>), Error> {
    let mut request = next_request(consumer, now)?;

    // The member sends its heartbeats in between.
    while matches!(request.body, Body::HeartbeatRequest(_)) {
        consumer.on_response(
            request.id,
            Ok(crate::HeartbeatResponse::default().into()),
            now,
        );
        request = next_request(consumer, now)?;
    }

    let commit = body::<crate::OffsetCommitRequest>(&request)?;
    let offsets = commit
        .topics
        .as_deref()
        .unwrap_or_default()
        .iter()
        .flat_map(|topic| topic.partitions.as_deref().unwrap_or_default())
        .map(|partition| (partition.partition_index, partition.committed_offset))
        .collect();
    Ok((request, offsets))
}

/// Returns each commit that `events` completed, with its result.
fn completed_commits(events: &[ConsumerEvent]) -> Vec<(CommitHandle, &Result<(), Error>)> {
    events
        .iter()
        .filter_map(|event| match event {
            ConsumerEvent::CommitCompleted { handle, result, .. } => Some((*handle, result)),
            _ => None,
        })
        .collect()
}
