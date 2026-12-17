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

//! A rebalance whose auto-commit holds back the revocation event: the listener of the
//! subscription that the application ends meanwhile still hears of the revocation.

use async_trait::async_trait;
use bytes::Bytes;
use nisshi_sans_io::{
    Body, ErrorCode, FindCoordinatorResponse, JoinGroupResponse, MetadataResponse,
    OffsetCommitResponse, OffsetFetchResponse, SyncGroupResponse,
    consumer::{
        Assignor, CONSUMER, ConsumerProtocolAssignment, ConsumerProtocolSubscription,
        MemberAssignment, TopicPartition, classic::ConsumerConfig, member::MemberConfig,
    },
    find_coordinator_response::Coordinator,
    metadata_response::{MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic},
    offset_commit_response::{OffsetCommitResponsePartition, OffsetCommitResponseTopic},
    offset_fetch_response::{
        OffsetFetchResponseGroup, OffsetFetchResponsePartitions, OffsetFetchResponseTopics,
    },
};
use tokio::{net::TcpListener, time::sleep};

use super::*;
use crate::{Consumer, consumer::NoRebalanceListener};

const TOPIC: &str = "topic";
const GROUP_ID: &str = "group";

/// A listener that records the partitions of each revocation.
#[derive(Clone, Default)]
struct Revocations(Arc<Mutex<Vec<BTreeSet<Partition>>>>);

impl Revocations {
    fn heard(&self) -> Vec<BTreeSet<Partition>> {
        self.0.lock().unwrap().clone()
    }
}

#[async_trait]
impl RebalanceListener for Revocations {
    async fn on_partitions_revoked(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        self.0.lock().unwrap().push(partitions.clone());
    }
}

/// Returns a port that accepts connections and never answers, so that every request of the
/// driver to it waits for its timeout.
async fn silent_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    _ = tokio::spawn(async move {
        let mut accepted = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            accepted.push(stream);
        }
    });
    port
}

/// Returns a consumer with auto-commit that owns partition 0 of [`TOPIC`] at offset 0, with
/// its coordinator on `coordinator_port`, and that has started a rebalance whose auto-commit
/// holds back the revocation, with the OffsetCommit request of that commit.
fn holding_a_revocation(
    coordinator_port: u16,
    now: std::time::Instant,
) -> (ClassicConsumer, OutboundRequest) {
    let mut config = ConsumerConfig::new(Some(GROUP_ID.into()));
    config.member = MemberConfig {
        assignors: vec![Assignor::Range],
        ..config.member
    };
    config.enable_auto_commit = true;
    let mut consumer = ClassicConsumer::new(config).unwrap();
    consumer.subscribe([TOPIC.to_owned()], now).unwrap();
    _ = consumer.poll(now).unwrap();

    let assignment = Bytes::try_from(
        &MemberAssignment::default()
            .version(ConsumerProtocolSubscription::V3)
            .assignment(
                ConsumerProtocolAssignment::default().assigned_partitions(vec![TopicPartition {
                    topic: TOPIC.into(),
                    partitions: vec![0],
                }]),
            ),
    )
    .unwrap();

    let mut positioned = false;
    let mut rebalanced = false;
    for _ in 0..32 {
        let Some(request) = consumer.next_request(now) else {
            // The member is stable, and the consumer has its positions: the rebalance starts.
            assert!(positioned && !rebalanced, "the consumer stopped");
            consumer.enforce_rebalance(None).unwrap();
            rebalanced = true;
            continue;
        };
        let response: Body = match &request.body {
            Body::MetadataRequest(_) => MetadataResponse::default()
                .brokers(Some(vec![
                    MetadataResponseBroker::default()
                        .node_id(1)
                        .host("127.0.0.1".into())
                        .port(coordinator_port.into()),
                ]))
                .topics(Some(vec![
                    MetadataResponseTopic::default()
                        .name(Some(TOPIC.into()))
                        .partitions(Some(vec![
                            MetadataResponsePartition::default()
                                .partition_index(0)
                                .leader_id(1),
                        ])),
                ]))
                .into(),
            Body::FindCoordinatorRequest(_) => FindCoordinatorResponse::default()
                .coordinators(Some(vec![
                    Coordinator::default()
                        .key(GROUP_ID.into())
                        .node_id(1)
                        .host("127.0.0.1".into())
                        .port(coordinator_port.into()),
                ]))
                .into(),
            Body::JoinGroupRequest(_) => JoinGroupResponse::default()
                .generation_id(1)
                .protocol_type(Some(CONSUMER.into()))
                .protocol_name(Some(Assignor::RANGE.into()))
                .leader("leader".into())
                .member_id("member".into())
                .members(Some(Vec::new()))
                .into(),
            Body::SyncGroupRequest(_) => SyncGroupResponse::default()
                .protocol_type(Some(CONSUMER.into()))
                .assignment(assignment.clone())
                .into(),
            Body::OffsetFetchRequest(_) => {
                positioned = true;
                OffsetFetchResponse::default()
                    .groups(Some(vec![
                        OffsetFetchResponseGroup::default()
                            .group_id(GROUP_ID.into())
                            .topics(Some(vec![
                                OffsetFetchResponseTopics::default()
                                    .name(TOPIC.into())
                                    .partitions(Some(vec![
                                        OffsetFetchResponsePartitions::default()
                                            .partition_index(0)
                                            .committed_offset(0)
                                            .committed_leader_epoch(-1),
                                    ])),
                            ])),
                    ]))
                    .into()
            }
            Body::OffsetCommitRequest(_) if rebalanced => {
                while consumer.next_event().is_some() {}
                assert!(consumer.is_revoking());
                return (consumer, request);
            }
            // The other requests, such as a Fetch or a heartbeat, wait unanswered.
            _ => continue,
        };
        consumer.on_response(request.id, Ok(response), now);
    }
    panic!("the consumer did not hold back a revocation");
}

/// Returns the OffsetCommit response that accepts the commit of partition 0.
fn committed() -> Body {
    OffsetCommitResponse::default()
        .topics(Some(vec![
            OffsetCommitResponseTopic::default()
                .name(TOPIC.into())
                .partitions(Some(vec![
                    OffsetCommitResponsePartition::default()
                        .partition_index(0)
                        .error_code(ErrorCode::None.into()),
                ])),
        ]))
        .into()
}

/// Returns a consumer whose driver runs, with the consumer of [`holding_a_revocation`] and
/// `listener` as the listener of its subscription, and the held commit's request.
async fn consumer_holding_a_revocation(listener: Revocations) -> (Consumer, OutboundRequest) {
    let port = silent_port().await;
    let consumer = Consumer::new([
        ("bootstrap.servers", format!("127.0.0.1:{port}")),
        ("group.id", GROUP_ID.into()),
    ])
    .unwrap();
    let (held, commit) = holding_a_revocation(port, std::time::Instant::now());
    consumer
        .shared
        .update(|state| {
            state.consumer = held;
            state.listener = Some(Listener(Arc::new(listener)));
        })
        .unwrap();
    (consumer, commit)
}

/// Answers the held commit, which releases the revocation event.
fn answer(consumer: &Consumer, commit: &OutboundRequest) {
    consumer
        .shared
        .update(|state| {
            state
                .consumer
                .on_response(commit.id, Ok(committed()), std::time::Instant::now());
        })
        .unwrap();
    consumer.shared.changes.notify();
}

/// An empty subscription while an auto-commit holds back a revocation keeps the listener
/// until the revocation event takes it, so that the listener of the subscription that ends
/// hears of the partitions, as in Kafka.
#[tokio::test]
async fn empty_subscription_keeps_the_listener_for_a_held_revocation() {
    let listener = Revocations::default();
    let (consumer, commit) = consumer_holding_a_revocation(listener.clone()).await;

    consumer
        .subscribe(Vec::<String>::new(), NoRebalanceListener)
        .unwrap();
    answer(&consumer, &commit);

    let PollStep::Rebalance(revocation) = consumer.try_poll().unwrap() else {
        panic!("expected the revocation");
    };
    consumer.run_listener(&revocation).await;
    assert_eq!(
        vec![BTreeSet::from([Partition::new(TOPIC, 0)])],
        listener.heard()
    );
    assert!(
        consumer
            .shared
            .update(|state| state.listener.is_none())
            .unwrap()
    );
}

/// An unsubscribe while an auto-commit holds back a revocation waits for the commit, and
/// runs the listener before it returns.
#[tokio::test]
async fn unsubscribe_delivers_a_held_revocation_before_it_returns() {
    let listener = Revocations::default();
    let (consumer, commit) = consumer_holding_a_revocation(listener.clone()).await;
    let consumer = Arc::new(consumer);

    let unsubscribing = tokio::spawn({
        let consumer = Arc::clone(&consumer);
        async move { consumer.unsubscribe().await }
    });
    sleep(Duration::from_millis(200)).await;
    assert!(!unsubscribing.is_finished());
    assert!(listener.heard().is_empty());

    answer(&consumer, &commit);
    tokio::time::timeout(Duration::from_secs(5), unsubscribing)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        vec![BTreeSet::from([Partition::new(TOPIC, 0)])],
        listener.heard()
    );
}
