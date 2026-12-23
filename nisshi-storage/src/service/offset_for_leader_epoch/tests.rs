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
    future::pending,
    sync::{Arc, Mutex},
};

use nisshi_sans_io::{
    ErrorCode, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse, RequestInput,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
    offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic},
};
use rama::{Service as _, extensions::Extensions};
use tokio::time::{Duration, Instant, sleep};

use super::{OFFSET_FOR_LEADER_EPOCH_CONCURRENCY, OffsetForLeaderEpochService};
use crate::{
    ByteLimit, Error, OffsetStage, Result,
    service::{read_deadline::OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE, read_share::FetchReadShare},
    storage_double::storage_double,
};

/// The offsets that partition 0 of topic `t` has in storage.
const CURRENT: OffsetStage = OffsetStage {
    last_stable: 8,
    high_watermark: 10,
    log_start: 3,
};

/// An engine whose cached offsets of partition 0 of topic `t` are behind [`CURRENT`], as a
/// dynostore broker's are after another broker's produce. Partition 1 is deleted after the
/// metadata read, partition 2 fails, and partition 9 never answers. It records the partitions
/// whose offsets it was asked for.
#[derive(Clone, Debug, Default)]
struct Partitions {
    asked: Arc<Mutex<Vec<i32>>>,
    fetch_permits: Option<usize>,
}

storage_double!(Partitions {
    async fn fetch(
        &self,
        _topition: &Topition,
        _offset: i64,
        _min_bytes: u32,
        _limit: ByteLimit,
        _isolation_level: IsolationLevel,
        _fetched_sender: FetchedSender,
    ) -> Result<ReadEnd> {
        unimplemented!()
    }

    async fn offset_stage(&self, _topition: &Topition) -> Result<OffsetStage> {
        Ok(OffsetStage {
            high_watermark: 5,
            last_stable: 5,
            ..CURRENT
        })
    }

    async fn current_offset_stage(&self, topition: &Topition) -> Result<OffsetStage> {
        let _permit = match self.fetch_permits {
            Some(limit) => FetchReadShare::acquire(limit).await?,
            None => None,
        };
        self.asked.lock().unwrap().push(topition.partition());

        match (topition.topic(), topition.partition()) {
            ("t" | "other", 0) => Ok(CURRENT),
            ("t", 2) => Err(Error::Api(ErrorCode::KafkaStorageError)),
            ("t" | "slow", 9) => pending().await,
            _ => Err(Error::Api(ErrorCode::UnknownTopicOrPartition)),
        }
    }

    async fn metadata(&self, topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
        let name = match topics.unwrap_or_default() {
            [TopicId::Name(name)] => name.as_str(),
            topics => unimplemented!("{topics:?}"),
        };

        if name == "slow" {
            sleep(Duration::from_secs(2)).await;
        }
        let topic = match name {
            "t" | "other" | "slow" => MetadataResponseTopic::default()
                .error_code(ErrorCode::None.into())
                .name(Some(name.into()))
                .partitions(Some(
                    (0..10)
                        .map(|index| {
                            MetadataResponsePartition::default().partition_index(index)
                        })
                        .collect(),
                )),
            "stalled" => return pending().await,
            "down" => return Err(Error::Api(ErrorCode::KafkaStorageError)),
            _ => MetadataResponseTopic::default()
                .error_code(ErrorCode::UnknownTopicOrPartition.into())
                .name(Some(name.into())),
        };

        Ok(MetadataResponse {
            cluster: None,
            controller: None,
            brokers: vec![],
            topics: vec![topic],
        })
    }

    async fn aborted_transactions(
        &self,
        _topition: &Topition,
        _offset: i64,
        _last_stable_offset: i64,
    ) -> Result<Vec<AbortedTransaction>> {
        unimplemented!()
    }
});

/// A partition of a request: its index, `current_leader_epoch` and `leader_epoch`.
struct Asked {
    partition: i32,
    current_leader_epoch: Option<i32>,
    leader_epoch: i32,
}

fn asked(partition: i32, current_leader_epoch: Option<i32>, leader_epoch: i32) -> Asked {
    Asked {
        partition,
        current_leader_epoch,
        leader_epoch,
    }
}

fn request(topics: &[(&str, &[Asked])]) -> RequestInput<OffsetForLeaderEpochRequest> {
    RequestInput {
        request: OffsetForLeaderEpochRequest::default()
            .replica_id(Some(-1))
            .topics(Some(
                topics
                    .iter()
                    .map(|(name, partitions)| {
                        OffsetForLeaderTopic::default()
                            .topic((*name).into())
                            .partitions(Some(
                                partitions
                                    .iter()
                                    .map(|asked| {
                                        OffsetForLeaderPartition::default()
                                            .partition(asked.partition)
                                            .current_leader_epoch(asked.current_leader_epoch)
                                            .leader_epoch(asked.leader_epoch)
                                    })
                                    .collect(),
                            ))
                    })
                    .collect(),
            )),
        extensions: Extensions::new(),
    }
}

/// Each answered partition as (topic, partition, error code, leader epoch, end offset).
fn answered(response: &OffsetForLeaderEpochResponse) -> Vec<(String, i32, ErrorCode, i32, i64)> {
    response
        .topics
        .iter()
        .flatten()
        .flat_map(|topic| {
            topic.partitions.iter().flatten().map(|partition| {
                (
                    topic.topic.clone(),
                    partition.partition,
                    ErrorCode::try_from(partition.error_code).unwrap(),
                    partition.leader_epoch.unwrap_or(-1),
                    partition.end_offset,
                )
            })
        })
        .collect()
}

#[tokio::test]
async fn the_end_offset_is_the_current_high_watermark_not_the_cached_one() -> Result<()> {
    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(request(&[("t", &[asked(0, Some(0), 0)])]))
    .await?;

    assert_eq!(
        vec![("t".into(), 0, ErrorCode::None, 0, 10)],
        answered(&response)
    );

    Ok(())
}

#[tokio::test]
async fn an_epoch_before_the_first_answers_the_log_start() -> Result<()> {
    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(request(&[("t", &[asked(0, Some(0), -2)])]))
    .await?;

    assert_eq!(
        vec![("t".into(), 0, ErrorCode::None, -2, 3)],
        answered(&response)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_rejected_current_epoch_never_reads_the_offsets() -> Result<()> {
    let storage = Partitions::default();
    let response = OffsetForLeaderEpochService {
        storage: storage.clone(),
    }
    .serve(request(&[(
        "t",
        &[asked(2, Some(-2), 0), asked(9, Some(1), 0)],
    )]))
    .await?;

    assert_eq!(
        vec![
            ("t".into(), 2, ErrorCode::FencedLeaderEpoch, -1, -1),
            ("t".into(), 9, ErrorCode::UnknownLeaderEpoch, -1, -1),
        ],
        answered(&response)
    );
    assert!(storage.asked.lock().unwrap().is_empty());
    Ok(())
}

#[tokio::test]
async fn each_partition_is_answered_in_the_order_of_the_request() -> Result<()> {
    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(request(&[
        (
            "t",
            &[
                asked(2, Some(0), 0),
                asked(0, None, 0),
                asked(1, Some(0), 0),
            ],
        ),
        ("u", &[asked(0, Some(-1), 0)]),
        ("down", &[asked(0, Some(0), 0)]),
    ]))
    .await?;

    assert_eq!(
        vec![
            ("t".into(), 2, ErrorCode::KafkaStorageError, -1, -1),
            ("t".into(), 0, ErrorCode::None, 0, 10),
            ("t".into(), 1, ErrorCode::UnknownTopicOrPartition, -1, -1),
            ("u".into(), 0, ErrorCode::UnknownTopicOrPartition, -1, -1),
            ("down".into(), 0, ErrorCode::KafkaStorageError, -1, -1),
        ],
        answered(&response)
    );

    Ok(())
}

/// A partition index that the topic does not have, and every partition of a topic that does
/// not exist, answer `UNKNOWN_TOPIC_OR_PARTITION` without a read of their offsets, whatever
/// their current leader epoch.
#[tokio::test]
async fn an_unknown_partition_is_not_read() -> Result<()> {
    let storage = Partitions::default();

    let response = OffsetForLeaderEpochService {
        storage: storage.clone(),
    }
    .serve(request(&[
        ("t", &[asked(10, Some(1), 0), asked(-1, Some(0), 0)]),
        ("u", &[asked(0, Some(1), 0)]),
    ]))
    .await?;

    assert_eq!(
        vec![
            ("t".into(), 10, ErrorCode::UnknownTopicOrPartition, -1, -1),
            ("t".into(), -1, ErrorCode::UnknownTopicOrPartition, -1, -1),
            ("u".into(), 0, ErrorCode::UnknownTopicOrPartition, -1, -1),
        ],
        answered(&response)
    );
    assert!(storage.asked.lock().unwrap().is_empty());

    Ok(())
}

#[tokio::test]
async fn a_request_without_topics_answers_no_topics() -> Result<()> {
    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(RequestInput {
        request: OffsetForLeaderEpochRequest::default().topics(None),
        extensions: Extensions::new(),
    })
    .await?;

    assert_eq!(Some(vec![]), response.topics);

    Ok(())
}

/// A partition that is slow in storage answers `REQUEST_TIMED_OUT` at the deadline, and the
/// partitions either side of it get their answers.
#[tokio::test(start_paused = true)]
async fn a_slow_partition_times_out_alone() -> Result<()> {
    let started_at = Instant::now();

    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(request(&[(
        "t",
        &[
            asked(0, Some(0), 0),
            asked(9, Some(0), 0),
            asked(0, Some(0), 0),
        ],
    )]))
    .await?;

    assert_eq!(OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE, started_at.elapsed());
    assert_eq!(
        vec![
            ("t".into(), 0, ErrorCode::None, 0, 10),
            ("t".into(), 9, ErrorCode::RequestTimedOut, -1, -1),
            ("t".into(), 0, ErrorCode::None, 0, 10),
        ],
        answered(&response)
    );

    Ok(())
}

/// At most `OFFSET_FOR_LEADER_EPOCH_CONCURRENCY` partitions are read at once, and a partition
/// that has not started at the deadline is never sent to storage.
#[tokio::test(start_paused = true)]
async fn partitions_not_started_at_the_deadline_are_not_read() -> Result<()> {
    let storage = Partitions::default();

    let partitions = (0..OFFSET_FOR_LEADER_EPOCH_CONCURRENCY + 1)
        .map(|_| asked(9, Some(0), 0))
        .chain([asked(0, Some(0), 0)])
        .collect::<Vec<_>>();

    let response = OffsetForLeaderEpochService {
        storage: storage.clone(),
    }
    .serve(request(&[("t", &partitions)]))
    .await?;

    let expected = partitions
        .iter()
        .map(|asked| {
            (
                "t".into(),
                asked.partition,
                ErrorCode::RequestTimedOut,
                -1,
                -1,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(expected, answered(&response));
    assert_eq!(
        OFFSET_FOR_LEADER_EPOCH_CONCURRENCY,
        storage.asked.lock().unwrap().len()
    );

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metadata_and_offsets_share_the_five_second_deadline() -> Result<()> {
    let storage = Partitions::default();
    let started_at = Instant::now();
    let response = OffsetForLeaderEpochService {
        storage: storage.clone(),
    }
    .serve(request(&[("slow", &[asked(9, Some(0), 0)])]))
    .await?;

    assert_eq!(Duration::from_secs(5), started_at.elapsed());
    assert_eq!(&[9], storage.asked.lock().unwrap().as_slice());
    assert_eq!(
        vec![("slow".into(), 9, ErrorCode::RequestTimedOut, -1, -1)],
        answered(&response)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_topic_without_partitions_skips_metadata_and_keeps_its_place() -> Result<()> {
    let started_at = Instant::now();
    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(request(&[("stalled", &[]), ("t", &[asked(0, Some(0), 0)])]))
    .await?;

    assert_eq!(Duration::ZERO, started_at.elapsed());
    let topics = response.topics.as_ref().unwrap();
    assert_eq!(2, topics.len());
    assert_eq!("stalled", topics[0].topic);
    assert_eq!(Some(vec![]), topics[0].partitions);
    assert_eq!(
        vec![("t".into(), 0, ErrorCode::None, 0, 10)],
        answered(&response)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn stalled_metadata_times_out_only_its_own_topic() -> Result<()> {
    let started_at = Instant::now();
    let response = OffsetForLeaderEpochService {
        storage: Partitions::default(),
    }
    .serve(request(&[
        ("t", &[asked(0, Some(0), 0)]),
        ("stalled", &[asked(0, Some(0), 0)]),
        ("other", &[asked(0, Some(0), 0)]),
    ]))
    .await?;

    assert_eq!(OFFSET_FOR_LEADER_EPOCH_READ_DEADLINE, started_at.elapsed());
    assert_eq!(
        vec![
            ("t".into(), 0, ErrorCode::None, 0, 10),
            ("stalled".into(), 0, ErrorCode::RequestTimedOut, -1, -1),
            ("other".into(), 0, ErrorCode::None, 0, 10),
        ],
        answered(&response)
    );

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn offset_reads_share_fetch_permits_on_the_same_connection() -> Result<()> {
    let storage = Partitions {
        fetch_permits: Some(1),
        ..Partitions::default()
    };
    let input = request(&[("t", &[asked(0, Some(0), 0)])]);
    let permit = FetchReadShare::of(&input.extensions)
        .scope(FetchReadShare::acquire(1))
        .await?
        .unwrap();
    let service = OffsetForLeaderEpochService {
        storage: storage.clone(),
    };

    let response = service.serve(input.clone()).await?;
    assert_eq!(
        vec![("t".into(), 0, ErrorCode::RequestTimedOut, -1, -1)],
        answered(&response)
    );
    assert!(storage.asked.lock().unwrap().is_empty());

    drop(permit);
    let retry = service.serve(input).await?;
    assert_eq!(
        vec![("t".into(), 0, ErrorCode::None, 0, 10)],
        answered(&retry)
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metadata_and_offsets_share_one_concurrency_limit() -> Result<()> {
    let storage = Partitions::default();
    // Partition 9 holds its slot until the deadline, as does the stalled metadata read.
    let partitions = (0..OFFSET_FOR_LEADER_EPOCH_CONCURRENCY)
        .map(|_| asked(9, Some(0), 0))
        .chain([asked(0, Some(0), 0)])
        .collect::<Vec<_>>();

    let response = OffsetForLeaderEpochService {
        storage: storage.clone(),
    }
    .serve(request(&[
        ("stalled", &[asked(0, Some(0), 0)]),
        ("t", &partitions),
    ]))
    .await?;

    assert_eq!(
        OFFSET_FOR_LEADER_EPOCH_CONCURRENCY - 1,
        storage.asked.lock().unwrap().len()
    );
    let mut expected = vec![("stalled".into(), 0, ErrorCode::RequestTimedOut, -1, -1)];
    expected.extend(partitions.iter().map(|asked| {
        (
            "t".into(),
            asked.partition,
            ErrorCode::RequestTimedOut,
            -1,
            -1,
        )
    }));
    assert_eq!(expected, answered(&response));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelling_a_request_releases_the_fetch_permit() {
    let service = OffsetForLeaderEpochService {
        storage: Partitions {
            fetch_permits: Some(1),
            ..Partitions::default()
        },
    };
    let input = request(&[("t", &[asked(9, Some(0), 0)])]);
    let share = FetchReadShare::of(&input.extensions);
    let mut stalled = Box::pin(service.serve(input));
    assert!(futures::poll!(&mut stalled).is_pending());
    assert_eq!(&[9], service.storage.asked.lock().unwrap().as_slice());

    let mut permit = Box::pin(share.scope(FetchReadShare::acquire(1)));
    assert!(futures::poll!(&mut permit).is_pending());
    drop(stalled);
    std::assert_matches!(
        futures::poll!(&mut permit),
        std::task::Poll::Ready(Ok(Some(_)))
    );
}
