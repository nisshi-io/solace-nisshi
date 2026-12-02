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

use futures::{StreamExt as _, stream};
use nisshi_sans_io::{
    ApiKey, DescribeProducersRequest, DescribeProducersResponse, ErrorCode, RequestInput,
    describe_producers_request::TopicRequest,
    describe_producers_response::{PartitionResponse, ProducerState, TopicResponse},
    topic::is_valid_topic_name,
};
use rama::Service;
use tokio::time::Instant;
use tracing::{debug, instrument, warn};

use crate::{
    Error, Result, Storage, StorageOperation, Topition,
    service::{
        read_deadline::{DESCRIBE_PRODUCERS_READ_DEADLINE, ReadDeadline, TimedOut},
        storage_error_code,
    },
};

/// How many partitions of one DescribeProducers request are read from storage at once.
///
/// The value is the one of [`LIST_OFFSETS_CONCURRENCY`](crate::LIST_OFFSETS_CONCURRENCY).
pub const DESCRIBE_PRODUCERS_CONCURRENCY: usize = 4;

/// How many partitions each per-request warning of a timeout or a storage error names.
const PARTITION_SAMPLE: usize = 8;

/// What a request's partition came to.
enum Described {
    /// The partition's topic name is not valid, so storage was not called.
    InvalidTopic,

    /// The read of the partition, or the reason that the deadline stopped it.
    Read(Result<Result<Vec<ProducerState>>, TimedOut>),
}

/// A [`Service`] using its [`Storage`] taking [`DescribeProducersRequest`] returning
/// [`DescribeProducersResponse`].
///
/// Each requested partition is answered in the request's order, with the producers that
/// [`Storage::describe_producers`] returns or with the error code of its failure, so that one
/// partition's failure does not fail the others. An engine that does not keep producer state
/// answers [`ErrorCode::UnsupportedVersion`] for each partition.
///
/// A topic name that is not valid is answered with [`ErrorCode::InvalidTopicException`] for each of
/// its partitions, without a call to the storage, as Kafka does ([`KafkaApis.scala`]).
///
/// The partitions are read [`DESCRIBE_PRODUCERS_CONCURRENCY`] at a time, under one deadline for
/// the whole request: a partition that is unanswered at the deadline answers
/// [`ErrorCode::RequestTimedOut`]. Kafka reads each partition without a time limit, so it never
/// answers this code. Nisshi does, so that a slow engine, or a request with very many partitions,
/// does not hold the storage channel after its client has given up. The Java admin client fails
/// a partition that answers an error it does not handle by name, and the caller of the admin
/// client asks again ([`DescribeProducersHandler.java`]).
///
/// [`KafkaApis.scala`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L3727-L3771
/// [`DescribeProducersHandler.java`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/admin/internals/DescribeProducersHandler.java#L102-L151
#[derive(Clone, Debug)]
pub struct DescribeProducersService<G> {
    pub storage: G,
}

impl<G> ApiKey for DescribeProducersService<G> {
    const KEY: i16 = DescribeProducersRequest::KEY;
}

impl<G> DescribeProducersService<G>
where
    G: Storage,
{
    /// Reads each partition of `topics` with its own storage call, at most
    /// [`DESCRIBE_PRODUCERS_CONCURRENCY`] at once, and returns the answers in the order of the
    /// request.
    async fn describe_producers(&self, topics: &[TopicRequest]) -> Vec<TopicResponse> {
        let started_at = Instant::now();
        let deadline = started_at + DESCRIBE_PRODUCERS_READ_DEADLINE;

        // The reads are built up front (but not started) rather than in a `StreamExt::map`
        // closure, whose lifetimes keep `serve` from being `Send`.
        let reads = topics
            .iter()
            .enumerate()
            .flat_map(|(topic_index, topic)| {
                topic
                    .partition_indexes
                    .iter()
                    .flatten()
                    .map(move |partition_index| (topic_index, topic, *partition_index))
            })
            .map(|(topic_index, topic, partition_index)| async move {
                let described =
                    if is_valid_topic_name(&topic.name) {
                        Described::Read(
                            ReadDeadline::new(StorageOperation::DescribeProducers, deadline)
                                .run_until_deadline(self.storage.describe_producers(
                                    &Topition::new(&topic.name, partition_index),
                                ))
                                .await,
                        )
                    } else {
                        Described::InvalidTopic
                    };

                (topic_index, partition_index, described)
            })
            .collect::<Vec<_>>();

        // `buffered`, not `buffer_unordered`, so that the answers come in the order of the
        // request, which the response keeps.
        let mut answers = stream::iter(reads).buffered(DESCRIBE_PRODUCERS_CONCURRENCY);

        let mut responses = topics
            .iter()
            .map(|topic| {
                TopicResponse::default()
                    .name(topic.name.clone())
                    .partitions(Some(Vec::new()))
            })
            .collect::<Vec<_>>();

        let mut partitions = 0;
        let mut timed_out = Vec::new();
        let mut failed = Vec::new();

        while let Some((topic_index, partition_index, described)) = answers.next().await {
            let topic = &topics[topic_index].name;
            let partition = PartitionResponse::default().partition_index(partition_index);
            partitions += 1;

            let partition = match described {
                Described::InvalidTopic => partition
                    .error_code(ErrorCode::InvalidTopicException.into())
                    .active_producers(Some([].into())),

                Described::Read(Ok(Ok(producers))) => partition
                    .error_code(ErrorCode::None.into())
                    .active_producers(Some(producers)),

                Described::Read(Ok(Err(error))) => {
                    let topition = Topition::new(topic, partition_index);
                    let error_code = storage_error_code(&error);

                    // Each partition is at `debug!`, and one line per request follows the loop:
                    // an engine that keeps no producer state fails every partition of every
                    // request.
                    debug!(?error, ?topition, ?error_code, "describe producers");

                    failed.push((topition, error));

                    partition
                        .error_code(error_code.into())
                        .active_producers(Some([].into()))
                }

                Described::Read(Err(reason)) => {
                    timed_out.push((Topition::new(topic, partition_index), reason));

                    partition
                        .error_code(ErrorCode::RequestTimedOut.into())
                        .active_producers(Some([].into()))
                }
            };

            responses[topic_index]
                .partitions
                .get_or_insert_default()
                .push(partition);
        }

        if !timed_out.is_empty() {
            warn!(
                deadline = ?DESCRIBE_PRODUCERS_READ_DEADLINE,
                elapsed = ?started_at.elapsed(),
                timed_out = timed_out.len(),
                partitions,
                sample = ?&timed_out[..timed_out.len().min(PARTITION_SAMPLE)],
                "describe producers answered REQUEST_TIMED_OUT for partitions unread at the deadline"
            );
        }

        if let Some((_, first_error)) = failed.first() {
            warn!(
                failed = failed.len(),
                partitions,
                sample = ?failed
                    .iter()
                    .take(PARTITION_SAMPLE)
                    .map(|(topition, _)| topition)
                    .collect::<Vec<_>>(),
                ?first_error,
                "describe producers answered an error for partitions whose producers could not be read"
            );
        }

        responses
    }
}

impl<G, I> Service<I> for DescribeProducersService<G>
where
    G: Storage,
    I: Into<RequestInput<DescribeProducersRequest>> + Send + 'static,
{
    type Output = DescribeProducersResponse;
    type Error = Error;

    #[instrument(skip(self, input))]
    async fn serve(&self, input: I) -> Result<Self::Output, Self::Error> {
        let input = input.into();

        Ok(DescribeProducersResponse::default()
            .throttle_time_ms(0)
            .topics(Some(
                self.describe_producers(input.request.topics.as_deref().unwrap_or_default())
                    .await,
            )))
    }
}

#[cfg(test)]
mod tests {
    use nisshi_sans_io::{
        DescribeProducersRequest, ErrorCode, RequestInput,
        describe_producers_request::TopicRequest, describe_producers_response::ProducerState,
    };
    use rama::{Service as _, extensions::Extensions};

    use std::{
        assert_matches,
        future::pending,
        sync::{Arc, Mutex},
    };
    use tokio::time::Instant;

    use rama::Layer as _;
    use tokio_util::sync::CancellationToken;

    use super::{DESCRIBE_PRODUCERS_CONCURRENCY, DescribeProducersService};
    use crate::service::read_deadline::DESCRIBE_PRODUCERS_READ_DEADLINE;
    use crate::{
        ByteLimit, ChannelRequestLayer, Error, LatencyIntroducingStorage, ProduceRequestBatcher,
        RequestChannelService, RequestStorageService, Result, SemaphoreProxy, Storage, Topition,
        bounded_channel, storage_double::storage_double,
    };

    /// An engine that has producers on partition 0 of topic `t`, and no partition 1 or topic `u`.
    #[derive(Clone, Debug)]
    struct Producers;

    fn producer() -> ProducerState {
        ProducerState::default()
            .producer_id(42)
            .producer_epoch(1)
            .last_sequence(9)
            .last_timestamp(1_000)
            .coordinator_epoch(-1)
            .current_txn_start_offset(7)
    }

    storage_double!(Producers {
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
            unimplemented!()
        }

        async fn metadata(&self, _topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
            unimplemented!()
        }

        async fn aborted_transactions(
            &self,
            _topition: &Topition,
            _offset: i64,
            _last_stable_offset: i64,
        ) -> Result<Vec<AbortedTransaction>> {
            unimplemented!()
        }

        async fn describe_producers(&self, topition: &Topition) -> Result<Vec<ProducerState>> {
            match (topition.topic(), topition.partition()) {
                ("t", 0) => Ok(vec![producer()]),
                ("t", 2) => Ok(vec![]),
                _ => Err(Error::Api(ErrorCode::UnknownTopicOrPartition)),
            }
        }
    });

    /// An engine that never answers for partition 1, and answers the other partitions of topic `t`
    /// with a producer. It records the partitions that it was asked about.
    #[derive(Clone, Debug, Default)]
    struct Stalling {
        asked: Arc<Mutex<Vec<i32>>>,
    }

    storage_double!(Stalling {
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
            unimplemented!()
        }

        async fn metadata(&self, _topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
            unimplemented!()
        }

        async fn aborted_transactions(
            &self,
            _topition: &Topition,
            _offset: i64,
            _last_stable_offset: i64,
        ) -> Result<Vec<AbortedTransaction>> {
            unimplemented!()
        }

        async fn describe_producers(&self, topition: &Topition) -> Result<Vec<ProducerState>> {
            self.asked.lock().unwrap().push(topition.partition());

            if topition.partition() == 1 {
                pending().await
            } else {
                Ok(vec![producer()])
            }
        }
    });

    /// An engine that keeps no producer state, so it keeps the default of
    /// [`Storage::describe_producers`](crate::Storage::describe_producers).
    #[derive(Debug)]
    struct Stateless;

    storage_double!(Stateless, async fn fetch(&self, _fetched_sender) {
        unimplemented!()
    });

    fn request(topics: &[(&str, &[i32])]) -> RequestInput<DescribeProducersRequest> {
        RequestInput {
            request: DescribeProducersRequest::default().topics(Some(
                topics
                    .iter()
                    .map(|(name, partitions)| {
                        TopicRequest::default()
                            .name((*name).into())
                            .partition_indexes(Some(partitions.to_vec()))
                    })
                    .collect(),
            )),
            extensions: Extensions::new(),
        }
    }

    #[tokio::test]
    async fn each_partition_is_answered_in_the_order_of_the_request() -> Result<()> {
        let response = DescribeProducersService { storage: Producers }
            .serve(request(&[("t", &[2, 0, 1]), ("u", &[0])]))
            .await?;

        let answers = response
            .topics
            .unwrap_or_default()
            .iter()
            .flat_map(|topic| {
                topic
                    .partitions
                    .iter()
                    .flatten()
                    .map(|partition| {
                        (
                            topic.name.clone(),
                            partition.partition_index,
                            partition.error_code,
                            partition.active_producers.clone().unwrap_or_default(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();

        let unknown = i16::from(ErrorCode::UnknownTopicOrPartition);

        assert_eq!(
            vec![
                ("t".to_string(), 2, 0, vec![]),
                ("t".to_string(), 0, 0, vec![producer()]),
                ("t".to_string(), 1, unknown, vec![]),
                ("u".to_string(), 0, unknown, vec![]),
            ],
            answers
        );

        Ok(())
    }

    #[tokio::test]
    async fn an_engine_without_producer_state_answers_unsupported_version() -> Result<()> {
        let response = DescribeProducersService { storage: Stateless }
            .serve(request(&[("t", &[0, 1])]))
            .await?;

        let topics = response.topics.unwrap_or_default();
        let partitions = topics[0].partitions.clone().unwrap_or_default();

        assert_eq!(
            vec![
                (0, i16::from(ErrorCode::UnsupportedVersion), Some(vec![])),
                (1, i16::from(ErrorCode::UnsupportedVersion), Some(vec![])),
            ],
            partitions
                .iter()
                .map(|partition| (
                    partition.partition_index,
                    partition.error_code,
                    partition.active_producers.clone()
                ))
                .collect::<Vec<_>>()
        );

        Ok(())
    }

    #[tokio::test]
    async fn an_invalid_topic_name_answers_invalid_topic_exception_for_each_partition() -> Result<()>
    {
        let response = DescribeProducersService { storage: Producers }
            .serve(request(&[("a b", &[0, 1])]))
            .await?;

        let topics = response.topics.unwrap_or_default();
        let partitions = topics[0].partitions.clone().unwrap_or_default();

        assert_eq!(
            vec![
                (0, i16::from(ErrorCode::InvalidTopicException)),
                (1, i16::from(ErrorCode::InvalidTopicException)),
            ],
            partitions
                .iter()
                .map(|partition| (partition.partition_index, partition.error_code))
                .collect::<Vec<_>>()
        );

        Ok(())
    }

    #[tokio::test]
    async fn a_request_without_topics_answers_no_topics() -> Result<()> {
        let response = DescribeProducersService { storage: Producers }
            .serve(RequestInput {
                request: DescribeProducersRequest::default().topics(None),
                extensions: Extensions::new(),
            })
            .await?;

        assert_eq!(Some(vec![]), response.topics);

        Ok(())
    }

    /// Each storage that holds another answers the producers of the one it holds, rather than
    /// the default: a wrapper that forgot to forward would answer `UNSUPPORTED_VERSION`.
    #[tokio::test]
    async fn wrappers_forward_describe_producers() -> Result<()> {
        let topition = Topition::new("t", 0);

        assert_eq!(
            vec![producer()],
            Arc::new(Producers).describe_producers(&topition).await?
        );
        assert_eq!(
            vec![producer()],
            Box::new(Producers).describe_producers(&topition).await?
        );

        let dynamic: Arc<dyn Storage> = Arc::new(Box::new(Producers));
        assert_eq!(
            vec![producer()],
            dynamic.describe_producers(&topition).await?
        );

        assert_eq!(
            vec![producer()],
            LatencyIntroducingStorage::new(Producers)
                .describe_producers(&topition)
                .await?
        );
        assert_eq!(
            vec![producer()],
            ProduceRequestBatcher::new(Producers)
                .describe_producers(&topition)
                .await?
        );
        assert_eq!(
            vec![producer()],
            SemaphoreProxy::new(Producers)
                .describe_producers(&topition)
                .await?
        );

        Ok(())
    }

    /// A request through the channel reaches the engine behind it, and its answer comes back.
    #[tokio::test]
    async fn the_channel_carries_describe_producers_to_the_engine() -> Result<()> {
        let (sender, receiver) = bounded_channel(1);
        let cancellation = CancellationToken::new();

        let server = tokio::spawn({
            let cancellation = cancellation.clone();

            async move {
                ChannelRequestLayer::new(cancellation)
                    .into_layer(RequestStorageService::new(Producers))
                    .serve(receiver)
                    .await
            }
        });

        let client = RequestChannelService::new(sender);

        assert_eq!(
            vec![producer()],
            client.describe_producers(&Topition::new("t", 0)).await?
        );
        assert_matches!(
            client.describe_producers(&Topition::new("t", 1)).await,
            Err(Error::Api(ErrorCode::UnknownTopicOrPartition))
        );

        cancellation.cancel();
        let _ = server.await;

        Ok(())
    }

    fn answered(response: &nisshi_sans_io::DescribeProducersResponse) -> Vec<(i32, i16)> {
        response
            .topics
            .iter()
            .flatten()
            .flat_map(|topic| topic.partitions.iter().flatten())
            .map(|partition| (partition.partition_index, partition.error_code))
            .collect()
    }

    /// A partition that is slow in storage answers `REQUEST_TIMED_OUT` at the deadline, and the
    /// partitions either side of it get their producers.
    #[tokio::test(start_paused = true)]
    async fn a_slow_partition_times_out_alone() -> Result<()> {
        let started_at = Instant::now();

        let response = DescribeProducersService {
            storage: Stalling::default(),
        }
        .serve(request(&[("t", &[0, 1, 2])]))
        .await?;

        assert_eq!(DESCRIBE_PRODUCERS_READ_DEADLINE, started_at.elapsed());
        assert_eq!(
            vec![
                (0, i16::from(ErrorCode::None)),
                (1, i16::from(ErrorCode::RequestTimedOut)),
                (2, i16::from(ErrorCode::None)),
            ],
            answered(&response)
        );

        Ok(())
    }

    /// At most `DESCRIBE_PRODUCERS_CONCURRENCY` partitions are read at once, and a partition that
    /// has not started at the deadline is never sent to storage.
    #[tokio::test(start_paused = true)]
    async fn partitions_not_started_at_the_deadline_are_not_read() -> Result<()> {
        let storage = Stalling::default();

        // Every partition is 1, which stalls, so each read that starts holds its place until the
        // deadline.
        let partitions = vec![1; DESCRIBE_PRODUCERS_CONCURRENCY + 2];

        let response = DescribeProducersService {
            storage: storage.clone(),
        }
        .serve(request(&[("t", &partitions)]))
        .await?;

        assert!(
            answered(&response)
                .iter()
                .all(|(_, error_code)| *error_code == i16::from(ErrorCode::RequestTimedOut))
        );
        assert_eq!(
            DESCRIBE_PRODUCERS_CONCURRENCY,
            storage.asked.lock().unwrap().len()
        );

        Ok(())
    }
}
