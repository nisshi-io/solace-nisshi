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

use nisshi_sans_io::{
    ApiKey, DescribeProducersRequest, DescribeProducersResponse, ErrorCode, RequestInput,
    describe_producers_request::TopicRequest,
    describe_producers_response::{PartitionResponse, TopicResponse},
    topic::is_valid_topic_name,
};
use rama::Service;
use tracing::{debug, instrument, warn};

use crate::{Error, Result, Storage, Topition, service::storage_error_code};

/// How many failed partitions the per-request warning names.
const PARTITION_SAMPLE: usize = 8;

/// A partition whose producers could not be read, and why.
type Failure = (String, i32, Error);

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
/// [`KafkaApis.scala`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L3727-L3771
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
    async fn describe_partition(
        &self,
        topic: &str,
        partition_index: i32,
    ) -> (PartitionResponse, Option<Failure>) {
        let partition = PartitionResponse::default().partition_index(partition_index);

        match self
            .storage
            .describe_producers(&Topition::new(topic, partition_index))
            .await
        {
            Ok(producers) => (
                partition
                    .error_code(ErrorCode::None.into())
                    .active_producers(Some(producers)),
                None,
            ),

            Err(err) => {
                // Each partition is at `debug!`, and `serve` writes one line per request: an
                // engine that keeps no producer state fails every partition of every request.
                debug!(
                    ?err,
                    topic, partition_index, "the producers could not be described"
                );

                (
                    partition
                        .error_code(storage_error_code(&err).into())
                        .active_producers(Some([].into())),
                    Some((topic.to_owned(), partition_index, err)),
                )
            }
        }
    }

    async fn describe_topic(&self, topic: &TopicRequest) -> (TopicResponse, Vec<Failure>) {
        let mut partitions = Vec::new();
        let mut failures = Vec::new();

        for partition_index in topic.partition_indexes.as_deref().unwrap_or_default() {
            partitions.push(if is_valid_topic_name(&topic.name) {
                let (partition, failure) =
                    self.describe_partition(&topic.name, *partition_index).await;
                failures.extend(failure);
                partition
            } else {
                PartitionResponse::default()
                    .partition_index(*partition_index)
                    .error_code(ErrorCode::InvalidTopicException.into())
                    .active_producers(Some([].into()))
            });
        }

        (
            TopicResponse::default()
                .name(topic.name.clone())
                .partitions(Some(partitions)),
            failures,
        )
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

        let mut topics = Vec::new();
        let mut failures = Vec::new();

        for topic in input.request.topics.as_deref().unwrap_or_default() {
            let (response, failed) = self.describe_topic(topic).await;
            topics.push(response);
            failures.extend(failed);
        }

        if let Some((_, _, first_error)) = failures.first() {
            warn!(
                failed = failures.len(),
                sample = ?failures
                    .iter()
                    .take(PARTITION_SAMPLE)
                    .map(|(topic, partition, _)| (topic.as_str(), *partition))
                    .collect::<Vec<_>>(),
                ?first_error,
                "describe producers answered an error for partitions whose producers could not be read"
            );
        }

        Ok(DescribeProducersResponse::default()
            .throttle_time_ms(0)
            .topics(Some(topics)))
    }
}

#[cfg(test)]
mod tests {
    use nisshi_sans_io::{
        DescribeProducersRequest, ErrorCode, RequestInput,
        describe_producers_request::TopicRequest, describe_producers_response::ProducerState,
    };
    use rama::{Service as _, extensions::Extensions};

    use std::{assert_matches, sync::Arc};

    use rama::Layer as _;
    use tokio_util::sync::CancellationToken;

    use super::DescribeProducersService;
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
}
