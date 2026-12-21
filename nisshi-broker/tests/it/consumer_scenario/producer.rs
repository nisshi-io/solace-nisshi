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

//! The producer of the scenarios: Produce and CreateTopics requests on a connection to the
//! broker, outside the recording proxy, so that the recording holds only the consumers.

use std::net::SocketAddr;

use anyhow::{Result, anyhow, ensure};
use async_trait::async_trait;
use nisshi_client_scenario::{ProducedRecord, Producer};
use nisshi_sans_io::{
    ApiKey as _, ErrorCode, ProduceRequest, ProduceResponse,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Header, Record, deflated, inflated},
};
use tokio::net::TcpStream;

use crate::{client_consumer, common::wire::round_trip};

#[derive(Clone, Copy, Debug)]
pub(crate) struct WireProducer {
    broker: SocketAddr,
}

impl WireProducer {
    pub(crate) fn new(broker: SocketAddr) -> Self {
        Self { broker }
    }
}

#[async_trait]
impl Producer for WireProducer {
    async fn create_topic(&self, topic: &str, partitions: i32) -> Result<()> {
        let mut stream = TcpStream::connect(self.broker).await?;
        client_consumer::create_topic(&mut stream, topic, partitions).await
    }

    async fn produce(
        &self,
        topic: &str,
        partition: i32,
        records: Vec<ProducedRecord>,
    ) -> Result<Vec<i64>> {
        let count = i32::try_from(records.len())?;
        let mut builder = inflated::Batch::builder().last_offset_delta(count - 1);
        for (delta, record) in (0..count).zip(records) {
            let mut built = Record::builder()
                .offset_delta(delta)
                .key(Some(record.key))
                .value(Some(record.value));
            for (key, value) in record.headers {
                built = built.header(Header::builder().key(key.into()).value(value));
            }
            builder = builder.record(built);
        }
        let batch = builder.build().and_then(deflated::Batch::try_from)?;

        let mut stream = TcpStream::connect(self.broker).await?;
        let frame = round_trip(
            &mut stream,
            ProduceRequest::KEY,
            9,
            1,
            ProduceRequest::default()
                .acks(-1)
                .timeout_ms(5_000)
                .topic_data(Some(vec![
                    TopicProduceData::default()
                        .name(topic.into())
                        .partition_data(Some(vec![
                            PartitionProduceData::default()
                                .index(partition)
                                .records(Some(deflated::Frame {
                                    batches: vec![batch],
                                })),
                        ])),
                ]))
                .into(),
        )
        .await?;

        let answer = ProduceResponse::try_from(frame.body)?
            .responses
            .unwrap_or_default()
            .into_iter()
            .flat_map(|topic| topic.partition_responses.unwrap_or_default())
            .next()
            .ok_or_else(|| anyhow!("empty produce response"))?;
        ensure!(
            ErrorCode::None == ErrorCode::try_from(answer.error_code)?,
            "produce to {topic}:{partition}: {:?}",
            ErrorCode::try_from(answer.error_code)
        );
        Ok((0..i64::from(count))
            .map(|delta| answer.base_offset + delta)
            .collect())
    }
}
