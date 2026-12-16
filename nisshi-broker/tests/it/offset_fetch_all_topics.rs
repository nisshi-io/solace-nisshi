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

//! A null `topics` in a single-group `OffsetFetch` asks for every committed
//! offset. An empty list asks for none, as in [`OffsetFetchRequest.groups`].
//!
//! [`OffsetFetchRequest.groups`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/OffsetFetchRequest.java#L227-L249

use std::time::Duration;

use anyhow::Result;
use nisshi_sans_io::{
    ApiKey as _, ErrorCode, OffsetCommitRequest, OffsetCommitResponse, OffsetFetchRequest,
    OffsetFetchResponse,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
    offset_fetch_request::OffsetFetchRequestTopic,
};
use tokio::{net::TcpStream, time::timeout};

use crate::common::{self, wire};

const OFFSET: i64 = 42;

async fn commit_offset(stream: &mut TcpStream, group: &str, topic: &str) -> Result<()> {
    let partition = OffsetCommitRequestPartition::default()
        .partition_index(0)
        .committed_offset(OFFSET)
        .committed_leader_epoch(Some(-1));
    let request = OffsetCommitRequest::default()
        .group_id(group.into())
        .generation_id_or_member_epoch(Some(-1))
        .member_id(Some(String::new()))
        .topics(Some(vec![
            OffsetCommitRequestTopic::default()
                .name(topic.into())
                .partitions(Some(vec![partition])),
        ]));
    let frame = wire::round_trip(stream, OffsetCommitRequest::KEY, 8, 2, request.into()).await?;
    let topics = OffsetCommitResponse::try_from(frame.body)?
        .topics
        .unwrap_or_default();
    assert_eq!(1, topics.len());
    let partitions = topics[0].partitions.as_deref().unwrap_or_default();
    assert_eq!(1, partitions.len());
    assert_eq!(i16::from(ErrorCode::None), partitions[0].error_code);
    Ok(())
}

async fn fetch_offsets(
    stream: &mut TcpStream,
    group: &str,
    version: i16,
    correlation_id: i32,
    topics: Option<Vec<OffsetFetchRequestTopic>>,
) -> Result<OffsetFetchResponse> {
    let request = OffsetFetchRequest::default()
        .group_id(Some(group.into()))
        .topics(topics)
        .require_stable((version >= 7).then_some(false));
    let frame = wire::round_trip(
        stream,
        OffsetFetchRequest::KEY,
        version,
        correlation_id,
        request.into(),
    )
    .await?;
    let response = OffsetFetchResponse::try_from(frame.body)?;
    assert_eq!(
        Some(i16::from(ErrorCode::None)),
        response.error_code,
        "v{version}"
    );
    Ok(response)
}

#[tokio::test]
async fn only_null_topics_returns_the_committed_offset() -> Result<()> {
    let _guard = common::init_tracing()?;
    timeout(Duration::from_secs(30), async {
        let broker = wire::spawn_broker(None).await?;
        let mut stream = TcpStream::connect(broker.addr).await?;
        let topic = common::alphanumeric_string(15);
        let group = common::alphanumeric_string(15);
        wire::create_topic(&mut stream, &topic).await?;
        commit_offset(&mut stream, &group, &topic).await?;

        let mut correlation_id = 2;
        // Version 2 first allows null, 6 uses flexible encoding and 7 adds `require_stable`.
        for version in [2, 6, 7] {
            correlation_id += 1;
            let all = fetch_offsets(&mut stream, &group, version, correlation_id, None).await?;
            let topics = all.topics.unwrap_or_default();
            assert_eq!(1, topics.len(), "v{version}");
            assert_eq!(topic, topics[0].name, "v{version}");
            let partitions = topics[0].partitions.as_deref().unwrap_or_default();
            assert_eq!(1, partitions.len(), "v{version}");
            assert_eq!(0, partitions[0].partition_index, "v{version}");
            assert_eq!(
                i16::from(ErrorCode::None),
                partitions[0].error_code,
                "v{version}"
            );
            assert_eq!(OFFSET, partitions[0].committed_offset, "v{version}");

            correlation_id += 1;
            let none =
                fetch_offsets(&mut stream, &group, version, correlation_id, Some(vec![])).await?;
            assert_eq!(Some(vec![]), none.topics, "v{version}");
        }
        Ok(())
    })
    .await?
}
