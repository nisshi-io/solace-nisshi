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

use std::sync::Arc;

use bytes::Bytes;
use nisshi_sans_io::{
    ErrorCode, OffsetForLeaderEpochRequest, RequestInput,
    create_topics_request::CreatableTopic,
    offset_for_leader_epoch_request::{OffsetForLeaderPartition, OffsetForLeaderTopic},
    record::{Record, inflated},
};
use nisshi_storage::{Error, LEADER_EPOCH, OffsetForLeaderEpochService, Storage as _, Topition};
use object_store::memory::InMemory;
use rama::{Service as _, extensions::Extensions};

use crate::dynostore::{DynoStore, tests::init_tracing};

/// Two brokers share one bucket. A consumer read records through broker A and committed its
/// position, then checks the position through broker B, which still caches the high watermark
/// from before A's writes. B answers the high watermark in the bucket, not the cached one, so the
/// consumer keeps its position. A cached answer would be below the position, and the consumer
/// would seek back to it and read the records again.
#[tokio::test]
async fn the_end_offset_is_the_bucket_high_watermark_not_a_cached_one() -> Result<(), Error> {
    let _guard = init_tracing()?;

    let bucket = Arc::new(InMemory::new());
    let a = DynoStore::new("nisshi", 1, bucket.clone())?;
    let b = DynoStore::new("nisshi", 2, bucket)?;

    let name = "abc";

    _ = a
        .create_topic(
            CreatableTopic::default()
                .name(name.into())
                .num_partitions(1)
                .replication_factor(1)
                .assignments(Some([].into()))
                .configs(Some([].into())),
            false,
        )
        .await?;

    let topition = Topition::new(name, 0);

    // broker B reads (and caches) the high watermark before A's writes
    let stale = b.offset_stage(&topition).await?.high_watermark();

    for _ in 0..3 {
        let batch = inflated::Batch::builder()
            .record(Record::builder().value(Some(Bytes::from_static(b"abc"))))
            .build()
            .and_then(TryInto::try_into)?;

        _ = a.produce(None, &topition, batch).await?;
    }

    let high_watermark = a.offset_stage(&topition).await?.high_watermark();
    assert_eq!(stale, b.offset_stage(&topition).await?.high_watermark());
    assert!(stale < high_watermark, "{stale} < {high_watermark}");

    let response = OffsetForLeaderEpochService { storage: b }
        .serve(RequestInput {
            request: OffsetForLeaderEpochRequest::default()
                .replica_id(Some(-1))
                .topics(Some(vec![
                    OffsetForLeaderTopic::default()
                        .topic(name.into())
                        .partitions(Some(vec![
                            OffsetForLeaderPartition::default()
                                .partition(0)
                                .current_leader_epoch(Some(LEADER_EPOCH))
                                .leader_epoch(LEADER_EPOCH),
                        ])),
                ])),
            extensions: Extensions::default(),
        })
        .await?;

    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len());
    let partitions = topics[0].partitions.clone().unwrap_or_default();
    assert_eq!(1, partitions.len());

    assert_eq!(
        ErrorCode::None,
        ErrorCode::try_from(partitions[0].error_code)?
    );
    assert_eq!(Some(LEADER_EPOCH), partitions[0].leader_epoch);
    assert_eq!(high_watermark, partitions[0].end_offset);

    Ok(())
}
