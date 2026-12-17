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

use std::time::Duration;

use nisshi_sans_io::ErrorCode;
use nisshi_storage::{CommittedOffset, OffsetCommitRequest, Result, Storage as _, Topition};
use object_store::{
    ObjectStoreExt as _, PutPayload,
    memory::InMemory,
    throttle::{ThrottleConfig, ThrottledStore},
};
use tokio::time::Instant;

use crate::dynostore::{
    CONCURRENT_OFFSET_READS, DynoStore, tests::failing_object_store::FailingObjectStore,
};

const GROUP: &str = "group";

#[tokio::test(start_paused = true)]
async fn fetching_all_offsets_overlaps_reads_up_to_the_limit() -> Result<()> {
    let delay = Duration::from_secs(1);
    for count in [CONCURRENT_OFFSET_READS, CONCURRENT_OFFSET_READS + 1] {
        let store = InMemory::new();
        let storage = DynoStore::new(
            "nisshi",
            111,
            ThrottledStore::new(
                store.clone(),
                ThrottleConfig {
                    wait_get_per_call: delay,
                    ..Default::default()
                },
            ),
        )?;
        for index in 0..count {
            let partition = Topition::new("topic", i32::try_from(index)?);
            let commit = OffsetCommitRequest::default().offset(i64::from(partition.partition));
            _ = store
                .put(
                    &storage.committed_offset_location(GROUP, &partition)?,
                    serde_json::to_vec(&commit)?.into(),
                )
                .await?;
        }

        let start = Instant::now();
        let offsets = storage.committed_offset_topitions(GROUP).await?;
        let elapsed = start.elapsed();

        // All reads at the limit fit in one round trip. One more needs a second.
        let rounds = if count == CONCURRENT_OFFSET_READS {
            1
        } else {
            2
        };
        assert!(
            (delay * rounds..delay * (rounds + 1)).contains(&elapsed),
            "{count} reads took {elapsed:?}"
        );
        assert_eq!(count, offsets.len());
        for (partition, committed) in offsets {
            assert_eq!(i64::from(partition.partition), committed.offset);
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_missing_offset_is_uncommitted() -> Result<()> {
    let storage = DynoStore::new("nisshi", 111, InMemory::new())?;
    let partition = Topition::new("topic", 0);
    let offsets = storage
        .offset_fetch(Some(GROUP), std::slice::from_ref(&partition), None)
        .await?;
    assert_eq!(
        Some(&CommittedOffset::uncommitted()),
        offsets.get(&partition)
    );
    Ok(())
}

#[tokio::test]
async fn fetching_all_offsets_distinguishes_a_failed_read_from_invalid_json() -> Result<()> {
    let store = InMemory::new();
    let storage = DynoStore::new("nisshi", 111, store.clone())?;
    let unavailable = DynoStore::new(
        "nisshi",
        111,
        FailingObjectStore::failing_get(store.clone()),
    )?;
    let location = storage.committed_offset_location(GROUP, &Topition::new("topic", 0))?;
    _ = store
        .put(&location, PutPayload::from_static(b"invalid"))
        .await?;

    let unreadable = unavailable
        .committed_offset_topitions(GROUP)
        .await
        .unwrap_err();
    assert_eq!(
        ErrorCode::CoordinatorNotAvailable,
        unreadable.error_code(ErrorCode::CoordinatorNotAvailable)
    );

    let corrupt = storage.committed_offset_topitions(GROUP).await.unwrap_err();
    assert_eq!(
        ErrorCode::UnknownServerError,
        corrupt.error_code(ErrorCode::CoordinatorNotAvailable)
    );
    Ok(())
}
