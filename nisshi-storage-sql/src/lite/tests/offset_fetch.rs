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

use super::*;

#[tokio::test]
async fn concurrent_offset_fetches_use_one_connection_per_group() -> Result<()> {
    let (directory, engine, base, keyed) = fetch_engine_with_topic(true).await?;
    let db = libsql::Builder::new_local(directory.path().join("nisshi.db"))
        .build()
        .await?;
    let storage = Delegate {
        cluster: engine.cluster_id().await?,
        node: engine.node().await?,
        advertised_listener: engine.advertised_listener().await?,
        pool: Pool::builder(ConnectionManager {
            db: Arc::new(Mutex::new(db)),
            busy_timeout: Duration::from_millis(100),
        })
        .max_size(2)
        .build()?,
        schemas: None,
        lake: None,
        vacuum_into: None,
        maintenance: Arc::new(Semaphore::new(1)),
        compaction: CompactionMode::default(),
    };
    for (group, offset) in [("group-a", 17), ("group-b", 23)] {
        let commit = OffsetCommitRequest::default().offset(offset);
        assert_eq!(
            vec![(base.clone(), ErrorCode::None)],
            storage
                .offset_commit(group, None, &[(base.clone(), commit)])
                .await?
        );
    }

    // Queue both groups before either can take a second connection for the keyed topic.
    let held = (storage.connection().await?, storage.connection().await?);
    let topics = [Topition::new("ordinary", 0), keyed];
    let mut group_a = storage.offset_fetch(Some("group-a"), &topics, Some(false));
    let mut group_b = storage.offset_fetch(Some("group-b"), &topics, Some(false));
    assert!(futures::poll!(&mut group_a).is_pending());
    assert!(futures::poll!(&mut group_b).is_pending());
    drop(held);

    let (group_a, group_b) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(group_a, group_b)
    })
    .await
    .expect("both groups must finish with two connections")?;

    for (offsets, offset) in [(group_a, 17), (group_b, 23)] {
        assert_eq!(CommittedOffset::uncommitted(), offsets[&topics[0]]);
        assert_eq!(offset, offsets[&topics[1]].offset);
    }
    Ok(())
}
