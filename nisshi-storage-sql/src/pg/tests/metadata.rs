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

use std::task::Poll;

use nisshi_storage::read_deadline::ReadDeadline;

use super::*;

fn two_connection_pool(storage: &Postgres) -> Result<Postgres> {
    let separator = if CONNECTION.contains('?') { '&' } else { '?' };
    let storage = Postgres::builder(&format!("{}{separator}pool_max_size=2", *CONNECTION))?
        .cluster(storage.cluster.clone())
        .node(storage.node)
        .build();
    assert_eq!(2, storage.pool.status().max_size);
    Ok(storage)
}

#[tokio::test]
async fn concurrent_keyed_metadata_uses_one_connection_per_topic() -> Result<()> {
    let Some((storage, base)) = storage_with_empty_topic().await? else {
        return Ok(());
    };
    let keyed = keyed_view(&storage, &base).await?;
    let storage = two_connection_pool(&storage)?;

    let key_a = [TopicId::Name(keyed.topic().to_owned())];
    let key_b = [TopicId::Name(format!("{}/key-b", base.topic()))];

    // Queue both lookups before releasing either connection. Otherwise one lookup
    // can take both connections before the other starts.
    let held = (storage.connection().await?, storage.connection().await?);
    let lookups = async {
        tokio::try_join!(
            storage.metadata(Some(&key_a)),
            storage.metadata(Some(&key_b))
        )
    };
    tokio::pin!(lookups);
    assert_matches!(futures_util::poll!(&mut lookups), Poll::Pending);
    assert_eq!(2, storage.pool.status().waiting);
    drop(held);

    let (a, b) = timeout(Duration::from_secs(5), lookups)
        .await
        .expect("each metadata lookup must finish with one connection")?;

    for response in [&a, &b] {
        let topic = &response.topics()[0];
        assert_eq!(i16::from(ErrorCode::None), topic.error_code);
        assert_eq!(1, topic.partitions.as_ref().unwrap().len());
        assert!(topic.topic_id.is_some());
    }
    assert_ne!(a.topics()[0].topic_id, b.topics()[0].topic_id);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn metadata_and_keyed_offsets_report_waiting_for_a_connection() -> Result<()> {
    let storage = storage_without_connections()?;
    let deadline = Instant::now() + Duration::from_secs(1);
    let keyed = Topition::new("topic/key", 0);
    let mut metadata = ReadDeadline::new(StorageOperation::Metadata, deadline);
    let mut offsets = ReadDeadline::new(StorageOperation::CurrentOffsetStage, deadline);
    let (metadata, offsets) = tokio::join!(
        metadata.run_until_deadline(storage.metadata(None)),
        offsets.run_until_deadline(storage.current_offset_stage(&keyed))
    );
    assert_matches!(
        metadata,
        Err(TimedOut::Queued(ReadWait::EngineConnectionPool))
    );
    assert_matches!(
        offsets,
        Err(TimedOut::Queued(ReadWait::EngineConnectionPool))
    );
    Ok(())
}

#[tokio::test]
async fn cancelled_metadata_releases_both_connections_before_the_lock_clears() -> Result<()> {
    let Some((monitor, base)) = storage_with_empty_topic().await? else {
        return Ok(());
    };
    let keyed = keyed_view(&monitor, &base).await?;
    let topics = [TopicId::Name(keyed.topic().to_owned())];
    let storage = two_connection_pool(&monitor)?;
    let first = storage.connection().await?;
    let second = storage.connection().await?;
    let mut backends = Vec::new();
    for connection in [&first, &second] {
        backends.push(
            connection
                .query_one("SELECT pg_backend_pid() AS pid", &[])
                .await?
                .get::<_, i32>("pid"),
        );
    }
    drop((first, second));

    // Only the upserts for this key wait. Other tests share the same database.
    let mut locking = monitor.connection().await?;
    let watching = monitor.connection().await?;
    let uuid = monitor
        .virtual_topic_id(&locking, base.topic(), "key-a")
        .await?;
    let lock = locking.transaction().await?;
    _ = lock
        .query_one(
            "SELECT uuid FROM virtual_topic WHERE uuid = $1 FOR UPDATE",
            &[&uuid],
        )
        .await?;

    {
        let reads = async {
            tokio::try_join!(
                storage.metadata(Some(&topics)),
                storage.metadata(Some(&topics))
            )
        };
        let blocked = async {
            while watching.query(
                "SELECT pid FROM pg_stat_activity WHERE pid = ANY($1) AND wait_event_type = 'Lock'",
                &[&backends],
            ).await?.len() != 2 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, Error>(())
        };
        tokio::select! {
            lookups = reads => {
                _ = lookups?;
                panic!("the locked upserts finished");
            }
            waited = timeout(Duration::from_secs(5), blocked) =>
                waited.expect("both upserts should wait for the row lock")?,
        }
    }

    timeout(Duration::from_secs(5), async {
        let first = storage.connection().await?;
        let second = storage.connection().await?;
        for connection in [&first, &second] {
            _ = connection.simple_query("SELECT 1").await?;
        }
        Ok::<_, Error>(())
    })
    .await
    .expect("both connections should answer while the key is still locked")?;
    lock.rollback().await?;
    Ok(())
}
