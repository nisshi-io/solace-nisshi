// Copyright (c) Solace Corporation
//
// Contributors outside Solace:
//   Sercan Degirmenci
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

//! Unit tests for idle Fetch short-circuiting, poll-interval flooring, and local write wakeups.

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use nisshi_sans_io::{
    IsolationLevel,
    fetch_request::{FetchPartition, FetchTopic},
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
    record::deflated,
};
use tokio::time::{Duration, Instant, advance, sleep};
use uuid::Uuid;

use super::{TOPIC, batch, batches};
use crate::{
    FetchService, FetchWakeup, OffsetStage, Result, Topition, storage_double::storage_double,
};

#[derive(Clone, Debug)]
struct WakeupStorage {
    topic_id: Uuid,
    wakeup: FetchWakeup,
    stage: Arc<Mutex<OffsetStage>>,
    records: Arc<Mutex<Vec<deflated::Batch>>>,
    offset_stage_reads: Arc<AtomicUsize>,
    fetch_reads: Arc<AtomicUsize>,
}

impl WakeupStorage {
    fn new(stage: OffsetStage) -> Self {
        Self {
            topic_id: Uuid::new_v4(),
            wakeup: FetchWakeup::new(),
            stage: Arc::new(Mutex::new(stage)),
            records: Arc::new(Mutex::new(Vec::new())),
            offset_stage_reads: Arc::new(AtomicUsize::new(0)),
            fetch_reads: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn push_record(&self, topition: &Topition, record_batch: deflated::Batch) {
        let next_offset = record_batch.max_offset() + 1;
        self.records.lock().unwrap().push(record_batch);
        {
            let mut stage = self.stage.lock().unwrap();
            stage.high_watermark = stage.high_watermark.max(next_offset);
            stage.last_stable = stage.last_stable.max(next_offset);
        }
        self.wakeup.notify_partition(topition);
    }

    fn commit_pending(&self, next_stable: i64) {
        self.stage.lock().unwrap().last_stable = next_stable;
        self.wakeup.notify_transaction_commit();
    }

    fn offset_stage_reads(&self) -> usize {
        self.offset_stage_reads.load(Ordering::SeqCst)
    }

    fn fetch_reads(&self) -> usize {
        self.fetch_reads.load(Ordering::SeqCst)
    }
}

storage_double!(WakeupStorage {
    fn fetch_wakeup(&self) -> Option<&FetchWakeup> {
        Some(&self.wakeup)
    }

    async fn metadata(&self, _topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
        Ok(MetadataResponse {
            cluster: None,
            controller: None,
            brokers: vec![],
            topics: vec![
                MetadataResponseTopic::default()
                    .topic_id(Some(self.topic_id.into_bytes()))
                    .name(Some(TOPIC.into()))
                    .partitions(Some(vec![
                        MetadataResponsePartition::default().partition_index(0),
                    ])),
            ],
        })
    }

    async fn aborted_transactions(
        &self,
        _topition: &Topition,
        _offset: i64,
        _last_stable_offset: i64,
    ) -> Result<Vec<AbortedTransaction>> {
        Ok(Vec::new())
    }

    async fn offset_stage(&self, _topition: &Topition) -> Result<OffsetStage> {
        _ = self.offset_stage_reads.fetch_add(1, Ordering::SeqCst);
        Ok(*self.stage.lock().unwrap())
    }

    async fn fetch(
        &self,
        _topition: &Topition,
        offset: i64,
        _min_bytes: u32,
        _limit: crate::ByteLimit,
        _isolation: IsolationLevel,
        fetched_sender: FetchedSender,
    ) -> Result<ReadEnd> {
        _ = self.fetch_reads.fetch_add(1, Ordering::SeqCst);
        let stage = *self.stage.lock().unwrap();
        let mut sender = fetched_sender.send_offsets(stage).await?;
        let batches = self.records.lock().unwrap().clone();
        for record_batch in batches {
            if record_batch.base_offset >= offset {
                sender.send_batch(record_batch).await?;
            }
        }
        Ok(ReadEnd::Finished)
    }
});

/// A caught-up idle Fetch over a 5-second `max_wait` skips record reads completely and caps the
/// number of watermark polls instead of halving down into a sub-millisecond tail burst.
#[tokio::test(start_paused = true)]
async fn idle_five_second_fetch_caps_polls_and_skips_record_reads() -> Result<()> {
    let storage = WakeupStorage::new(OffsetStage {
        last_stable: 10,
        high_watermark: 10,
        log_start: 0,
    });

    let started = Instant::now();
    let responses = FetchService {
        storage: storage.clone(),
    }
    .fetch(
        Duration::from_secs(5),
        1,
        1024,
        IsolationLevel::ReadUncommitted,
        &[FetchTopic::default()
            .topic(Some(TOPIC.into()))
            .partitions(Some(vec![
                FetchPartition::default()
                    .partition(0)
                    .fetch_offset(10)
                    .partition_max_bytes(1024),
            ]))],
    )
    .await?;

    assert_eq!(Duration::from_secs(5), started.elapsed());
    assert_eq!(0, storage.fetch_reads());
    assert_eq!(6, storage.offset_stage_reads());
    assert_eq!(0, batches(&responses[0].partitions.as_ref().unwrap()[0]));

    Ok(())
}

/// A local write wakes a parked Fetch immediately instead of waiting for the next poll interval.
#[tokio::test(start_paused = true)]
async fn local_produce_wakes_idle_fetch_immediately() -> Result<()> {
    let storage = WakeupStorage::new(OffsetStage {
        last_stable: 0,
        high_watermark: 0,
        log_start: 0,
    });

    let writer = storage.clone();
    let write_task = tokio::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        writer.push_record(&Topition::new(TOPIC, 0), batch(0, &[0]).unwrap());
    });

    let started = Instant::now();
    let responses = FetchService {
        storage: storage.clone(),
    }
    .fetch(
        Duration::from_secs(5),
        1,
        1024,
        IsolationLevel::ReadUncommitted,
        &[FetchTopic::default()
            .topic(Some(TOPIC.into()))
            .partitions(Some(vec![
                FetchPartition::default()
                    .partition(0)
                    .fetch_offset(0)
                    .partition_max_bytes(1024),
            ]))],
    )
    .await?;

    write_task.await.unwrap();
    assert_eq!(Duration::from_millis(50), started.elapsed());
    assert_eq!(1, batches(&responses[0].partitions.as_ref().unwrap()[0]));

    Ok(())
}

/// A Fetch v13+ request that specifies only `topic_id` still wakes immediately once the first
/// round resolves the topic name from metadata.
#[tokio::test(start_paused = true)]
async fn topic_id_only_fetch_wakes_immediately_on_local_produce() -> Result<()> {
    let storage = WakeupStorage::new(OffsetStage {
        last_stable: 0,
        high_watermark: 0,
        log_start: 0,
    });
    let topic_id = storage.topic_id;

    let writer = storage.clone();
    let write_task = tokio::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        writer.push_record(&Topition::new(TOPIC, 0), batch(0, &[0]).unwrap());
    });

    let started = Instant::now();
    let responses = FetchService {
        storage: storage.clone(),
    }
    .fetch(
        Duration::from_secs(5),
        1,
        1024,
        IsolationLevel::ReadUncommitted,
        &[FetchTopic::default()
            .topic(None)
            .topic_id(Some(topic_id.into_bytes()))
            .partitions(Some(vec![
                FetchPartition::default()
                    .partition(0)
                    .fetch_offset(0)
                    .partition_max_bytes(1024),
            ]))],
    )
    .await?;

    write_task.await.unwrap();
    assert_eq!(Duration::from_millis(50), started.elapsed());
    assert_eq!(1, batches(&responses[0].partitions.as_ref().unwrap()[0]));

    Ok(())
}

/// A `ReadCommitted` Fetch parked behind an open transaction wakes immediately when the
/// transaction commits and raises `last_stable`.
#[tokio::test(start_paused = true)]
async fn transaction_commit_wakes_read_committed_fetch_immediately() -> Result<()> {
    let storage = WakeupStorage::new(OffsetStage {
        last_stable: 0,
        high_watermark: 1,
        log_start: 0,
    });
    storage.records.lock().unwrap().push(batch(0, &[0])?);

    let committer = storage.clone();
    let commit_task = tokio::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        // Round 0 must have skipped storage.fetch because fetch_offset == last_stable (0).
        assert_eq!(0, committer.fetch_reads());
        committer.commit_pending(1);
    });

    let started = Instant::now();
    let responses = FetchService {
        storage: storage.clone(),
    }
    .fetch(
        Duration::from_secs(5),
        1,
        1024,
        IsolationLevel::ReadCommitted,
        &[FetchTopic::default()
            .topic(Some(TOPIC.into()))
            .partitions(Some(vec![
                FetchPartition::default()
                    .partition(0)
                    .fetch_offset(0)
                    .partition_max_bytes(1024),
            ]))],
    )
    .await?;

    commit_task.await.unwrap();
    assert_eq!(Duration::from_millis(50), started.elapsed());
    assert_eq!(1, batches(&responses[0].partitions.as_ref().unwrap()[0]));
    assert!(storage.fetch_reads() >= 1);

    Ok(())
}

/// A write to a different topic does not wake a parked Fetch before its fallback poll interval.
#[tokio::test(start_paused = true)]
async fn unrelated_partition_write_does_not_trigger_extra_poll() -> Result<()> {
    let storage = WakeupStorage::new(OffsetStage {
        last_stable: 0,
        high_watermark: 0,
        log_start: 0,
    });

    let notifier = storage.wakeup.clone();
    let notify_task = tokio::spawn(async move {
        sleep(Duration::from_millis(50)).await;
        notifier.notify_partition(&Topition::new("other-topic", 0));
    });

    let service = FetchService {
        storage: storage.clone(),
    };
    let fetch_task = tokio::spawn(async move {
        service
            .fetch(
                Duration::from_secs(5),
                1,
                1024,
                IsolationLevel::ReadUncommitted,
                &[FetchTopic::default()
                    .topic(Some(TOPIC.into()))
                    .partitions(Some(vec![
                        FetchPartition::default()
                            .partition(0)
                            .fetch_offset(0)
                            .partition_max_bytes(1024),
                    ]))],
            )
            .await
    });

    advance(Duration::from_millis(200)).await;
    tokio::task::yield_now().await;
    notify_task.await.unwrap();

    // Only the initial round ran; the unrelated notification at 50ms did not wake this Fetch.
    assert_eq!(1, storage.offset_stage_reads());

    let responses = fetch_task.await.unwrap()?;
    assert_eq!(0, batches(&responses[0].partitions.as_ref().unwrap()[0]));

    Ok(())
}
