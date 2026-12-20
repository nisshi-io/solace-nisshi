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

//! Local write notifications that wake idle Fetch requests before their next poll interval.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use futures::future::select_all;
use nisshi_sans_io::{
    ConfigResource, ErrorCode, IsolationLevel, ListOffset, ScramMechanism,
    create_topics_request::CreatableTopic,
    delete_groups_response::DeletableGroupResult,
    delete_records_request::DeleteRecordsTopic,
    delete_records_response::DeleteRecordsTopicResult,
    describe_cluster_response::DescribeClusterBroker,
    describe_configs_response::DescribeConfigsResult,
    describe_producers_response::ProducerState,
    describe_topic_partitions_response::DescribeTopicPartitionsResponseTopic,
    fetch_response::AbortedTransaction,
    incremental_alter_configs_request::AlterConfigsResource,
    incremental_alter_configs_response::AlterConfigsResourceResponse,
    record::{deflated, inflated},
    txn_offset_commit_response::TxnOffsetCommitResponseTopic,
};
use tokio::sync::{Notify, futures::OwnedNotified};
use url::Url;
use uuid::Uuid;

use crate::{
    BrokerRegistrationRequest, ByteLimit, CommittedOffset, DeleteRecordsConcurrency, GroupDetail,
    ListOffsetResponse, MetadataResponse, NamedGroupDetail, OffsetCommitRequest, OffsetStage,
    ProduceEntry, ProducerIdResponse, ReadEnd, Result, ScramCredential, Storage, TopicId, Topition,
    TxnAddPartitionsRequest, TxnAddPartitionsResponse, TxnOffsetCommitRequest, UpdateError,
    Version, fetched::FetchedSender,
};

/// Minimum number of entries in the partition map before dead weak entries are swept.
const MINIMUM_SWEEP_THRESHOLD: usize = 1_024;

#[derive(Debug)]
struct PartitionRegistry {
    entries: HashMap<Topition, Weak<Notify>>,
    sweep_threshold: usize,
}

impl Default for PartitionRegistry {
    fn default() -> Self {
        Self {
            entries: HashMap::new(),
            sweep_threshold: MINIMUM_SWEEP_THRESHOLD,
        }
    }
}

#[derive(Debug, Default)]
struct Inner {
    partitions: Mutex<PartitionRegistry>,
    transactions: Arc<Notify>,
    writes: AtomicU64,
}

/// Wakes local Fetch requests waiting on a partition when this broker writes records to it or
/// commits a transaction.
///
/// The registry holds weak references to active fetch waiters, so partitions with no waiting
/// Fetch allocate nothing on the produce path and leave no retained entries once the Fetch ends.
/// Writes that arrive through another broker do not fire this notifier; the Fetch loop still
/// polls storage on its fallback interval for those.
#[derive(Clone, Debug, Default)]
pub struct FetchWakeup {
    inner: Arc<Inner>,
}

impl FetchWakeup {
    /// Returns a new wakeup registry with no waiters.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wakes every local Fetch currently waiting on `topition`.
    pub fn notify_partition(&self, topition: &Topition) {
        _ = self.inner.writes.fetch_add(1, Ordering::Release);

        let notify = {
            let registry = self.lock_partitions();
            registry.entries.get(topition).and_then(Weak::upgrade)
        };

        if let Some(notify) = notify {
            notify.notify_waiters();
        }
    }

    /// Wakes every local `ReadCommitted` Fetch waiting on a transaction commit.
    pub fn notify_transaction_commit(&self) {
        _ = self.inner.writes.fetch_add(1, Ordering::Release);
        self.inner.transactions.notify_waiters();
    }

    /// Returns a monotonic count of writes and transaction commits notified through this registry.
    pub(crate) fn write_sequence(&self) -> u64 {
        self.inner.writes.load(Ordering::Acquire)
    }

    /// Returns a waiter covering every unique partition in `topitions`, plus transaction commits
    /// when `isolation` is [`IsolationLevel::ReadCommitted`].
    pub(crate) fn waiter(&self, topitions: &[Topition], isolation: IsolationLevel) -> FetchWaiter {
        let mut notifiers = Vec::with_capacity(topitions.len() + 1);
        let mut seen = BTreeSet::new();

        {
            let mut registry = self.lock_partitions();
            if registry.entries.len() >= registry.sweep_threshold {
                registry.entries.retain(|_, weak| weak.strong_count() > 0);
                registry.sweep_threshold =
                    (registry.entries.len().saturating_mul(2)).max(MINIMUM_SWEEP_THRESHOLD);
            }

            for topition in topitions {
                if !seen.insert(topition) {
                    continue;
                }
                let notify = registry
                    .entries
                    .get(topition)
                    .and_then(Weak::upgrade)
                    .unwrap_or_else(|| {
                        let created = Arc::new(Notify::new());
                        _ = registry
                            .entries
                            .insert(topition.clone(), Arc::downgrade(&created));
                        created
                    });
                notifiers.push(notify);
            }
        }

        if isolation == IsolationLevel::ReadCommitted {
            notifiers.push(Arc::clone(&self.inner.transactions));
        }

        FetchWaiter { notifiers }
    }

    fn lock_partitions(&self) -> MutexGuard<'_, PartitionRegistry> {
        self.inner
            .partitions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Active wakeup handles kept alive for the duration of a single Fetch request.
pub(crate) struct FetchWaiter {
    notifiers: Vec<Arc<Notify>>,
}

impl FetchWaiter {
    /// Registers every notifier before a storage read so that a write finishing during the read
    /// still wakes [`ArmedWaiter::wait_for`].
    pub(crate) fn arm(&self) -> ArmedWaiter {
        let futures = self
            .notifiers
            .iter()
            .map(|notify| {
                let mut notified = Box::pin(Arc::clone(notify).notified_owned());
                // Register in the waiter list before any storage read runs so a notification
                // sent during that read is not lost.
                _ = notified.as_mut().enable();
                notified
            })
            .collect();

        ArmedWaiter { futures }
    }
}

/// Armed wakeup futures waiting for either a local write or the fallback poll delay.
pub(crate) struct ArmedWaiter {
    futures: Vec<Pin<Box<OwnedNotified>>>,
}

impl ArmedWaiter {
    /// Waits until any armed notifier fires or `delay` passes. Returns `true` when a local write
    /// woke the wait and `false` when `delay` elapsed first.
    pub(crate) async fn wait_for(self, delay: Duration) -> bool {
        if self.futures.is_empty() {
            tokio::time::sleep(delay).await;
            return false;
        }

        tokio::select! {
            biased;
            _ = select_all(self.futures) => true,
            _ = tokio::time::sleep(delay) => false,
        }
    }
}

/// Wraps a [`Storage`] implementation and fires a [`FetchWakeup`] whenever a local write or
/// transaction commit succeeds.
#[derive(Clone, Debug)]
pub(crate) struct NotifyingStorage<S> {
    inner: S,
    wakeup: FetchWakeup,
}

impl<S> NotifyingStorage<S> {
    /// Returns a storage wrapper with a fresh [`FetchWakeup`].
    pub(crate) fn new(inner: S) -> Self {
        Self {
            inner,
            wakeup: FetchWakeup::new(),
        }
    }
}

#[async_trait]
impl<S> Storage for NotifyingStorage<S>
where
    S: Storage,
{
    async fn register_broker(&self, broker_registration: BrokerRegistrationRequest) -> Result<()> {
        self.inner.register_broker(broker_registration).await
    }

    async fn create_topic(&self, topic: CreatableTopic, validate_only: bool) -> Result<Uuid> {
        self.inner.create_topic(topic, validate_only).await
    }

    async fn incremental_alter_resource(
        &self,
        resource: AlterConfigsResource,
    ) -> Result<AlterConfigsResourceResponse> {
        self.inner.incremental_alter_resource(resource).await
    }

    async fn delete_records(
        &self,
        topics: &[DeleteRecordsTopic],
    ) -> Result<Vec<DeleteRecordsTopicResult>> {
        self.inner.delete_records(topics).await
    }

    fn delete_records_concurrency(&self) -> DeleteRecordsConcurrency {
        self.inner.delete_records_concurrency()
    }

    fn produce_concurrency(&self) -> usize {
        self.inner.produce_concurrency()
    }

    fn produce_permits(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.inner.produce_permits()
    }

    fn fetch_wakeup(&self) -> Option<&FetchWakeup> {
        Some(&self.wakeup)
    }

    async fn delete_topic(&self, topic: &TopicId) -> Result<ErrorCode> {
        self.inner.delete_topic(topic).await
    }

    async fn brokers(&self) -> Result<Vec<DescribeClusterBroker>> {
        self.inner.brokers().await
    }

    async fn produce(
        &self,
        transaction_id: Option<&str>,
        topition: &Topition,
        batch: deflated::Batch,
    ) -> Result<i64> {
        let result = self.inner.produce(transaction_id, topition, batch).await;
        if result.is_ok() {
            self.wakeup.notify_partition(topition);
        }
        result
    }

    async fn produce_inflated(
        &self,
        transaction_id: Option<&str>,
        topition: &Topition,
        deflated: deflated::Batch,
        inflated: inflated::Batch,
    ) -> Result<i64> {
        let result = self
            .inner
            .produce_inflated(transaction_id, topition, deflated, inflated)
            .await;
        if result.is_ok() {
            self.wakeup.notify_partition(topition);
        }
        result
    }

    async fn produce_all(
        &self,
        transaction_id: Option<&str>,
        entries: Vec<ProduceEntry>,
    ) -> Vec<Result<i64>> {
        let topitions: Vec<Topition> = entries.iter().map(|entry| entry.topition.clone()).collect();
        let results = self.inner.produce_all(transaction_id, entries).await;
        for (topition, result) in topitions.iter().zip(&results) {
            if result.is_ok() {
                self.wakeup.notify_partition(topition);
            }
        }
        results
    }

    async fn fetch(
        &self,
        topition: &'_ Topition,
        offset: i64,
        min_bytes: u32,
        limit: ByteLimit,
        isolation: IsolationLevel,
        fetched_sender: FetchedSender,
    ) -> Result<ReadEnd> {
        self.inner
            .fetch(
                topition,
                offset,
                min_bytes,
                limit,
                isolation,
                fetched_sender,
            )
            .await
    }

    async fn offset_stage(&self, topition: &Topition) -> Result<OffsetStage> {
        self.inner.offset_stage(topition).await
    }

    async fn current_offset_stage(&self, topition: &Topition) -> Result<OffsetStage> {
        self.inner.current_offset_stage(topition).await
    }

    async fn list_offsets(
        &self,
        isolation_level: IsolationLevel,
        offsets: &[(Topition, ListOffset)],
    ) -> Result<Vec<(Topition, ListOffsetResponse)>> {
        self.inner.list_offsets(isolation_level, offsets).await
    }

    async fn offset_commit(
        &self,
        group_id: &str,
        retention_time_ms: Option<Duration>,
        offsets: &[(Topition, OffsetCommitRequest)],
    ) -> Result<Vec<(Topition, ErrorCode)>> {
        self.inner
            .offset_commit(group_id, retention_time_ms, offsets)
            .await
    }

    async fn offset_commit_in_generation(
        &self,
        group_id: &str,
        generation_id: i32,
        retention_time_ms: Option<Duration>,
        offsets: &[(Topition, OffsetCommitRequest)],
    ) -> Result<Vec<(Topition, ErrorCode)>> {
        self.inner
            .offset_commit_in_generation(group_id, generation_id, retention_time_ms, offsets)
            .await
    }

    async fn offset_fetch(
        &self,
        group_id: Option<&str>,
        topics: &[Topition],
        require_stable: Option<bool>,
    ) -> Result<BTreeMap<Topition, CommittedOffset>> {
        self.inner
            .offset_fetch(group_id, topics, require_stable)
            .await
    }

    async fn committed_offset_topitions(
        &self,
        group_id: &str,
    ) -> Result<BTreeMap<Topition, CommittedOffset>> {
        self.inner.committed_offset_topitions(group_id).await
    }

    async fn pending_txn_offsets(&self, group_id: &str) -> Result<BTreeSet<Topition>> {
        self.inner.pending_txn_offsets(group_id).await
    }

    async fn metadata(&self, topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
        self.inner.metadata(topics).await
    }

    async fn upsert_user_scram_credential(
        &self,
        user: &str,
        mechanism: ScramMechanism,
        credential: ScramCredential,
    ) -> Result<()> {
        self.inner
            .upsert_user_scram_credential(user, mechanism, credential)
            .await
    }

    async fn delete_user_scram_credential(
        &self,
        user: &str,
        mechanism: ScramMechanism,
    ) -> Result<()> {
        self.inner
            .delete_user_scram_credential(user, mechanism)
            .await
    }

    async fn user_scram_credential(
        &self,
        user: &str,
        mechanism: ScramMechanism,
    ) -> Result<Option<ScramCredential>> {
        self.inner.user_scram_credential(user, mechanism).await
    }

    async fn describe_config(
        &self,
        name: &str,
        resource: ConfigResource,
        keys: Option<&[String]>,
    ) -> Result<DescribeConfigsResult> {
        self.inner.describe_config(name, resource, keys).await
    }

    async fn list_groups(&self) -> Result<Vec<NamedGroupDetail>> {
        self.inner.list_groups().await
    }

    async fn delete_groups(
        &self,
        group_ids: Option<&[String]>,
    ) -> Result<Vec<DeletableGroupResult>> {
        self.inner.delete_groups(group_ids).await
    }

    async fn describe_groups(
        &self,
        group_ids: Option<&[String]>,
        include_authorized_operations: bool,
    ) -> Result<Vec<NamedGroupDetail>> {
        self.inner
            .describe_groups(group_ids, include_authorized_operations)
            .await
    }

    async fn describe_topic_partitions(
        &self,
        topics: Option<&[TopicId]>,
        partition_limit: i32,
        cursor: Option<Topition>,
    ) -> Result<Vec<DescribeTopicPartitionsResponseTopic>> {
        self.inner
            .describe_topic_partitions(topics, partition_limit, cursor)
            .await
    }

    async fn group_with_version(&self, group_id: &str) -> Result<Option<(GroupDetail, Version)>> {
        self.inner.group_with_version(group_id).await
    }

    async fn update_group(
        &self,
        group_id: &str,
        detail: GroupDetail,
        version: Option<Version>,
    ) -> Result<Version, UpdateError<GroupDetail>> {
        self.inner.update_group(group_id, detail, version).await
    }

    async fn init_producer(
        &self,
        transaction_id: Option<&str>,
        transaction_timeout_ms: i32,
        producer_id: Option<i64>,
        producer_epoch: Option<i16>,
    ) -> Result<ProducerIdResponse> {
        self.inner
            .init_producer(
                transaction_id,
                transaction_timeout_ms,
                producer_id,
                producer_epoch,
            )
            .await
    }

    async fn txn_add_offsets(
        &self,
        transaction_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        group_id: &str,
    ) -> Result<ErrorCode> {
        self.inner
            .txn_add_offsets(transaction_id, producer_id, producer_epoch, group_id)
            .await
    }

    async fn txn_add_partitions(
        &self,
        partitions: TxnAddPartitionsRequest,
    ) -> Result<TxnAddPartitionsResponse> {
        self.inner.txn_add_partitions(partitions).await
    }

    async fn txn_offset_commit(
        &self,
        offsets: TxnOffsetCommitRequest,
    ) -> Result<Vec<TxnOffsetCommitResponseTopic>> {
        self.inner.txn_offset_commit(offsets).await
    }

    async fn txn_end(
        &self,
        transaction_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
    ) -> Result<ErrorCode> {
        let result = self
            .inner
            .txn_end(transaction_id, producer_id, producer_epoch, committed)
            .await;
        if committed && matches!(result, Ok(ErrorCode::None)) {
            self.wakeup.notify_transaction_commit();
        }
        result
    }

    async fn maintain(&self, now: SystemTime) -> Result<()> {
        self.inner.maintain(now).await
    }

    async fn maintain_transactions(&self, now: SystemTime) -> Result<()> {
        self.inner.maintain_transactions(now).await
    }

    async fn aborted_transactions(
        &self,
        topition: &Topition,
        offset: i64,
        last_stable_offset: i64,
    ) -> Result<Vec<AbortedTransaction>> {
        self.inner
            .aborted_transactions(topition, offset, last_stable_offset)
            .await
    }

    async fn describe_producers(&self, topition: &Topition) -> Result<Vec<ProducerState>> {
        self.inner.describe_producers(topition).await
    }

    async fn cluster_id(&self) -> Result<String> {
        self.inner.cluster_id().await
    }

    async fn node(&self) -> Result<i32> {
        self.inner.node().await
    }

    async fn advertised_listener(&self) -> Result<Url> {
        self.inner.advertised_listener().await
    }

    async fn ping(&self) -> Result<()> {
        self.inner.ping().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn armed_waiter_wakes_when_notified_before_waiting() {
        let wakeup = FetchWakeup::new();
        let topition = Topition::new("orders", 0);
        let waiter = wakeup.waiter(
            std::slice::from_ref(&topition),
            IsolationLevel::ReadUncommitted,
        );
        let armed = waiter.arm();

        wakeup.notify_partition(&topition);

        assert!(armed.wait_for(Duration::from_secs(5)).await);
    }

    #[tokio::test(start_paused = true)]
    async fn notification_on_another_partition_does_not_wake_waiter() {
        let wakeup = FetchWakeup::new();
        let watched = Topition::new("orders", 0);
        let other = Topition::new("orders", 1);
        let waiter = wakeup.waiter(&[watched], IsolationLevel::ReadUncommitted);
        let armed = waiter.arm();

        wakeup.notify_partition(&other);

        assert!(!armed.wait_for(Duration::from_millis(50)).await);
    }

    #[tokio::test(start_paused = true)]
    async fn transaction_commit_wakes_only_read_committed_waiters() {
        let wakeup = FetchWakeup::new();
        let topition = Topition::new("orders", 0);

        let committed_waiter = wakeup.waiter(
            std::slice::from_ref(&topition),
            IsolationLevel::ReadCommitted,
        );
        let uncommitted_waiter = wakeup.waiter(&[topition], IsolationLevel::ReadUncommitted);

        let committed_armed = committed_waiter.arm();
        let uncommitted_armed = uncommitted_waiter.arm();

        wakeup.notify_transaction_commit();

        assert!(committed_armed.wait_for(Duration::from_secs(5)).await);
        assert!(!uncommitted_armed.wait_for(Duration::from_millis(50)).await);
    }

    #[test]
    fn dropped_waiters_are_swept_past_threshold() {
        let wakeup = FetchWakeup::new();

        for partition in 0..i32::try_from(MINIMUM_SWEEP_THRESHOLD).unwrap() {
            let topition = Topition::new("ephemeral", partition);
            let _waiter = wakeup.waiter(&[topition], IsolationLevel::ReadUncommitted);
        }

        // The next waiter triggers a sweep of the dead weak entries above.
        let survivor = Topition::new("survivor", 0);
        let _active = wakeup.waiter(&[survivor], IsolationLevel::ReadUncommitted);

        assert_eq!(1, wakeup.lock_partitions().entries.len());
    }
}
