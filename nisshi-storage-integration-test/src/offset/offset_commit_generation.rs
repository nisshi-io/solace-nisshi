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

//! The group coordinator passes the generation of the stored group to
//! [`Storage::offset_commit_in_generation`], never the generation in the request, so that an
//! engine can refuse a commit that another broker's rebalance made stale.

use std::time::Duration;

use nisshi_broker::{
    Error, Result,
    coordinator::group::{Coordinator as _, OffsetCommit, administrator::Controller},
};
use nisshi_sans_io::{
    Body, ErrorCode, OffsetCommitResponse,
    create_topics_request::CreatableTopic,
    offset_commit_request::{OffsetCommitRequestPartition, OffsetCommitRequestTopic},
};
use nisshi_storage::{GroupDetail, Storage, Version};

use crate::{
    group::{self, Formed},
    random,
};

use recording::Recording;

/// The generation that a client without group membership, such as an admin client or a
/// consumer that uses `assign()`, commits with.
const NO_GENERATION: i32 = -1;

const COMMITTED_OFFSET: i64 = 12_321;

/// A member's commit refreshes its contact, so the coordinator writes the group, and passes the
/// generation of the group that it wrote.
pub async fn member_commit_passes_the_generation_of_the_group_it_wrote(
    storage: impl Storage + Clone,
) -> Result<()> {
    let recording = Recording::new(storage.clone());
    let coordinator = Controller::with_storage(recording.clone())?;

    let Formed {
        group,
        generation_id,
        member_id,
    } = group::form_group(&coordinator)
        .await
        .map_err(|error| Error::Message(error.to_string()))?;
    let topic = create_topic(&storage).await?;

    assert_eq!(
        vec![ErrorCode::None],
        commit(&coordinator, &group, generation_id, &member_id, &topic).await?
    );

    let (stored, _) = stored_group(&storage, &group).await?;
    assert_eq!(generation_id, stored.generation_id);
    assert_eq!(vec![Some(stored.generation_id)], recording.generations());

    Ok(())
}

pub async fn commit_that_expires_the_last_member_passes_the_new_generation(
    storage: impl Storage + Clone,
) -> Result<()> {
    let recording = Recording::new(storage.clone());
    let coordinator = Controller::with_storage(recording.clone())?;
    let Formed {
        group,
        generation_id,
        member_id,
    } = group::form_group(&coordinator)
        .await
        .map_err(|error| Error::Message(error.to_string()))?;
    let topic = create_topic(&storage).await?;

    let (formed, _) = stored_group(&storage, &group).await?;
    assert!(formed.members.contains_key(&member_id), "{formed:?}");
    let session_timeout = Duration::from_millis(u64::try_from(formed.session_timeout_ms)?);

    // The coordinator times sessions on its monotonic clock. The paused clock moves it past the
    // member's session, with no request in flight, and the resumed clock keeps the offset.
    tokio::time::pause();
    tokio::time::advance(session_timeout + Duration::from_millis(1)).await;
    tokio::time::resume();

    assert_eq!(
        vec![ErrorCode::None],
        commit(&coordinator, &group, NO_GENERATION, "", &topic).await?
    );

    let (empty, _) = stored_group(&storage, &group).await?;
    assert!(empty.members.is_empty(), "{empty:?}");
    assert_eq!(generation_id + 1, empty.generation_id);
    assert_eq!(vec![Some(empty.generation_id)], recording.generations());
    Ok(())
}

/// Kafka accepts a commit with generation -1 to an empty group whatever the group's generation
/// is. The check changes nothing, so the coordinator writes no group, and passes the generation
/// of the group that it read, not -1.
pub async fn commit_to_an_empty_group_passes_its_stored_generation(
    storage: impl Storage + Clone,
) -> Result<()> {
    let recording = Recording::new(storage.clone());
    let mut coordinator = Controller::with_storage(recording.clone())?;

    let Formed {
        group, member_id, ..
    } = group::form_group(&coordinator)
        .await
        .map_err(|error| Error::Message(error.to_string()))?;
    _ = group::leave(&mut coordinator, &group, &member_id, None).await?;
    let topic = create_topic(&storage).await?;

    let (empty, version) = stored_group(&storage, &group).await?;
    assert!(empty.members.is_empty(), "{empty:?}");
    assert!(empty.generation_id > 0, "{empty:?}");

    assert_eq!(
        vec![ErrorCode::None],
        commit(&coordinator, &group, NO_GENERATION, "", &topic).await?
    );

    assert_eq!(version, stored_group(&storage, &group).await?.1);
    assert_eq!(vec![Some(empty.generation_id)], recording.generations());

    Ok(())
}

/// A commit with generation -1 to a group that storage does not hold writes the group, and
/// passes the generation of the group that it wrote.
pub async fn commit_to_a_new_group_passes_the_generation_it_wrote(
    storage: impl Storage + Clone,
) -> Result<()> {
    let recording = Recording::new(storage.clone());
    let coordinator = Controller::with_storage(recording.clone())?;

    let group = random::alphanumeric_string(15);
    let topic = create_topic(&storage).await?;

    assert_eq!(
        vec![ErrorCode::None],
        commit(&coordinator, &group, NO_GENERATION, "", &topic).await?
    );

    let (stored, _) = stored_group(&storage, &group).await?;
    assert_eq!(0, stored.generation_id);
    assert_eq!(vec![Some(stored.generation_id)], recording.generations());

    Ok(())
}

async fn create_topic(storage: &impl Storage) -> Result<String> {
    let topic = random::alphanumeric_string(15);

    _ = storage
        .create_topic(
            CreatableTopic::default()
                .name(topic.clone())
                .num_partitions(1)
                .replication_factor(0)
                .assignments(Some([].into()))
                .configs(Some([].into())),
            false,
        )
        .await?;

    Ok(topic)
}

/// Returns the group as storage holds it, with its version.
async fn stored_group(storage: &impl Storage, group: &str) -> Result<(GroupDetail, Version)> {
    storage
        .group_with_version(group)
        .await?
        .ok_or_else(|| Error::Message(format!("storage holds no group {group}")))
}

/// Commits an offset for partition 0 of `topic` through the coordinator, and returns the error
/// code of each partition in the response.
async fn commit<S>(
    coordinator: &Controller<S>,
    group: &str,
    generation_id: i32,
    member_id: &str,
    topic: &str,
) -> Result<Vec<ErrorCode>>
where
    S: Storage + Clone,
{
    let topics = [OffsetCommitRequestTopic::default()
        .name(topic.into())
        .partitions(Some(vec![
            OffsetCommitRequestPartition::default()
                .partition_index(0)
                .committed_offset(COMMITTED_OFFSET),
        ]))];

    let committed = coordinator
        .offset_commit(OffsetCommit {
            group_id: group,
            generation_id_or_member_epoch: Some(generation_id),
            member_id: Some(member_id),
            group_instance_id: None,
            retention_time_ms: None,
            topics: Some(&topics),
            is_transactional: false,
        })
        .await?;

    let Body::OffsetCommitResponse(OffsetCommitResponse {
        topics: Some(committed_topics),
        ..
    }) = committed
    else {
        return Err(Error::Message(format!(
            "expected an offset commit response: {committed:?}"
        )));
    };

    committed_topics
        .iter()
        .flat_map(|topic| topic.partitions.iter().flatten())
        .map(|partition| ErrorCode::try_from(partition.error_code).map_err(Into::into))
        .collect()
}

mod recording {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::{Arc, Mutex},
        time::{Duration, SystemTime},
    };

    use async_trait::async_trait;
    use nisshi_sans_io::{
        ConfigResource, ErrorCode, IsolationLevel, ListOffset, ScramMechanism,
        create_topics_request::CreatableTopic, delete_groups_response::DeletableGroupResult,
        delete_records_request::DeleteRecordsTopic,
        delete_records_response::DeleteRecordsTopicResult,
        describe_cluster_response::DescribeClusterBroker,
        describe_configs_response::DescribeConfigsResult,
        describe_topic_partitions_response::DescribeTopicPartitionsResponseTopic,
        fetch_response::AbortedTransaction,
        incremental_alter_configs_request::AlterConfigsResource,
        incremental_alter_configs_response::AlterConfigsResourceResponse, record::deflated,
        txn_offset_commit_response::TxnOffsetCommitResponseTopic,
    };
    use nisshi_storage::{
        BrokerRegistrationRequest, ByteLimit, CommittedOffset, GroupDetail, ListOffsetResponse,
        MetadataResponse, NamedGroupDetail, OffsetCommitRequest, OffsetStage, ProducerIdResponse,
        ReadEnd, Result, ScramCredential, Storage, TopicId, Topition, TxnAddPartitionsRequest,
        TxnAddPartitionsResponse, TxnOffsetCommitRequest, UpdateError, Version,
    };
    use url::Url;
    use uuid::Uuid;

    /// Delegates to `storage`, and records the generation of each offset commit that reaches it:
    /// `Some` for `offset_commit_in_generation`, `None` for `offset_commit`.
    #[derive(Clone, Debug)]
    pub(super) struct Recording<S> {
        storage: S,
        generations: Arc<Mutex<Vec<Option<i32>>>>,
    }

    impl<S> Recording<S> {
        pub(super) fn new(storage: S) -> Self {
            Self {
                storage,
                generations: Arc::default(),
            }
        }

        /// The generation of each offset commit so far, in order.
        pub(super) fn generations(&self) -> Vec<Option<i32>> {
            self.generations.lock().expect("generations").clone()
        }
    }

    #[async_trait]
    impl<S> Storage for Recording<S>
    where
        S: Storage,
    {
        async fn register_broker(
            &self,
            broker_registration: BrokerRegistrationRequest,
        ) -> Result<()> {
            self.storage.register_broker(broker_registration).await
        }

        async fn create_topic(&self, topic: CreatableTopic, validate_only: bool) -> Result<Uuid> {
            self.storage.create_topic(topic, validate_only).await
        }

        async fn incremental_alter_resource(
            &self,
            resource: AlterConfigsResource,
        ) -> Result<AlterConfigsResourceResponse> {
            self.storage.incremental_alter_resource(resource).await
        }

        async fn delete_records(
            &self,
            topics: &[DeleteRecordsTopic],
        ) -> Result<Vec<DeleteRecordsTopicResult>> {
            self.storage.delete_records(topics).await
        }

        async fn delete_topic(&self, topic: &TopicId) -> Result<ErrorCode> {
            self.storage.delete_topic(topic).await
        }

        async fn brokers(&self) -> Result<Vec<DescribeClusterBroker>> {
            self.storage.brokers().await
        }

        async fn produce(
            &self,
            transaction_id: Option<&str>,
            topition: &Topition,
            batch: deflated::Batch,
        ) -> Result<i64> {
            self.storage.produce(transaction_id, topition, batch).await
        }

        async fn fetch(
            &self,
            topition: &'_ Topition,
            offset: i64,
            min_bytes: u32,
            limit: ByteLimit,
            isolation: IsolationLevel,
            fetched_sender: nisshi_storage::FetchedSender,
        ) -> Result<ReadEnd> {
            self.storage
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
            self.storage.offset_stage(topition).await
        }

        async fn list_offsets(
            &self,
            isolation_level: IsolationLevel,
            offsets: &[(Topition, ListOffset)],
        ) -> Result<Vec<(Topition, ListOffsetResponse)>> {
            self.storage.list_offsets(isolation_level, offsets).await
        }

        async fn offset_commit(
            &self,
            group_id: &str,
            retention_time_ms: Option<Duration>,
            offsets: &[(Topition, OffsetCommitRequest)],
        ) -> Result<Vec<(Topition, ErrorCode)>> {
            self.generations.lock()?.push(None);
            self.storage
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
            self.generations.lock()?.push(Some(generation_id));
            self.storage
                .offset_commit_in_generation(group_id, generation_id, retention_time_ms, offsets)
                .await
        }

        async fn offset_fetch(
            &self,
            group_id: Option<&str>,
            topics: &[Topition],
            require_stable: Option<bool>,
        ) -> Result<BTreeMap<Topition, CommittedOffset>> {
            self.storage
                .offset_fetch(group_id, topics, require_stable)
                .await
        }

        async fn committed_offset_topitions(
            &self,
            group_id: &str,
        ) -> Result<BTreeMap<Topition, CommittedOffset>> {
            self.storage.committed_offset_topitions(group_id).await
        }

        async fn pending_txn_offsets(&self, group_id: &str) -> Result<BTreeSet<Topition>> {
            self.storage.pending_txn_offsets(group_id).await
        }

        async fn metadata(&self, topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
            self.storage.metadata(topics).await
        }

        async fn upsert_user_scram_credential(
            &self,
            user: &str,
            mechanism: ScramMechanism,
            credential: ScramCredential,
        ) -> Result<()> {
            self.storage
                .upsert_user_scram_credential(user, mechanism, credential)
                .await
        }

        async fn delete_user_scram_credential(
            &self,
            user: &str,
            mechanism: ScramMechanism,
        ) -> Result<()> {
            self.storage
                .delete_user_scram_credential(user, mechanism)
                .await
        }

        async fn user_scram_credential(
            &self,
            user: &str,
            mechanism: ScramMechanism,
        ) -> Result<Option<ScramCredential>> {
            self.storage.user_scram_credential(user, mechanism).await
        }

        async fn describe_config(
            &self,
            name: &str,
            resource: ConfigResource,
            keys: Option<&[String]>,
        ) -> Result<DescribeConfigsResult> {
            self.storage.describe_config(name, resource, keys).await
        }

        async fn list_groups(&self) -> Result<Vec<NamedGroupDetail>> {
            self.storage.list_groups().await
        }

        async fn delete_groups(
            &self,
            group_ids: Option<&[String]>,
        ) -> Result<Vec<DeletableGroupResult>> {
            self.storage.delete_groups(group_ids).await
        }

        async fn describe_groups(
            &self,
            group_ids: Option<&[String]>,
            include_authorized_operations: bool,
        ) -> Result<Vec<NamedGroupDetail>> {
            self.storage
                .describe_groups(group_ids, include_authorized_operations)
                .await
        }

        async fn describe_topic_partitions(
            &self,
            topics: Option<&[TopicId]>,
            partition_limit: i32,
            cursor: Option<Topition>,
        ) -> Result<Vec<DescribeTopicPartitionsResponseTopic>> {
            self.storage
                .describe_topic_partitions(topics, partition_limit, cursor)
                .await
        }

        async fn group_with_version(
            &self,
            group_id: &str,
        ) -> Result<Option<(GroupDetail, Version)>> {
            self.storage.group_with_version(group_id).await
        }

        async fn update_group(
            &self,
            group_id: &str,
            detail: GroupDetail,
            version: Option<Version>,
        ) -> Result<Version, UpdateError<GroupDetail>> {
            self.storage.update_group(group_id, detail, version).await
        }

        async fn init_producer(
            &self,
            transaction_id: Option<&str>,
            transaction_timeout_ms: i32,
            producer_id: Option<i64>,
            producer_epoch: Option<i16>,
        ) -> Result<ProducerIdResponse> {
            self.storage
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
            self.storage
                .txn_add_offsets(transaction_id, producer_id, producer_epoch, group_id)
                .await
        }

        async fn txn_add_partitions(
            &self,
            partitions: TxnAddPartitionsRequest,
        ) -> Result<TxnAddPartitionsResponse> {
            self.storage.txn_add_partitions(partitions).await
        }

        async fn txn_offset_commit(
            &self,
            offsets: TxnOffsetCommitRequest,
        ) -> Result<Vec<TxnOffsetCommitResponseTopic>> {
            self.storage.txn_offset_commit(offsets).await
        }

        async fn txn_end(
            &self,
            transaction_id: &str,
            producer_id: i64,
            producer_epoch: i16,
            committed: bool,
        ) -> Result<ErrorCode> {
            self.storage
                .txn_end(transaction_id, producer_id, producer_epoch, committed)
                .await
        }

        async fn maintain(&self, now: SystemTime) -> Result<()> {
            self.storage.maintain(now).await
        }

        async fn maintain_transactions(&self, now: SystemTime) -> Result<()> {
            self.storage.maintain_transactions(now).await
        }

        async fn aborted_transactions(
            &self,
            topition: &Topition,
            offset: i64,
            last_stable_offset: i64,
        ) -> Result<Vec<AbortedTransaction>> {
            self.storage
                .aborted_transactions(topition, offset, last_stable_offset)
                .await
        }

        async fn cluster_id(&self) -> Result<String> {
            self.storage.cluster_id().await
        }

        async fn node(&self) -> Result<i32> {
            self.storage.node().await
        }

        async fn advertised_listener(&self) -> Result<Url> {
            self.storage.advertised_listener().await
        }

        async fn ping(&self) -> Result<()> {
            self.storage.ping().await
        }
    }
}
