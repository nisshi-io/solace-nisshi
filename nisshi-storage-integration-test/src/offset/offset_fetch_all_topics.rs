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

//! `OffsetFetch` versions 2 to 7 with a null `topics` return every offset that
//! the group has committed, as Kafka does, and as version 8 and later do for a
//! group whose `topics` is null. An empty `topics` returns none.

use std::collections::BTreeMap;

use crate::commit_metadata::{self, PARTITION};
use crate::random;
use nisshi_broker::{
    Result,
    coordinator::group::{Coordinator as _, administrator::Controller},
};
use nisshi_sans_io::{
    ErrorCode, OffsetFetchResponse,
    offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopic},
};
use nisshi_storage::{OffsetCommitRequest, Storage, Topition};

const OFFSET: i64 = 10;
const OTHER_OFFSET: i64 = 20;

/// Fetches the group's offsets in the per-topic shape of versions 0 to 7,
/// returning each partition's committed offset by topic and partition, after
/// asserting that the request and each partition succeeded.
async fn fetch_by_topic<G>(
    controller: &Controller<G>,
    group_id: &str,
    topics: Option<&[OffsetFetchRequestTopic]>,
) -> Result<BTreeMap<Topition, i64>>
where
    G: Storage + Clone,
{
    let response = controller
        .offset_fetch(Some(group_id), topics, None, Some(false))
        .await
        .and_then(|body| OffsetFetchResponse::try_from(body).map_err(Into::into))?;

    assert_eq!(Some(i16::from(ErrorCode::None)), response.error_code);

    let mut offsets = BTreeMap::new();

    for topic in response.topics.unwrap_or_default() {
        for partition in topic.partitions.unwrap_or_default() {
            assert_eq!(i16::from(ErrorCode::None), partition.error_code);
            assert_eq!(
                None,
                offsets.insert(
                    Topition::new(&topic.name, partition.partition_index),
                    partition.committed_offset,
                )
            );
        }
    }

    Ok(offsets)
}

/// Fetches every committed offset of the group in the per-group shape of
/// version 8 and later, keyed as [`fetch_by_topic`] keys them.
async fn fetch_all_by_group<G>(
    controller: &Controller<G>,
    group_id: &str,
) -> Result<BTreeMap<Topition, i64>>
where
    G: Storage + Clone,
{
    let response = controller
        .offset_fetch(
            None,
            None,
            Some(&[OffsetFetchRequestGroup::default()
                .group_id(group_id.into())
                .member_id(None)
                .member_epoch(Some(-1))
                .topics(None)]),
            Some(false),
        )
        .await
        .and_then(|body| OffsetFetchResponse::try_from(body).map_err(Into::into))?;

    let groups = response.groups.unwrap_or_default();
    assert_eq!(1, groups.len());
    assert_eq!(i16::from(ErrorCode::None), groups[0].error_code);

    let mut offsets = BTreeMap::new();

    for topic in groups[0].topics.as_deref().unwrap_or_default() {
        for partition in topic.partitions.as_deref().unwrap_or_default() {
            assert_eq!(i16::from(ErrorCode::None), partition.error_code);
            assert_eq!(
                None,
                offsets.insert(
                    Topition::new(&topic.name, partition.partition_index),
                    partition.committed_offset,
                )
            );
        }
    }

    Ok(offsets)
}

/// A null `topics` list returns each partition's committed offset for the group
/// and omits topics with no commits.
pub async fn null_topics_returns_every_committed_offset<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let cluster_id = cluster_id.into();
    let topic = commit_metadata::create_topic(cluster_id.as_str(), broker_id, &storage).await?;
    let other = commit_metadata::create_topic(cluster_id.as_str(), broker_id, &storage).await?;
    let uncommitted =
        commit_metadata::create_topic(cluster_id.as_str(), broker_id, &storage).await?;
    let group_id = random::alphanumeric_string(15);

    commit_metadata::offset_commit(
        &storage,
        &group_id,
        &topic,
        OffsetCommitRequest::default().offset(OFFSET),
    )
    .await?;

    commit_metadata::offset_commit(
        &storage,
        &group_id,
        &other,
        OffsetCommitRequest::default().offset(OTHER_OFFSET),
    )
    .await?;

    let controller = Controller::with_storage(storage)?;

    let all = fetch_by_topic(&controller, &group_id, None).await?;

    assert_eq!(
        BTreeMap::from([
            (Topition::new(topic, PARTITION), OFFSET),
            (Topition::new(other, PARTITION), OTHER_OFFSET),
        ]),
        all
    );
    assert!(!all.keys().any(|topition| topition.topic() == uncommitted));

    assert_eq!(all, fetch_all_by_group(&controller, &group_id).await?);

    Ok(())
}

/// A null `topics` for a group that has committed nothing succeeds with no
/// offsets.
pub async fn null_topics_of_a_group_without_commits_returns_no_offsets<G>(storage: G) -> Result<()>
where
    G: Storage + Clone,
{
    let controller = Controller::with_storage(storage)?;
    let group_id = random::alphanumeric_string(15);

    assert_eq!(
        BTreeMap::new(),
        fetch_by_topic(&controller, &group_id, None).await?
    );

    Ok(())
}

/// An empty `topics` asks for no partitions, so it returns no offsets even
/// when the group has committed some.
pub async fn empty_topics_returns_no_offsets<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = commit_metadata::create_topic(cluster_id, broker_id, &storage).await?;
    let group_id = random::alphanumeric_string(15);

    commit_metadata::offset_commit(
        &storage,
        &group_id,
        &topic,
        OffsetCommitRequest::default().offset(OFFSET),
    )
    .await?;

    let controller = Controller::with_storage(storage)?;

    assert_eq!(
        BTreeMap::new(),
        fetch_by_topic(&controller, &group_id, Some(&[])).await?
    );

    Ok(())
}
