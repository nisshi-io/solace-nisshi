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

//! A group coordinator that passes every call to the coordinator under test, and lets a
//! scenario answer the heartbeats of chosen consumers with `COORDINATOR_LOAD_IN_PROGRESS`.
//!
//! Nisshi's coordinator never answers `COORDINATOR_LOAD_IN_PROGRESS`, so only a wrapper can
//! send it. A case that uses it checks the client's handling of the code, and the coordinator's
//! session timer, which hears nothing from the consumer while the wrapper answers for it.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use nisshi_broker::coordinator::group::{Coordinator, OffsetCommit};
use nisshi_sans_io::{
    Body, ErrorCode, HeartbeatResponse, JoinGroupResponse,
    join_group_request::JoinGroupRequestProtocol,
    leave_group_request::MemberIdentity,
    offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopic},
    sync_group_request::SyncGroupRequestAssignment,
};
use tokio::{sync::watch, time::timeout};

/// What the wrapper learned and the faults that it injects, shared by every clone.
#[derive(Debug)]
pub(crate) struct Observations {
    /// The client id of each member id that a JoinGroup answer gave out.
    clients: Mutex<BTreeMap<String, String>>,
    /// The client ids whose heartbeats the wrapper answers itself.
    silenced: Mutex<BTreeSet<String>>,
    /// The number of heartbeats of each client id that the coordinator under test answered
    /// with no error.
    answered: watch::Sender<BTreeMap<String, u64>>,
}

impl Default for Observations {
    fn default() -> Self {
        Self {
            clients: Mutex::default(),
            silenced: Mutex::default(),
            answered: watch::Sender::new(BTreeMap::new()),
        }
    }
}

impl Observations {
    /// Answers each heartbeat of `client_id` with `COORDINATOR_LOAD_IN_PROGRESS`, without
    /// passing it to the coordinator under test.
    pub(crate) fn silence(&self, client_id: &str) {
        _ = self
            .silenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(client_id.to_owned());
    }

    /// Passes every heartbeat to the coordinator under test again.
    pub(crate) fn heal(&self) {
        self.silenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
    }

    /// Returns how many heartbeats of `client_id` the coordinator under test answered with no
    /// error.
    pub(crate) fn heartbeats_answered(&self, client_id: &str) -> u64 {
        self.answered
            .borrow()
            .get(client_id)
            .copied()
            .unwrap_or_default()
    }

    /// Waits until the coordinator under test answered more than `seen` heartbeats of
    /// `client_id` with no error, for at most `limit`.
    pub(crate) async fn wait_for_heartbeat(
        &self,
        client_id: &str,
        seen: u64,
        limit: Duration,
    ) -> Result<()> {
        let mut answered = self.answered.subscribe();
        timeout(
            limit,
            answered
                .wait_for(|answered| answered.get(client_id).copied().unwrap_or_default() > seen),
        )
        .await
        .map_err(|_| anyhow!("{client_id}: no heartbeat answered within {limit:?}"))?
        .map(drop)
        .map_err(Into::into)
    }

    fn client_of(&self, member_id: &str) -> Option<String> {
        self.clients
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(member_id)
            .cloned()
    }

    fn is_silenced(&self, client_id: &str) -> bool {
        self.silenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(client_id)
    }
}

/// The coordinator under test, behind [`Observations`].
#[derive(Clone, Debug)]
pub(crate) struct Observed<C> {
    inner: C,
    observations: Arc<Observations>,
}

impl<C> Observed<C> {
    pub(crate) fn new(inner: C, observations: Arc<Observations>) -> Self {
        Self {
            inner,
            observations,
        }
    }
}

#[async_trait]
impl<C> Coordinator for Observed<C>
where
    C: Coordinator,
{
    async fn join(
        &self,
        api_version: i16,
        client_id: Option<&str>,
        client_host: Option<&str>,
        group_id: &str,
        session_timeout_ms: i32,
        rebalance_timeout_ms: Option<i32>,
        member_id: &str,
        group_instance_id: Option<&str>,
        protocol_type: &str,
        protocols: Option<&[JoinGroupRequestProtocol]>,
        reason: Option<&str>,
    ) -> nisshi_broker::Result<Body> {
        let body = self
            .inner
            .join(
                api_version,
                client_id,
                client_host,
                group_id,
                session_timeout_ms,
                rebalance_timeout_ms,
                member_id,
                group_instance_id,
                protocol_type,
                protocols,
                reason,
            )
            .await?;

        if let (Body::JoinGroupResponse(JoinGroupResponse { member_id, .. }), Some(client_id)) =
            (&body, client_id)
            && !member_id.is_empty()
        {
            _ = self
                .observations
                .clients
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(member_id.clone(), client_id.to_owned());
        }
        Ok(body)
    }

    async fn sync(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        protocol_type: Option<&str>,
        protocol_name: Option<&str>,
        assignments: Option<&[SyncGroupRequestAssignment]>,
    ) -> nisshi_broker::Result<Body> {
        self.inner
            .sync(
                group_id,
                generation_id,
                member_id,
                group_instance_id,
                protocol_type,
                protocol_name,
                assignments,
            )
            .await
    }

    async fn heartbeat(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> nisshi_broker::Result<Body> {
        let client_id = self.observations.client_of(member_id);

        if client_id
            .as_deref()
            .is_some_and(|client_id| self.observations.is_silenced(client_id))
        {
            return Ok(HeartbeatResponse::default()
                .throttle_time_ms(Some(0))
                .error_code(ErrorCode::CoordinatorLoadInProgress.into())
                .into());
        }

        let body = self
            .inner
            .heartbeat(group_id, generation_id, member_id, group_instance_id)
            .await?;

        if let (Body::HeartbeatResponse(HeartbeatResponse { error_code, .. }), Some(client_id)) =
            (&body, client_id)
            && *error_code == i16::from(ErrorCode::None)
        {
            self.observations.answered.send_modify(|answered| {
                *answered.entry(client_id).or_default() += 1;
            });
        }
        Ok(body)
    }

    async fn leave(
        &self,
        group_id: &str,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> nisshi_broker::Result<Body> {
        self.inner.leave(group_id, member_id, members).await
    }

    async fn offset_commit(&self, detail: OffsetCommit<'_>) -> nisshi_broker::Result<Body> {
        self.inner.offset_commit(detail).await
    }

    async fn txn_offset_commit_fence(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> nisshi_broker::Result<Option<ErrorCode>> {
        self.inner
            .txn_offset_commit_fence(group_id, generation_id, member_id, group_instance_id)
            .await
    }

    async fn offset_fetch(
        &self,
        group_id: Option<&str>,
        topics: Option<&[OffsetFetchRequestTopic]>,
        groups: Option<&[OffsetFetchRequestGroup]>,
        require_stable: Option<bool>,
    ) -> nisshi_broker::Result<Body> {
        self.inner
            .offset_fetch(group_id, topics, groups, require_stable)
            .await
    }

    async fn delete_groups(&self, group_ids: &[String]) -> nisshi_broker::Result<Body> {
        self.inner.delete_groups(group_ids).await
    }

    async fn list_groups(&self, states_filter: Option<&[String]>) -> nisshi_broker::Result<Body> {
        self.inner.list_groups(states_filter).await
    }

    async fn describe_groups(
        &self,
        group_ids: Option<&[String]>,
        include_authorized_operations: bool,
    ) -> nisshi_broker::Result<Body> {
        self.inner
            .describe_groups(group_ids, include_authorized_operations)
            .await
    }
}
