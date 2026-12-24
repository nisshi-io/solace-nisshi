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

//! [`Controller`] runs the group state machine of [`nisshi_coordinator`] over storage.
//! Before a request takes its step, the coordinator reads the group, expires lapsed sessions
//! and settles the group. It can skip the write if the group stays the same.
//!
//! Kafka keeps a rebalance in memory on one broker. Any Nisshi broker that shares the storage
//! can coordinate a group, so the coordinator stores the rebalance with the group as
//! [`GroupRebalance`](nisshi_storage::GroupRebalance). A conditional write lets only one broker
//! advance the group from a given version. Kafka runs each timer when it fires. Here a deadline
//! takes effect when a request next reads the group.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fmt::Debug,
    hash::Hash,
    ops::Deref,
    sync::{Arc, LazyLock, Mutex},
    time::{Instant, SystemTime},
};

use async_trait::async_trait;
use futures::{StreamExt, stream};
use nisshi_sans_io::{
    Body, DeleteGroupsResponse, ErrorCode,
    consumer::{MemberAssignment, MemberMetadata},
    delete_groups_response::DeletableGroupResult,
    join_group_request::JoinGroupRequestProtocol,
    leave_group_request::MemberIdentity,
    leave_group_response::LeaveGroupResponse,
    offset_commit_response::{
        OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
    },
    offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopic},
    offset_fetch_response::{
        OffsetFetchResponse, OffsetFetchResponseGroup, OffsetFetchResponsePartition,
        OffsetFetchResponsePartitions, OffsetFetchResponseTopic, OffsetFetchResponseTopics,
    },
    sync_group_request::SyncGroupRequestAssignment,
};
use nisshi_storage::{
    CommittedOffset, GroupDetail, GroupDetailResponse, NamedGroupDetail, OffsetCommitRequest,
    STORAGE_FAILURE_WARN_INTERVAL, Storage, Topition, UpdateError, Version, WarnLimit,
    describe_groups_response, list_groups_response, offset_metadata,
};
use opentelemetry::{KeyValue, metrics::Counter};
use tokio::{
    sync::Notify,
    time::{Duration, sleep},
};
use tracing::{debug, error, info, instrument, warn};

use crate::{Error, METER, Result};

use nisshi_coordinator::response;

use super::{Coordinator, OffsetCommit};

pub use nisshi_coordinator::{
    Deadline, ExpireOutcome, Formed, Forming, Group, GroupCoordinatorConfig, Inner, JoinRequest,
    Member, PassedDeadlines, Reply, SessionTimeout, StoredDeadline, SyncRequest, Wrapper,
};

mod contacts;
mod deadlines;
mod subscription;

use contacts::Contacts;
use deadlines::{Deadlines, Issued, Issuing};
use subscription::{ChangeMap, Subscription};

/// [Kafka] starts a read for every group and answers in request order. Limit concurrent reads
/// per request to bound the number of storage connections one batch can hold.
///
/// [Kafka]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L1521-L1552
const OFFSET_FETCH_GROUP_CONCURRENCY: usize = 4;

/// The message of the event that the coordinator logs when a `JoinGroup` sets the session timeout
/// of a group.
const GROUP_SESSION_TIMEOUT_SET: &str = "a joining member set the group's session timeout";

static COORDINATOR_REQUESTS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("nisshi_group_coordinator_requests")
        .with_description("consumer group coordinator requests")
        .build()
});

/// A group as this coordinator last learned it from storage, by a read or a write.
#[derive(Clone, Debug)]
struct Learned {
    group: Wrapper,
    version: Option<Version>,
    at: Instant,
}

type WrapperMap = Arc<Mutex<BTreeMap<String, Learned>>>;

/// Where a request found the group that it runs on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Source {
    Cache,
    Storage,
}

struct HeldJoin {
    member_id: String,
    generation_id: i32,
    since: Instant,
}

impl HeldJoin {
    /// Returns whether the cache includes this join. A late write can cache a deleted
    /// group with a higher generation and a different member id for the same instance.
    fn can_resume_from(&self, cached: &Wrapper) -> bool {
        (cached.generation_id() > self.generation_id && cached.contains_member(&self.member_id))
            || (cached.generation_id() == self.generation_id
                && cached
                    .join_phase()
                    .is_some_and(|phase| phase.joined.contains(&self.member_id)))
    }
}

#[derive(Clone, Debug)]
pub struct Controller<O> {
    storage: O,
    config: GroupCoordinatorConfig,
    wrappers: WrapperMap,
    /// Wakes the requests that this coordinator holds for a group, after each change that it
    /// stores for the group.
    changes: ChangeMap,
    first_reads: Arc<Mutex<FirstReads>>,
}

impl<O> Controller<O>
where
    O: Storage + Clone,
{
    pub fn new(storage: O, config: GroupCoordinatorConfig) -> Self {
        Self {
            storage,
            config,
            wrappers: Arc::new(Mutex::new(BTreeMap::new())),
            changes: Arc::new(Mutex::new(BTreeMap::new())),
            first_reads: Arc::new(Mutex::new(FirstReads::new(config))),
        }
    }

    pub fn with_storage(storage: O) -> Result<Self> {
        Ok(Self::new(storage, GroupCoordinatorConfig::default()))
    }

    #[cfg(test)]
    pub(crate) fn config(&self) -> GroupCoordinatorConfig {
        self.config
    }

    /// Returns a hold on the group's notifier, for a request that waits for a change of the group.
    fn subscribe(&self, group_id: &str) -> Result<Subscription> {
        self.changes
            .lock()
            .map(|mut changes| {
                let notify = changes
                    .entry(group_id.to_owned())
                    .or_insert_with(|| Arc::new(Notify::new()))
                    .clone();

                Subscription::new(&self.changes, group_id, notify)
            })
            .map_err(Into::into)
    }

    /// Wakes the requests that wait on the group. A group without an entry has no waiting request,
    /// because each request adds the entry before it waits.
    fn wake_waiters(&self, group_id: &str) -> Result<()> {
        self.changes
            .lock()
            .map(|changes| {
                if let Some(notify) = changes.get(group_id) {
                    notify.notify_waiters();
                }
            })
            .map_err(Into::into)
    }

    /// Returns the cached group if this coordinator learned it less than `max_age` ago.
    fn cached(
        &self,
        group_id: &str,
        max_age: Duration,
    ) -> Result<Option<(Wrapper, Option<Version>)>> {
        self.wrappers
            .lock()
            .map(|wrappers| {
                wrappers
                    .get(group_id)
                    .filter(|learned| learned.at.elapsed() < max_age)
                    .map(|learned| (learned.group.clone(), learned.version.clone()))
            })
            .map_err(Into::into)
    }

    /// Records the group's timers. Caches the group only if no other request has
    /// observed it since this request started.
    fn cache(
        &self,
        group_id: &str,
        group: Wrapper,
        version: Option<Version>,
        before: u64,
    ) -> Result<()> {
        let mut wrappers = self.wrappers.lock()?;
        let mut reads = self.first_reads.lock()?;
        let now = SystemTime::now();
        let monotonic_now = tokio::time::Instant::now();
        if reads.observe_since(group_id, &group, now, monotonic_now, before) {
            _ = wrappers.insert(
                group_id.to_owned(),
                Learned {
                    group,
                    version,
                    at: Instant::now(),
                },
            );
        } else {
            _ = wrappers.remove(group_id);
        }
        Ok(())
    }

    /// Returns the group as storage holds it, or an empty group if storage holds none. The
    /// coordinator caches only a group that storage holds, because a client chooses the group id.
    async fn stored_group(&self, group_id: &str) -> Result<(Wrapper, Option<Version>)> {
        let before = self.first_reads.lock()?.revision;
        let stored = match self.storage.group_with_version(group_id).await? {
            Some((detail, version)) => (Wrapper::from_group_detail(detail), Some(version)),

            None => return Ok((Wrapper::Forming(Inner::new()), None)),
        };

        self.cache(group_id, stored.0.clone(), stored.1.clone(), before)?;
        Ok(stored)
    }

    /// Returns the group as this coordinator learned it less than `max_age` ago, or as storage
    /// holds it.
    async fn recent_group(
        &self,
        group_id: &str,
        max_age: Duration,
    ) -> Result<(Wrapper, Option<Version>, Source)> {
        match self.cached(group_id, max_age)? {
            Some((group, version)) => Ok((group, version, Source::Cache)),
            None => self
                .stored_group(group_id)
                .await
                .map(|(group, version)| (group, version, Source::Storage)),
        }
    }

    /// Stores `wrapper` and logs expired sessions if storage still holds `version`.
    /// Returns `false` if another writer changed the group.
    async fn store_group(
        &self,
        group_id: &str,
        wrapper: &Wrapper,
        version: Option<Version>,
        method: &'static str,
        expired: Vec<ExpiredSession>,
    ) -> Result<bool> {
        self.store_with_pending_id(group_id, wrapper, version, method, None, expired)
            .await
    }

    async fn store_with_pending_id(
        &self,
        group_id: &str,
        wrapper: &Wrapper,
        version: Option<Version>,
        method: &'static str,
        issued: Option<Issued>,
        expired: Vec<ExpiredSession>,
    ) -> Result<bool> {
        let _issuing = issued
            .map(|issued| Issuing::begin(&self.first_reads, group_id, issued))
            .transpose()?;
        let before = self.first_reads.lock()?.revision;
        match self
            .storage
            .update_group(group_id, GroupDetail::from(wrapper), version)
            .await
        {
            Ok(version) => {
                for session in expired {
                    session.log_removal(group_id);
                }
                debug!(group_id, ?version, method);
                self.cache(group_id, wrapper.clone(), Some(version), before)?;
                self.wake_waiters(group_id)?;
                Ok(true)
            }

            Err(UpdateError::Outdated { current, version }) => {
                debug!(group_id, ?current, ?version, method);
                COORDINATOR_REQUESTS
                    .add(1, &[KeyValue::new("method", format!("{method}_outdated"))]);

                self.cache(
                    group_id,
                    Wrapper::from_group_detail(*current),
                    Some(version),
                    before,
                )?;

                Ok(false)
            }

            Err(UpdateError::Error(error)) => Err(error.into()),
            Err(UpdateError::SerdeJson(error)) => Err(error.into()),
            Err(UpdateError::MissingEtag) => Err(Error::Message(String::from("missing e-tag"))),
            Err(UpdateError::Uuid(uuid)) => Err(Error::Message(format!("uuid: {uuid}"))),
        }
    }

    /// Waits until this coordinator stores a change to the group, until the group's next
    /// deadline, or for the poll interval, whichever comes first.
    ///
    /// A held request then runs on the group that this coordinator learned within the poll
    /// interval, if it has one, so that the held requests of a group on one broker share a read
    /// of storage instead of each making one, and a change stored here reaches them without a
    /// read. A change by another broker reaches them by the next read, within the poll interval.
    async fn wait_for_change(
        &self,
        changed: impl Future<Output = ()>,
        group_id: &str,
        group: &Wrapper,
    ) -> Result<()> {
        let monotonic_now = tokio::time::Instant::now();
        let until_deadline = self
            .first_reads
            .lock()
            .map(|reads| next_change(group, group_id, &reads, SystemTime::now(), monotonic_now))?
            .map(|deadline| deadline.saturating_duration_since(monotonic_now))
            .unwrap_or(self.config.poll_interval);

        tokio::select! {
            () = changed => {}
            () = sleep(until_deadline.min(self.config.poll_interval)) => {}
        }

        Ok(())
    }

    /// Settles a group using the contacts and deadlines recorded when the coordinator cached it.
    /// If the cached copy is stale, reading it must not overwrite newer ones.
    fn settled(
        &self,
        group: Wrapper,
        group_id: &str,
        now: SystemTime,
    ) -> Result<(Wrapper, Vec<ExpiredSession>)> {
        self.first_reads
            .lock()
            .map(|reads| {
                settle_with_sessions(group, group_id, now, &reads, tokio::time::Instant::now())
            })
            .map_err(Into::into)
    }

    /// Settles a group read directly from storage. Keep its stored contacts and deadlines even if
    /// settling removes a member or a wait, or the next read will restart it.
    fn settle_stored(
        &self,
        group_id: &str,
        detail: GroupDetail,
        now: SystemTime,
        before: u64,
    ) -> Result<Wrapper> {
        let group = Wrapper::from_group_detail(detail);
        let mut reads = self.first_reads.lock()?;
        let monotonic_now = tokio::time::Instant::now();
        _ = reads.observe_since(group_id, &group, now, monotonic_now, before);
        let original = group.join_phase().map(|phase| phase.deadline);
        let (settled, _) = settle_with_sessions(group, group_id, now, &reads, monotonic_now);
        reads
            .deadlines
            .remember_extension(group_id, original, &settled, monotonic_now);
        Ok(settled)
    }

    /// Returns each group's state after session expiry and any deadlines due by now.
    /// A list or describe request leaves the stored group unchanged.
    fn settled_groups(
        &self,
        groups: Vec<NamedGroupDetail>,
        before: u64,
    ) -> Result<Vec<NamedGroupDetail>> {
        let now = SystemTime::now();
        groups
            .into_iter()
            .map(|NamedGroupDetail { name, response }| match response {
                GroupDetailResponse::Found(detail) => {
                    let settled = self.settle_stored(&name, detail, now, before)?;
                    Ok(NamedGroupDetail::found(name, GroupDetail::from(&settled)))
                }
                GroupDetailResponse::ErrorCode(error_code) => {
                    Ok(NamedGroupDetail::error_code(name, error_code))
                }
            })
            .collect()
    }
}

struct ExpiredSession {
    member_id: String,
    generation_id: i32,
    session_timeout: Duration,
    elapsed_since_first_read: Option<Duration>,
    wall_clock_contact_age: Option<Duration>,
}

impl ExpiredSession {
    fn log_removal(self, group_id: &str) {
        let Self {
            member_id,
            generation_id,
            session_timeout,
            elapsed_since_first_read,
            wall_clock_contact_age,
        } = self;
        let reason = if elapsed_since_first_read.is_some() {
            "session_timeout"
        } else {
            "missing_contact"
        };
        info!(
            group_id,
            member_id,
            generation_id,
            reason,
            ?elapsed_since_first_read,
            ?wall_clock_contact_age,
            ?session_timeout,
            "removed member on session expiry"
        );
    }
}

/// The revisions when a storage request began and when it returned. A request can drop a
/// missing timer only if no other request saw it in the meantime.
#[derive(Clone, Copy, Debug)]
struct Observation {
    before: u64,
    revision: u64,
}

#[derive(Debug)]
struct Timer {
    instant: tokio::time::Instant,
    last_observed: u64,
}

impl Observation {
    fn timer(self, instant: tokio::time::Instant) -> Timer {
        Timer {
            instant,
            last_observed: self.revision,
        }
    }

    fn includes(self, timer: &Timer) -> bool {
        timer.last_observed > self.before
    }
}

/// Tracks when each member's session started and when each group wait ends on the
/// coordinator's monotonic clock.
#[derive(Debug)]
struct FirstReads {
    // Storage can return an old snapshot after another request recorded a new timer.
    // Compare revisions per group because a listing can span many independent updates.
    revision: u64,
    last_observed: BTreeMap<String, u64>,
    contacts: Contacts,
    deadlines: Deadlines,
}

impl FirstReads {
    fn new(config: GroupCoordinatorConfig) -> Self {
        Self {
            revision: 0,
            last_observed: BTreeMap::new(),
            contacts: Contacts::default(),
            deadlines: Deadlines::new(config),
        }
    }

    fn unchanged_since(&self, group_id: &str, before: u64) -> bool {
        self.last_observed
            .get(group_id)
            .is_none_or(|revision| *revision <= before)
    }

    /// Returns whether this snapshot can replace the cached group. A concurrent request
    /// can finish first with a newer snapshot.
    fn observe_since(
        &mut self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: tokio::time::Instant,
        before: u64,
    ) -> bool {
        let unchanged = self.unchanged_since(group_id, before);
        self.revision += 1;
        _ = self
            .last_observed
            .insert(group_id.to_owned(), self.revision);
        let observation = Observation {
            before,
            revision: self.revision,
        };
        self.contacts
            .observe(group_id, group, monotonic_now, observation);
        self.deadlines
            .observe(group_id, group, now, monotonic_now, observation);
        unchanged
    }

    /// Forgets what this coordinator has read of `group_id`.
    fn forget(&mut self, group_id: &str) {
        _ = self.last_observed.remove(group_id);
        self.contacts.forget(group_id);
        self.deadlines.forget(group_id);
    }

    fn retain_listed(&mut self, names: &BTreeSet<String>, before: u64) {
        self.last_observed
            .retain(|name, revision| *revision > before || names.contains(name));
        self.contacts
            .retain_groups(|name| self.last_observed.contains_key(name));
        self.deadlines
            .retain_groups(|name| self.last_observed.contains_key(name));
    }
}

/// Expires members at their own session deadlines, unless they are waiting in a join or sync.
/// A session ends at the deadline, as in Kafka's [`TimingWheel`], or immediately if the group
/// has no contact for the member.
/// Expiry precedes group deadlines because ending a join phase restarts sessions.
/// Only a successful write confirms the returned removals.
///
/// Session expiry uses the monotonic clock, as in Kafka's [`SystemTimer`], and so do the group's
/// waits ([`Deadlines`]).
///
/// If this coordinator reads a stored contact for the first time, it counts that read as
/// contact from the member. After a restart, each member gets a full session from that read,
/// as in Kafka's [`onGroupLoaded`] if the stored group still has members.
///
/// [`TimingWheel`]: https://github.com/apache/kafka/blob/3.9.1/server-common/src/main/java/org/apache/kafka/server/util/timer/TimingWheel.java#L149
/// [`SystemTimer`]: https://github.com/apache/kafka/blob/3.9.1/server-common/src/main/java/org/apache/kafka/server/util/timer/SystemTimer.java#L70
/// [`onGroupLoaded`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1214-L1225
fn settle_with_sessions(
    group: Wrapper,
    group_id: &str,
    now: SystemTime,
    reads: &FirstReads,
    monotonic_now: tokio::time::Instant,
) -> (Wrapper, Vec<ExpiredSession>) {
    let generation_id = group.generation_id();
    let expired = group
        .member_ids()
        .into_iter()
        .filter(|member_id| !group.is_parked(member_id))
        .filter_map(|member_id| {
            let deadline =
                reads
                    .contacts
                    .session_deadline(group_id, &group, &member_id, monotonic_now);
            if deadline.is_some_and(|deadline| monotonic_now < deadline) {
                return None;
            }
            let session_timeout = group.session_timeout(&member_id);
            Some(ExpiredSession {
                generation_id,
                session_timeout,
                elapsed_since_first_read: deadline
                    .map(|deadline| monotonic_now.duration_since(deadline - session_timeout)),
                wall_clock_contact_age: group
                    .last_contact(&member_id)
                    .map(|contact| now.duration_since(contact).unwrap_or_default()),
                member_id,
            })
        })
        .collect::<Vec<_>>();
    let passed = reads.deadlines.passed_sync(group_id, monotonic_now);
    let (group, expiry) = group.expire_members(
        now,
        expired.iter().map(|session| session.member_id.as_str()),
        &passed,
    );
    let removed = match expiry {
        ExpireOutcome::Removed => expired,
        _ => Vec::new(),
    };
    let passed = reads.deadlines.passed(group_id, &group, now, monotonic_now);
    let original = group.join_phase().map(|phase| phase.deadline);
    let settled = group.settle(group_id, now, &passed);
    let settled = if let Some(extension) =
        reads
            .deadlines
            .passed_extension(group_id, original, monotonic_now)
    {
        settled.settle(group_id, now, &extension)
    } else {
        settled
    };
    (settled, removed)
}

/// Returns the next session end or the end of the group's next wait, both on the monotonic
/// clock. If a member is waiting in a join or sync, its session cannot expire. `now` gives an
/// unread pending member id its length.
fn next_change(
    group: &Wrapper,
    group_id: &str,
    reads: &FirstReads,
    now: SystemTime,
    monotonic_now: tokio::time::Instant,
) -> Option<tokio::time::Instant> {
    group
        .member_ids()
        .iter()
        .filter(|member_id| !group.is_parked(member_id))
        .map(|member_id| {
            reads
                .contacts
                .session_deadline(group_id, group, member_id, monotonic_now)
                .unwrap_or(monotonic_now)
        })
        .chain(
            reads
                .deadlines
                .next_end(group_id, group, now, monotonic_now),
        )
        .min()
}

#[async_trait]
impl<O> Coordinator for Controller<O>
where
    O: Storage + Clone,
{
    #[instrument(skip(
        self,
        client_id,
        client_host,
        session_timeout_ms,
        rebalance_timeout_ms,
        group_instance_id,
        protocol_type,
        protocols,
        reason
    ))]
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
    ) -> Result<Body> {
        debug!(
            api_version,
            ?client_id,
            ?client_host,
            ?session_timeout_ms,
            min_session_timeout = ?self.config.min_session_timeout,
            max_session_timeout = ?self.config.max_session_timeout,
            ?rebalance_timeout_ms,
            ?group_instance_id,
            ?protocol_type,
            protocols = ?protocols
                .map(|protocols| {
                    protocols
                        .iter()
                        .filter_map(|protocol| {
                            MemberMetadata::try_from(protocol.metadata.clone())
                                .ok()
                                .map(|metadata| (protocol.name.clone(), metadata.to_string()))
                        })
                        .collect::<BTreeMap<_, _>>()
                })
                .unwrap_or_default(),
            ?reason,
        );

        let session_timeout = match SessionTimeout::new(session_timeout_ms, &self.config) {
            Ok(timeout) => timeout,
            Err(error_code) => {
                debug!(session_timeout_ms, "refused the session timeout");
                COORDINATOR_REQUESTS.add(
                    1,
                    &[KeyValue::new("method", "join_invalid_session_timeout")],
                );

                return Ok(response::join_error(member_id, error_code));
            }
        };

        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "join")]);

        let answered: Result<Body> = async {
            let mut held_join: Option<HeldJoin> = None;
            let subscription = self.subscribe(group_id)?;
            let mut max_age = Duration::ZERO;

            loop {
                COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "join_loop")]);

                // The request registers for a wake-up before it reads the group, so that it can't
                // miss a change stored between the read and the wait.
                let changed = subscription.notified();
                tokio::pin!(changed);
                _ = changed.as_mut().enable();

                let (stored, version, source) = self.recent_group(group_id, max_age).await?;
                if source == Source::Cache
                    && let Some(held) = &held_join
                    && !held.can_resume_from(&stored)
                {
                    max_age = Duration::ZERO;
                    continue;
                }

                let start = tokio::time::Instant::now();
                let now = SystemTime::now();
                let (settled, expired) = self.settled(stored.clone(), group_id, now)?;
                let was_without_protocol = settled.protocol_name().is_none();
                let (updated, reply) = if let Some(held) = &held_join {
                    let reply = settled.resume_join(&held.member_id, group_instance_id);
                    (settled, reply)
                } else {
                    let request = JoinRequest {
                        api_version,
                        client_id,
                        client_host,
                        group_id,
                        session_timeout,
                        rebalance_timeout_ms: rebalance_timeout_ms.unwrap_or(session_timeout_ms),
                        member_id,
                        group_instance_id,
                        protocol_type,
                        protocols,
                        reason,
                    };
                    settled.join(now, &request, self.config.initial_rebalance_delay)
                };

                debug!(%updated, ?version, ?reply);

                let issued = match &reply {
                    Reply::Ready(Body::JoinGroupResponse(response))
                        if response.error_code == i16::from(ErrorCode::MemberIdRequired) =>
                    {
                        Some(Issued {
                            member_id: response.member_id.clone(),
                            expires: now + session_timeout.duration(),
                            start,
                            timeout: session_timeout.duration(),
                        })
                    }
                    _ => None,
                };

                if updated != stored
                    && !self
                        .store_with_pending_id(group_id, &updated, version, "join", issued, expired)
                        .await?
                {
                    max_age = self.config.poll_interval;
                    continue;
                }

                // Log the group's fallback timeout only after the store succeeds. If another
                // broker wins the race, its first member sets the fallback.
                if was_without_protocol && updated.protocol_name().is_some() {
                    info!(
                        group_id,
                        session_timeout_ms = updated.session_timeout_ms(),
                        member_id = updated.leader(),
                        client_id = client_id.unwrap_or_default(),
                        client_host = client_host.unwrap_or_default(),
                        group_instance_id = group_instance_id.unwrap_or_default(),
                        "{GROUP_SESSION_TIMEOUT_SET}"
                    );
                }

                match reply {
                    Reply::Ready(body) => return Ok(body),

                    Reply::Held { member_id: held } => {
                        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "join_held")]);

                        if held_join.is_none() {
                            let stored_deadline = updated.join_phase().map(|phase| phase.deadline);
                            let remaining = self.first_reads.lock()?.deadlines.join_remaining(
                                group_id,
                                stored_deadline,
                                tokio::time::Instant::now(),
                            );
                            info!(
                                group_id,
                                member_id = held,
                                waiting_for = ?updated.waiting_for(),
                                ?stored_deadline,
                                join_remaining = ?remaining,
                                "holding the join until the join phase ends"
                            );
                        }
                        let accepted = held_join.get_or_insert_with(|| HeldJoin {
                            member_id: held,
                            generation_id: updated.generation_id(),
                            since: Instant::now(),
                        });

                        if accepted.since.elapsed() > updated.hold_limit(rebalance_timeout_ms) {
                            warn!(
                                group_id,
                                member_id = accepted.member_id,
                                "the join phase didn't end in time"
                            );
                            return Ok(response::join_error(
                                &accepted.member_id,
                                ErrorCode::RebalanceInProgress,
                            ));
                        }

                        self.wait_for_change(changed, group_id, &updated).await?;
                        max_age = self.config.poll_interval;
                    }
                }
            }
        }
        .await;

        answered.or_else(|error| {
            Ok(response::join_error(
                member_id,
                failed_request_error_code("join", group_id, Some(member_id), &error),
            ))
        })
    }

    #[instrument(skip(self, group_instance_id, protocol_type, protocol_name, assignments))]
    async fn sync(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        protocol_type: Option<&str>,
        protocol_name: Option<&str>,
        assignments: Option<&[SyncGroupRequestAssignment]>,
    ) -> Result<Body> {
        debug!(
            ?group_instance_id,
            ?protocol_type,
            ?protocol_name,
            assignments = ?assignments
                .map(|assignments| {
                    assignments
                        .iter()
                        .filter_map(|request| {
                            MemberAssignment::try_from(request.assignment.clone())
                                .ok()
                                .map(|member_assignment| {
                                    (request.member_id.clone(), member_assignment.to_string())
                                })
                        })
                        .collect::<BTreeMap<_, _>>()
                })
                .unwrap_or_default(),
        );

        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "sync")]);

        if let Some(assignments) = assignments
            && !assignments.is_empty()
            && !has_unique_elements(
                assignments
                    .iter()
                    .map(|assignment| assignment.assignment.clone())
                    .filter_map(|assignment| MemberAssignment::try_from(assignment).ok())
                    .map(|ma| ma.assignment)
                    .map(|cpa| cpa.assigned_partitions)
                    .flat_map(|tp| tp.into_iter())
                    .map(|tp| (tp.topic, tp.partitions))
                    .flat_map(|(topic, partitions)| {
                        partitions
                            .into_iter()
                            .map(move |partition| (topic.clone(), partition))
                    }),
            )
        {
            warn!(
                group_id,
                generation_id,
                member_count = assignments.len(),
                non_unique_assignment = assignments
                    .iter()
                    .map(|assignment| (assignment.member_id.clone(), assignment.assignment.clone()))
                    .filter_map(|(member_id, assignment)| {
                        MemberAssignment::try_from(assignment)
                            .ok()
                            .map(|ma| (member_id, ma))
                    })
                    .map(|(member, ma)| format!("{member}: {ma}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }

        let request = SyncRequest {
            group_id,
            generation_id,
            member_id,
            group_instance_id,
            protocol_type,
            protocol_name,
            assignments,
        };

        let answered: Result<Body> = async {
            let subscription = self.subscribe(group_id)?;
            let mut max_age = Duration::ZERO;
            let held_since = Instant::now();

            loop {
                COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "sync_loop")]);

                let changed = subscription.notified();
                tokio::pin!(changed);
                _ = changed.as_mut().enable();

                let (stored, version, _) = self.recent_group(group_id, max_age).await?;
                let now = SystemTime::now();

                let (settled, expired) = self.settled(stored.clone(), group_id, now)?;
                let (updated, reply) = settled.sync(now, &request);

                debug!(group_id, %updated, ?version, ?reply);

                if updated != stored
                    && !self
                        .store_group(group_id, &updated, version, "sync", expired)
                        .await?
                {
                    max_age = self.config.poll_interval;
                    continue;
                }

                match reply {
                    Reply::Ready(body) => return Ok(body),

                    Reply::Held { .. } => {
                        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "sync_held")]);

                        if held_since.elapsed() > updated.hold_limit(None) {
                            warn!(
                                group_id,
                                member_id, "the leader's assignment didn't arrive in time"
                            );
                            return Ok(response::sync_error(ErrorCode::RebalanceInProgress));
                        }

                        self.wait_for_change(changed, group_id, &updated).await?;
                        max_age = self.config.poll_interval;
                    }
                }
            }
        }
        .await;

        answered.or_else(|error| {
            Ok(response::sync_error(failed_request_error_code(
                "sync",
                group_id,
                Some(member_id),
                &error,
            )))
        })
    }

    #[instrument(skip(self, members))]
    async fn leave(
        &self,
        group_id: &str,
        member_id: Option<&str>,
        members: Option<&[MemberIdentity]>,
    ) -> Result<Body> {
        debug!(?members);

        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "leave")]);

        let answered: Result<Body> = async {
            let mut max_age = Duration::MAX;

            loop {
                COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "leave_loop")]);

                let (original, version, source) = self.recent_group(group_id, max_age).await?;
                let now = SystemTime::now();

                let (settled, expired) = self.settled(original.clone(), group_id, now)?;
                let (wrapper, body) = settled.leave(now, group_id, member_id, members);

                if wrapper == original {
                    // An answer that changes nothing needs no write. The cache can be older than
                    // another broker's change, so an answer from the cache is checked on storage.
                    match source {
                        Source::Cache => {
                            max_age = Duration::ZERO;
                            continue;
                        }

                        Source::Storage => return Ok(body),
                    }
                }

                if self
                    .store_group(group_id, &wrapper, version, "leave", expired)
                    .await?
                {
                    return Ok(body);
                }
            }
        }
        .await;

        answered.or_else(|error| {
            Ok(LeaveGroupResponse::default()
                .throttle_time_ms(Some(0))
                .error_code(failed_request_error_code("leave", group_id, member_id, &error).into())
                .members(Some([].into()))
                .into())
        })
    }

    #[instrument(skip(self, offset_commit), fields(group_id = offset_commit.group_id, generation_id = offset_commit.generation_id_or_member_epoch))]
    async fn offset_commit(&self, offset_commit: OffsetCommit<'_>) -> Result<Body> {
        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "offset_commit")]);

        let group_id = offset_commit.group_id;

        let answered: Result<Body> = async {
            loop {
                COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "offset_commit_loop")]);

                // The commit is checked against the group in storage, not the cache: a cached group
                // can be older than another broker's rebalance that removed this member.
                let (original, version) = self.stored_group(group_id).await?;
                let now = SystemTime::now();

                let (settled, expired) = self.settled(original.clone(), group_id, now)?;
                let (wrapper, error_code) = settled.check_offset_commit(now, &offset_commit);

                // The coordinator stores the group before the offsets, and stores the offsets only
                // if the group's conditional write lands. A lost write means that another broker
                // changed the group after this read, and may have removed the member, so the commit
                // is checked again. A member's accepted commit refreshes its contact, so it always
                // writes the group. A check that changes nothing needs no write, unless storage
                // holds no group yet.
                let is_unchanged = wrapper == original && version.is_some();

                if !is_unchanged
                    && !self
                        .store_group(group_id, &wrapper, version, "offset_commit", expired)
                        .await?
                {
                    continue;
                }

                return Ok(match error_code {
                    Some(error_code) => response::offset_commit(&offset_commit, error_code),

                    None => {
                        self.store_group_offsets(wrapper.generation_id(), &offset_commit)
                            .await?
                    }
                });
            }
        }
        .await;

        answered.or_else(|error| {
            Ok(response::offset_commit(
                &offset_commit,
                failed_request_error_code(
                    "offset_commit",
                    group_id,
                    offset_commit.member_id,
                    &error,
                ),
            ))
        })
    }

    #[instrument(skip(self))]
    async fn txn_offset_commit_fence(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Result<Option<ErrorCode>> {
        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "txn_offset_commit_fence")]);

        let detail = OffsetCommit {
            group_id,
            generation_id_or_member_epoch: Some(generation_id),
            member_id: Some(member_id),
            group_instance_id,
            retention_time_ms: None,
            topics: None,
            is_transactional: true,
        };

        loop {
            // As `offset_commit` does: against the group in storage. The offsets are not stored
            // here, so a lost write only means the fence is checked again.
            let (original, version) = self.stored_group(group_id).await?;
            let now = SystemTime::now();

            let (settled, expired) = self.settled(original.clone(), group_id, now)?;
            let (wrapper, error_code) = settled.check_offset_commit(now, &detail);

            let is_unchanged = wrapper == original && version.is_some();

            if is_unchanged
                || self
                    .store_group(
                        group_id,
                        &wrapper,
                        version,
                        "txn_offset_commit_fence",
                        expired,
                    )
                    .await?
            {
                return Ok(error_code);
            }
        }
    }

    #[instrument(skip_all)]
    async fn offset_fetch(
        &self,
        group_id: Option<&str>,
        topics: Option<&[OffsetFetchRequestTopic]>,
        groups: Option<&[OffsetFetchRequestGroup]>,
        require_stable: Option<bool>,
    ) -> Result<Body> {
        debug!(?group_id, ?topics, ?groups, ?require_stable);

        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "offset_fetch")]);

        Ok(self
            .read_group_offsets(group_id, topics, groups, require_stable)
            .await
            .unwrap_or_else(|error| {
                warn!(group_id, ?topics, ?error);
                offset_fetch_error_response(topics, groups, group_error_code(&error))
            }))
    }

    #[instrument(skip(self, group_instance_id))]
    async fn heartbeat(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Result<Body> {
        debug!(?group_id, ?generation_id, ?member_id, ?group_instance_id);
        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "heartbeat")]);

        let answered: Result<Body> = async {
            let mut max_age = Duration::MAX;

            loop {
                COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "heartbeat_loop")]);

                let (original, version, source) = self.recent_group(group_id, max_age).await?;
                let now = SystemTime::now();

                let (settled, expired) = self.settled(original.clone(), group_id, now)?;
                let (wrapper, body) =
                    settled.heartbeat(now, group_id, generation_id, member_id, group_instance_id);

                if wrapper == original {
                    // An answer that changes nothing needs no write. The cache can be older than
                    // another broker's change, so an answer from the cache is checked on storage.
                    match source {
                        Source::Cache => {
                            max_age = Duration::ZERO;
                            continue;
                        }

                        Source::Storage => return Ok(body),
                    }
                }

                if self
                    .store_group(group_id, &wrapper, version, "heartbeat", expired)
                    .await?
                {
                    return Ok(body);
                }
            }
        }
        .await;

        answered.or_else(|error| {
            Ok(response::heartbeat(failed_request_error_code(
                "heartbeat",
                group_id,
                Some(member_id),
                &error,
            )))
        })
    }

    /// Deletes every named group that has no members, and refuses each other
    /// group with `NON_EMPTY_GROUP`.
    ///
    /// The decision comes from storage, not from this broker's cache, because
    /// another broker that shares the storage can hold the group's members.
    /// This broker forgets its cached state for each group that it deletes.
    /// A known race remains: a concurrent request for the same group can
    /// write the group's detail again after the delete, because the
    /// `Storage` delete does not check the version of the group's detail.
    #[instrument(skip(self))]
    async fn delete_groups(&self, group_ids: &[String]) -> Result<Body> {
        debug!(?group_ids);
        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "delete_groups")]);

        // Kafka processes each distinct group id once, and answers it once:
        // [KafkaApis.scala#L1891].
        //
        // [KafkaApis.scala#L1891]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L1891
        let mut seen = HashSet::with_capacity(group_ids.len());
        let group_ids = group_ids
            .iter()
            .filter(|group_id| seen.insert(group_id.as_str()))
            .cloned()
            .collect::<Vec<_>>();

        let mut results = Vec::with_capacity(group_ids.len());

        let decided: Result<()> = async {
            let before = self.first_reads.lock()?.revision;
            let mut described = self
                .storage
                .describe_groups(Some(&group_ids), false)
                .await?
                .into_iter()
                .map(|named| (named.name, named.response))
                .collect::<BTreeMap<_, _>>();

            let now = SystemTime::now();
            let mut deletable = Vec::with_capacity(group_ids.len());

            for group_id in group_ids.iter().cloned() {
                let refusal = match described.remove(&group_id) {
                    Some(GroupDetailResponse::Found(detail)) => {
                        let wrapper = self.settle_stored(&group_id, detail, now, before)?;
                        (!wrapper.member_ids().is_empty()).then_some(ErrorCode::NonEmptyGroup)
                    }

                    // `Storage::delete_groups` answers for a group that does not
                    // exist and for an invalid group id.
                    Some(GroupDetailResponse::ErrorCode(
                        ErrorCode::GroupIdNotFound | ErrorCode::InvalidGroupId,
                    )) => None,

                    // The coordinator keeps a group whose state it cannot read,
                    // because an unread group can still have members.
                    Some(GroupDetailResponse::ErrorCode(error_code)) => {
                        warn!(
                            group_id,
                            ?error_code,
                            "describe groups failed, not deleting"
                        );
                        Some(error_code)
                    }

                    None => {
                        warn!(group_id, "describe groups omitted group, not deleting");
                        Some(ErrorCode::UnknownServerError)
                    }
                };

                match refusal {
                    None => deletable.push(group_id),
                    Some(error_code) => results.push(
                        DeletableGroupResult::default()
                            .group_id(group_id)
                            .error_code(error_code.into()),
                    ),
                }
            }

            if !deletable.is_empty() {
                let before = self.first_reads.lock()?.revision;
                let deleted = self.storage.delete_groups(Some(&deletable)).await?;

                let forgotten =
                    self.wrappers
                        .lock()
                        .map_err(Error::from)
                        .and_then(|mut wrappers| {
                            let mut reads = self.first_reads.lock()?;

                            for result in &deleted {
                                if result.error_code == i16::from(ErrorCode::None)
                                    && reads.unchanged_since(&result.group_id, before)
                                {
                                    _ = wrappers.remove(&result.group_id);
                                    reads.forget(&result.group_id);
                                }
                            }

                            Ok(())
                        });

                // The response reports each deleted group as deleted, also when this broker
                // fails to forget its cached state of the group.
                results.extend(deleted);
                forgotten?;
            }

            Ok(())
        }
        .await;

        // A failure answers each group that the request had not decided with the failure's
        // code, and keeps the answer of each group that it had decided.
        if let Err(error) = decided {
            let undecided = group_ids
                .into_iter()
                .filter(|group_id| !results.iter().any(|result| result.group_id == *group_id))
                .collect::<Vec<_>>();

            let error_code =
                failed_request_error_code("delete_groups", &undecided.join(","), None, &error);

            results.extend(undecided.into_iter().map(|group_id| {
                DeletableGroupResult::default()
                    .group_id(group_id)
                    .error_code(error_code.into())
            }));
        }

        Ok(Body::DeleteGroupsResponse(
            DeleteGroupsResponse::default()
                .throttle_time_ms(0)
                .results(Some(results)),
        ))
    }

    /// Lists each group with its state at the current time, after the changes that the passing
    /// of time makes, as Kafka's timers would have made them.
    #[instrument(skip(self))]
    async fn list_groups(&self, states_filter: Option<&[String]>) -> Result<Body> {
        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "list_groups")]);

        let before = self.first_reads.lock()?.revision;
        let listed = match self.storage.list_groups().await {
            Ok(groups) => {
                let names = groups
                    .iter()
                    .map(|group| group.name.clone())
                    .collect::<BTreeSet<_>>();

                self.first_reads
                    .lock()
                    .map(|mut reads| reads.retain_listed(&names, before))?;

                Ok(self.settled_groups(groups, before)?)
            }

            Err(error) => Err(error),
        };

        Ok(Body::ListGroupsResponse(list_groups_response(
            listed,
            states_filter,
        )))
    }

    /// Describes each group as it is at the current time, after the changes that the passing of
    /// time makes, as Kafka's timers would have made them.
    #[instrument(skip(self))]
    async fn describe_groups(
        &self,
        group_ids: Option<&[String]>,
        include_authorized_operations: bool,
    ) -> Result<Body> {
        COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", "describe_groups")]);

        let before = self.first_reads.lock()?.revision;
        let described = match self
            .storage
            .describe_groups(group_ids, include_authorized_operations)
            .await
        {
            Ok(groups) => Ok(self.settled_groups(groups, before)?),
            Err(error) => Err(error),
        };

        Ok(Body::DescribeGroupsResponse(describe_groups_response(
            described,
            group_ids,
            include_authorized_operations,
        )))
    }
}

impl<O> Controller<O>
where
    O: Storage + Clone,
{
    /// Returns the partitions that an `OffsetFetch` with `require_stable` answers with
    /// `UNSTABLE_OFFSET_COMMIT`: those for which an open transaction holds an offset of the
    /// group. Without `require_stable`, storage is not read and no partition is unstable.
    ///
    /// The caller reads the unstable partitions before the committed offsets. A transaction
    /// that ends between the two reads is then answered as unstable, which the client
    /// retries, and not as the offset from before its end. PostgreSQL, SQLite and Turso
    /// commit a transaction's offsets and drop its pending ones in one database
    /// transaction. DynoStore does not yet: its `txn_end` clears the pending offsets before
    /// it writes the committed ones, so a read in between gets the earlier offset as stable.
    async fn unstable_offsets(
        &self,
        group_id: Option<&str>,
        require_stable: Option<bool>,
    ) -> nisshi_storage::Result<BTreeSet<Topition>> {
        match (group_id, require_stable) {
            (Some(group_id), Some(true)) => self.storage.pending_txn_offsets(group_id).await,
            _ => Ok(BTreeSet::new()),
        }
    }

    /// Reads the offsets of `group_id` that `OffsetFetch` answers: those of
    /// `topitions`, or every offset that the group has committed when
    /// `topitions` is `None`, as Kafka does for a request whose `topics` is
    /// null. A returned partition is unstable if [`Self::unstable_offsets`]
    /// includes it.
    async fn read_offsets(
        &self,
        group_id: Option<&str>,
        topitions: Option<&[Topition]>,
        require_stable: Option<bool>,
    ) -> nisshi_storage::Result<BTreeMap<Topition, (CommittedOffset, ErrorCode)>> {
        let unstable = self.unstable_offsets(group_id, require_stable).await?;

        match (group_id, topitions) {
            (_, Some(topitions)) => {
                self.storage
                    .offset_fetch(group_id, topitions, require_stable)
                    .await
            }
            (Some(group_id), None) => self.storage.committed_offset_topitions(group_id).await,
            (None, None) => Ok(BTreeMap::new()),
        }
        .map(|offsets| fetched_offsets(offsets, &unstable))
    }

    async fn read_group_offsets(
        &self,
        group_id: Option<&str>,
        topics: Option<&[OffsetFetchRequestTopic]>,
        groups: Option<&[OffsetFetchRequestGroup]>,
        require_stable: Option<bool>,
    ) -> Result<Body> {
        debug!(?group_id, ?topics, ?groups, ?require_stable);

        // Versions 0 to 7 name the group at the top level, and from version 2 a
        // null `topics` asks for every committed offset of the group. Version 8
        // and later leave both out and name each group in `groups`.
        let topics = if group_id.is_some() || topics.is_some() {
            let topics: Option<Vec<Topition>> = topics.map(|topics| {
                topics
                    .iter()
                    .flat_map(|topic| {
                        topic
                            .partition_indexes
                            .as_ref()
                            .map(|partition_indexes| {
                                partition_indexes
                                    .iter()
                                    .map(|partition_index| {
                                        Topition::new(topic.name.clone(), *partition_index)
                                    })
                                    .collect::<Vec<_>>()
                            })
                            .unwrap_or_default()
                    })
                    .collect()
            });

            let offsets = self
                .read_offsets(group_id, topics.as_deref(), require_stable)
                .await?;
            let partitions =
                partitions_by_topic(offsets, |partition_index, (committed, error_code)| {
                    OffsetFetchResponsePartition::default()
                        .partition_index(partition_index)
                        .committed_offset(committed.offset)
                        .committed_leader_epoch(Some(fetched_leader_epoch(&committed)))
                        .metadata(Some(fetched_metadata(&committed)))
                        .error_code(error_code.into())
                });
            Some(
                partitions
                    .into_iter()
                    .map(|(name, partitions)| {
                        OffsetFetchResponseTopic::default()
                            .name(name)
                            .partitions(Some(partitions))
                    })
                    .collect(),
            )
        } else {
            None
        };

        let groups = if let Some(groups) = groups {
            // Mapping borrowed groups would make the request future fail its `Send` bound.
            Some(
                stream::iter(0..groups.len())
                    .map(|index| self.offset_fetch_group_response(&groups[index], require_stable))
                    .buffered(OFFSET_FETCH_GROUP_CONCURRENCY)
                    .collect()
                    .await,
            )
        } else {
            None
        };

        Ok(OffsetFetchResponse::default()
            .throttle_time_ms(Some(0))
            .topics(topics)
            .error_code(Some(ErrorCode::None.into()))
            .groups(groups)
            .into())
    }

    async fn offset_fetch_group_response(
        &self,
        group: &OffsetFetchRequestGroup,
        require_stable: Option<bool>,
    ) -> OffsetFetchResponseGroup {
        debug!(?group);

        let topics = group.topics.as_ref().map(|topics| {
            topics
                .iter()
                .flat_map(|topic| {
                    topic
                        .partition_indexes
                        .iter()
                        .flatten()
                        .map(|index| Topition::new(&topic.name, *index))
                })
                .collect::<Vec<_>>()
        });
        let offsets = self
            .read_offsets(
                Some(group.group_id.as_str()),
                topics.as_deref(),
                require_stable,
            )
            .await;

        let response = OffsetFetchResponseGroup::default().group_id(group.group_id.clone());
        match offsets {
            Ok(offsets) => {
                debug!(?offsets);
                let partitions =
                    partitions_by_topic(offsets, |partition_index, (committed, error_code)| {
                        OffsetFetchResponsePartitions::default()
                            .partition_index(partition_index)
                            .committed_offset(committed.offset)
                            .committed_leader_epoch(fetched_leader_epoch(&committed))
                            .metadata(Some(fetched_metadata(&committed)))
                            .error_code(error_code.into())
                    });
                let topics = partitions
                    .into_iter()
                    .map(|(name, partitions)| {
                        OffsetFetchResponseTopics::default()
                            .name(name)
                            .partitions(Some(partitions))
                    })
                    .collect();
                response
                    .topics(Some(topics))
                    .error_code(ErrorCode::None.into())
            }
            Err(error) => {
                error!(?error, ?group);
                response
                    .topics(Some(vec![]))
                    .error_code(group_error_code(&error.into()).into())
            }
        }
    }

    /// Stores the offsets of `detail`, a commit that [`Group::check_offset_commit`] accepted for
    /// the group at `stored_generation_id`, and returns the response.
    async fn store_group_offsets(
        &self,
        stored_generation_id: i32,
        detail: &OffsetCommit<'_>,
    ) -> Result<Body> {
        let retention_time_ms = detail.retention_time_ms.map_or(Ok(None), |ms| {
            u64::try_from(ms)
                .map(Duration::from_millis)
                .map_err(Error::from)
                .map(Some)
        })?;

        if let Some(topics) = detail.topics {
            let mut offsets = vec![];
            let mut too_large = vec![];

            for topic in topics {
                if let Some(ref partitions) = topic.partitions {
                    for partition in partitions {
                        let topition = Topition::new(topic.name.clone(), partition.partition_index);

                        if offset_metadata::is_too_large(partition.committed_metadata.as_deref()) {
                            too_large.push((topition, ErrorCode::OffsetMetadataTooLarge));
                            continue;
                        }

                        let offset = OffsetCommitRequest::try_from(partition)?;

                        offsets.push((topition, offset));
                    }
                }
            }

            // The stored group's generation, not the request's: a generation -1 commit to an
            // empty group is accepted at any generation, and an engine compares the generation
            // with the group that it holds.
            self.storage
                .offset_commit_in_generation(
                    detail.group_id,
                    stored_generation_id,
                    retention_time_ms,
                    offsets.deref(),
                )
                .await
                .map(|committed| {
                    let partitions = partitions_by_topic(
                        committed.into_iter().chain(too_large),
                        |partition_index, error_code| {
                            OffsetCommitResponsePartition::default()
                                .partition_index(partition_index)
                                .error_code(error_code.into())
                        },
                    );
                    let topics = partitions
                        .into_iter()
                        .map(|(name, partitions)| {
                            OffsetCommitResponseTopic::default()
                                .name(name)
                                .partitions(Some(partitions))
                        })
                        .collect();

                    OffsetCommitResponse::default()
                        .throttle_time_ms(Some(0))
                        .topics(Some(topics))
                        .into()
                })
                .map_err(Into::into)
        } else {
            Ok(OffsetCommitResponse::default()
                .throttle_time_ms(Some(0))
                .topics(detail.topics.map(|topics| {
                    topics
                        .as_ref()
                        .iter()
                        .map(|topic| {
                            OffsetCommitResponseTopic::default()
                                .name(topic.name.clone())
                                .partitions(topic.partitions.as_ref().map(|partitions| {
                                    partitions
                                        .iter()
                                        .map(|partition| {
                                            OffsetCommitResponsePartition::default()
                                                .partition_index(partition.partition_index)
                                                .error_code(ErrorCode::UnknownMemberId.into())
                                        })
                                        .collect()
                                }))
                        })
                        .collect()
                }))
                .into())
        }
    }
}

fn has_unique_elements<T>(iter: T) -> bool
where
    T: IntoIterator,
    T::Item: Eq + Hash,
{
    let mut uniq = HashSet::new();
    iter.into_iter().all(|x| uniq.insert(x))
}

/// Sorts topics by name and keeps the input order of the partitions within each topic.
fn partitions_by_topic<T, P>(
    offsets: impl IntoIterator<Item = (Topition, T)>,
    partition_response: impl Fn(i32, T) -> P,
) -> BTreeMap<String, Vec<P>> {
    let mut topics = BTreeMap::<String, Vec<P>>::new();
    for (topition, offset) in offsets {
        topics
            .entry(topition.topic)
            .or_default()
            .push(partition_response(topition.partition, offset));
    }
    topics
}

/// Returns the leader epoch that `OffsetFetch` answers for a committed offset: the
/// committed epoch, or -1 when the commit did not give one, as Kafka does
/// ([`OffsetMetadataManager.fetchOffsets`]).
///
/// [`OffsetMetadataManager.fetchOffsets`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java#L775-L780
fn fetched_leader_epoch(committed: &CommittedOffset) -> i32 {
    committed.leader_epoch.unwrap_or(-1)
}

/// Returns the metadata that `OffsetFetch` answers for a committed offset: the
/// committed metadata, or `""` when the commit did not give any.
///
/// Kafka never answers a null metadata. It stores a null commit metadata as `""`
/// ([`OffsetAndMetadata.fromRequest`]), and it answers `""` for a partition without a
/// committed offset ([`OffsetMetadataManager.fetchOffsets`]).
///
/// [`OffsetAndMetadata.fromRequest`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetAndMetadata.java#L159-L171
/// [`OffsetMetadataManager.fetchOffsets`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java#L769-L774
fn fetched_metadata(committed: &CommittedOffset) -> String {
    committed.metadata.clone().unwrap_or_default()
}

/// Pairs each committed offset with the error code that `OffsetFetch` answers for its
/// partition.
///
/// Kafka answers a partition in `unstable` with `UNSTABLE_OFFSET_COMMIT`, offset -1, leader
/// epoch -1 and metadata `""`, in place of its committed offset ([`GroupMetadataManager.getOffsets`],
/// [`OffsetMetadataManager.fetchOffsets`], [`OffsetMetadataManager.fetchAllOffsets`]). A
/// request for every committed offset of the group lists only the partitions with a committed
/// offset, so a partition that only an open transaction has an offset for is not listed.
///
/// [`GroupMetadataManager.getOffsets`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L526-L531
/// [`OffsetMetadataManager.fetchOffsets`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java#L762-L768
/// [`OffsetMetadataManager.fetchAllOffsets`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java#L829-L835
fn fetched_offsets(
    offsets: BTreeMap<Topition, CommittedOffset>,
    unstable: &BTreeSet<Topition>,
) -> BTreeMap<Topition, (CommittedOffset, ErrorCode)> {
    offsets
        .into_iter()
        .map(|(topition, committed)| {
            let fetched = if unstable.contains(&topition) {
                (
                    CommittedOffset::uncommitted(),
                    ErrorCode::UnstableOffsetCommit,
                )
            } else {
                (committed, ErrorCode::None)
            };

            (topition, fetched)
        })
        .collect()
}

/// Returns the error code that a group request answers when it fails with
/// `error`.
///
/// A storage error answers [`nisshi_storage::Error::error_code`]: the code it
/// carries, `COORDINATOR_NOT_AVAILABLE` if a retry may succeed, which Kafka
/// clients [retry], and `UNKNOWN_SERVER_ERROR` otherwise, such as for a
/// committed offset that can't be decoded. A client that gets
/// `COORDINATOR_NOT_AVAILABLE` for a permanent failure keeps retrying until its
/// API timeout, and then reports a `TimeoutException` instead of the error.
/// Any other broker error carries a code or is not one that a retry fixes.
///
/// Kafka's group coordinator answers `NOT_COORDINATOR` when the log that holds
/// the group fails with `KAFKA_STORAGE_ERROR`, and `COORDINATOR_NOT_AVAILABLE`
/// when a write to it times out ([`handleOperationException`]). Nisshi answers
/// `COORDINATOR_NOT_AVAILABLE` for both. `NOT_COORDINATOR` tells a client that
/// another broker coordinates the group, and Nisshi's `FindCoordinator` answers
/// this broker for every group. The Java consumer handles the two codes alike:
/// it looks up the coordinator again and retries the `JoinGroup` ([join]),
/// `SyncGroup` ([sync]), `Heartbeat` ([heartbeat]) or `OffsetCommit`
/// ([commit]).
///
/// [retry]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1460-L1464
/// [`handleOperationException`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java#L1139-L1178
/// [join]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L690-L696
/// [sync]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L886-L891
/// [heartbeat]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1245-L1250
/// [commit]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1350-L1355
fn group_error_code(error: &Error) -> ErrorCode {
    match error {
        Error::Storage(error) => error.error_code(ErrorCode::CoordinatorNotAvailable),
        Error::Api(error_code) => *error_code,
        _ => ErrorCode::UnknownServerError,
    }
}

/// When each group request last logged a `warn` line for a failure that a retry
/// may clear.
static GROUP_REQUEST_FAILURE_WARNS: WarnLimit<&str> = WarnLimit::new(STORAGE_FAILURE_WARN_INTERVAL);

/// Returns the error code that the group request `method` for `group_id` answers
/// when it fails with `error`, counts the failure as `<method>_failed` in
/// `nisshi_group_coordinator_requests`, and logs it with the group id and the
/// member id.
///
/// The coordinator answers the code in the request's response instead of
/// returning `error`, because the broker closes the connection of a request
/// that returns an error. Kafka's group coordinator answers every failure with
/// a code and keeps the connection open ([`handleOperationException`]).
///
/// A failure that a retry may clear logs at `warn` at most once in each
/// [`STORAGE_FAILURE_WARN_INTERVAL`] for each request, and at debug after that,
/// because a client retries the request as often as it likes. Any other failure
/// answers `UNKNOWN_SERVER_ERROR`, which a client reports at once, so it logs
/// at `error` each time, as Kafka does.
///
/// [`handleOperationException`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupCoordinatorService.java#L1139-L1178
fn failed_request_error_code(
    method: &'static str,
    group_id: &str,
    member_id: Option<&str>,
    error: &Error,
) -> ErrorCode {
    let error_code = group_error_code(error);

    COORDINATOR_REQUESTS.add(1, &[KeyValue::new("method", format!("{method}_failed"))]);

    if error_code == ErrorCode::UnknownServerError {
        error!(
            method,
            group_id,
            member_id,
            ?error,
            "the group request failed"
        );
    } else if GROUP_REQUEST_FAILURE_WARNS.warns_now(method) {
        warn!(
            method,
            group_id,
            member_id,
            ?error,
            ?error_code,
            "the group request failed"
        );
    } else {
        debug!(
            method,
            group_id,
            member_id,
            ?error,
            ?error_code,
            "the group request failed"
        );
    }

    error_code
}

/// Returns an `OffsetFetch` response that reports `error_code` for every
/// requested partition and group.
///
/// Each version reads the error from a different field: version 0 and 1 from
/// each partition, versions 2 to 7 from the top level, and version 8 onward
/// from each group. The response sets all of them, and the encoder writes only
/// the fields of the negotiated version.
fn offset_fetch_error_response(
    topics: Option<&[OffsetFetchRequestTopic]>,
    groups: Option<&[OffsetFetchRequestGroup]>,
    error_code: ErrorCode,
) -> Body {
    OffsetFetchResponse::default()
        .throttle_time_ms(Some(0))
        .topics(topics.map(|topics| {
            topics
                .iter()
                .map(|topic| {
                    OffsetFetchResponseTopic::default()
                        .name(topic.name.clone())
                        .partitions(Some(
                            topic
                                .partition_indexes
                                .as_deref()
                                .unwrap_or_default()
                                .iter()
                                .map(|partition_index| {
                                    OffsetFetchResponsePartition::default()
                                        .partition_index(*partition_index)
                                        .committed_offset(-1)
                                        .committed_leader_epoch(Some(-1))
                                        .metadata(Some("".into()))
                                        .error_code(error_code.into())
                                })
                                .collect(),
                        ))
                })
                .collect()
        }))
        .error_code(Some(error_code.into()))
        .groups(groups.map(|groups| {
            groups
                .iter()
                .map(|group| {
                    OffsetFetchResponseGroup::default()
                        .group_id(group.group_id.clone())
                        .topics(Some([].into()))
                        .error_code(error_code.into())
                })
                .collect()
        }))
        .into()
}

#[cfg(test)]
mod tests {
    use super::*;

    mod deadline_clock;
    mod group;
    mod join;
    pub(super) mod join_group;
    mod join_session_timeout;
    mod member_session_timeout;
    mod next_change;
    mod session_clock;
    mod session_expiry;
    mod session_timeout;

    fn observe(
        reads: &mut FirstReads,
        group: &Wrapper,
        wall: SystemTime,
        monotonic: tokio::time::Instant,
    ) {
        assert!(reads.observe_since(join_group::GROUP, group, wall, monotonic, reads.revision));
    }

    #[test]
    fn partitions_by_topic_sorts_topics_and_keeps_partition_order() {
        let offsets = [
            (Topition::new("b", 2), ErrorCode::None),
            (Topition::new("a", 3), ErrorCode::None),
            (Topition::new("b", 1), ErrorCode::OffsetMetadataTooLarge),
        ];
        let topics = partitions_by_topic(offsets, |index, error| (index, error));

        assert_eq!(
            vec![
                ("a".to_owned(), vec![(3, ErrorCode::None)]),
                (
                    "b".to_owned(),
                    vec![(2, ErrorCode::None), (1, ErrorCode::OffsetMetadataTooLarge)]
                ),
            ],
            topics.into_iter().collect::<Vec<_>>()
        );
    }

    use nisshi_sans_io::{consumer::CONSUMER, join_group_response::JoinGroupResponse};
    use nisshi_storage::{ArcDynStorage, StorageContainer};
    use pretty_assertions::assert_eq;
    use tracing::subscriber::DefaultGuard;
    use url::Url;

    #[cfg(miri)]
    fn init_tracing() -> Result<()> {
        Ok(())
    }

    #[cfg(not(miri))]
    fn init_tracing() -> Result<DefaultGuard> {
        use std::{fs::File, sync::Arc, thread};

        use tracing::Level;
        use tracing_subscriber::fmt::format::FmtSpan;

        Ok(tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_level(true)
                .with_line_number(true)
                .with_thread_names(false)
                .with_max_level(Level::DEBUG)
                .with_span_events(FmtSpan::ACTIVE)
                .with_writer(
                    thread::current()
                        .name()
                        .ok_or(Error::Message(String::from("unnamed thread")))
                        .and_then(|name| {
                            File::create(format!("../logs/{}/{name}.log", env!("CARGO_PKG_NAME")))
                                .map_err(Into::into)
                        })
                        .map(Arc::new)?,
                )
                .finish(),
        ))
    }

    async fn storage(cluster: &str, node: i32) -> Result<ArcDynStorage> {
        let mut builder = StorageContainer::builder();
        builder.with_factory(Arc::new(nisshi_storage_dynostore::MemoryEngineFactory));

        builder
            .cluster_id(cluster)
            .node_id(node)
            .advertised_listener(Url::parse("tcp://127.0.0.1:9092/")?)
            .schema_registry(None)
            .storage(Url::parse("memory://")?)
            .build()
            .await
            .map_err(Into::into)
    }

    #[tokio::test]
    async fn join_fresh_group_with_empty_protocols_is_inconsistent_group_protocol() -> Result<()> {
        let _guard = init_tracing()?;

        let session_timeout_ms = 45_000;
        let rebalance_timeout_ms = Some(300_000);
        let group_instance_id = None;
        let reason = None;

        let cluster = "abc";
        let node = 12321;

        const CLIENT_ID: &str = "console-consumer";
        const GROUP_ID: &str = "test-consumer-group-empty-protocols";

        let s = Controller::with_storage(storage(cluster, node).await?)?;

        // A fresh group (never joined before) receiving a JoinGroupRequest whose
        // `protocols` array is present but empty must not panic indexing `protocols[0]`;
        // it should be rejected the same way the already-negotiated-group path rejects
        // an unmatched/absent protocol: InconsistentGroupProtocol.
        assert_eq!(
            Body::from(
                JoinGroupResponse::default()
                    .throttle_time_ms(Some(0))
                    .error_code(ErrorCode::InconsistentGroupProtocol.into())
                    .generation_id(-1)
                    .protocol_type(None)
                    .protocol_name(Some("".into()))
                    .leader("".into())
                    .skip_assignment(Some(false))
                    .member_id("".into())
                    .members(Some([].into()))
            ),
            s.join(
                9,
                Some(CLIENT_ID),
                None,
                GROUP_ID,
                session_timeout_ms,
                rebalance_timeout_ms,
                "",
                group_instance_id,
                CONSUMER,
                Some(&[]),
                reason,
            )
            .await?
        );

        Ok(())
    }
}

#[cfg(test)]
mod cache_tests;
