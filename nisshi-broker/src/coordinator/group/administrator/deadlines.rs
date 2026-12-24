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

//! The end of each group wait on this coordinator's monotonic clock.

use std::{collections::BTreeMap, sync::Mutex, time::SystemTime};

use nisshi_coordinator::{Deadline, GroupCoordinatorConfig, PassedDeadlines};
use tokio::time::{Duration, Instant};

use super::{FirstReads, Observation, Timer, Wrapper};

type Wait = (Deadline, SystemTime);
type Timers = BTreeMap<Wait, Timer>;

#[derive(Debug)]
struct Extension {
    extended: SystemTime,
    end: Instant,
}

/// The issuing broker starts the session before it saves the id. A wall clock change during
/// the write must leave that timer alone.
#[derive(Debug)]
pub(super) struct Issued {
    pub(super) member_id: String,
    pub(super) expires: SystemTime,
    pub(super) start: Instant,
    pub(super) timeout: Duration,
}

/// Keeps the session timer until the write finishes or the caller cancels it.
/// Another request can read the id before the write returns. Keep the timer separate
/// because an earlier snapshot can still omit the id.
pub(super) struct Issuing<'a> {
    reads: &'a Mutex<FirstReads>,
    group_id: &'a str,
    wait: Wait,
}

impl<'a> Issuing<'a> {
    pub(super) fn begin(
        reads: &'a Mutex<FirstReads>,
        group_id: &'a str,
        issued: Issued,
    ) -> crate::Result<Self> {
        let wait = (Deadline::PendingMember(issued.member_id), issued.expires);
        _ = reads
            .lock()?
            .deadlines
            .issuing
            .entry(group_id.to_owned())
            .or_default()
            .insert(wait.clone(), issued.start + issued.timeout);
        Ok(Self {
            reads,
            group_id,
            wait,
        })
    }
}

impl Drop for Issuing<'_> {
    fn drop(&mut self) {
        if let Ok(mut reads) = self.reads.lock()
            && let Some(timers) = reads.deadlines.issuing.get_mut(self.group_id)
        {
            _ = timers.remove(&self.wait);
            if timers.is_empty() {
                _ = reads.deadlines.issuing.remove(self.group_id);
            }
        }
    }
}

/// Each broker times waits on its monotonic clock, as Kafka 3.9.1 does with [`SystemTimer`].
/// Kafka discards waits when another broker takes over a group ([`onGroupLoaded`]). Nisshi
/// stores the waits so that any broker can continue the rebalance.
///
/// Each broker grants a full join or sync wait when it first reads its stored timestamp.
/// Repeated handoffs can extend a phase indefinitely. [`Wrapper::hold_limit`] bounds each
/// held request. A broker that learns a pending id from storage uses the remaining time on
/// its wall clock once, capped at `max_session_timeout`. The id can expire immediately.
///
/// [`SystemTimer`]: https://github.com/apache/kafka/blob/3.9.1/server-common/src/main/java/org/apache/kafka/server/util/timer/SystemTimer.java#L70
/// [`onGroupLoaded`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1214-L1225
#[derive(Debug)]
pub(super) struct Deadlines {
    config: GroupCoordinatorConfig,
    groups: BTreeMap<String, Timers>,
    issuing: BTreeMap<String, BTreeMap<Wait, Instant>>,
    /// A read-only request can extend the initial delay while storage still holds the first
    /// delay. Keep both timers until storage changes the phase.
    extensions: BTreeMap<String, BTreeMap<SystemTime, Extension>>,
}

impl Deadlines {
    pub(super) fn new(config: GroupCoordinatorConfig) -> Self {
        Self {
            config,
            groups: BTreeMap::new(),
            issuing: BTreeMap::new(),
            extensions: BTreeMap::new(),
        }
    }

    fn end(&self, group_id: &str, wait: &Wait, length: Duration, now: Instant) -> Instant {
        self.issuing
            .get(group_id)
            .and_then(|timers| timers.get(wait))
            .copied()
            .or_else(|| {
                self.groups
                    .get(group_id)?
                    .get(wait)
                    .map(|timer| timer.instant)
            })
            .or_else(|| {
                let (Deadline::Join, at) = wait else {
                    return None;
                };
                self.extensions
                    .get(group_id)?
                    .values()
                    .find(|extension| extension.extended == *at)
                    .map(|extension| extension.end)
            })
            .unwrap_or_else(|| now + length)
    }

    fn timers(
        &self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) -> impl Iterator<Item = (Wait, Instant)> {
        group
            .deadlines(now, &self.config)
            .into_iter()
            .map(move |stored| {
                let wait = (stored.deadline, stored.at);
                let end = self.end(group_id, &wait, stored.length, monotonic_now);
                (wait, end)
            })
    }

    pub(super) fn observe(
        &mut self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
        observation: Observation,
    ) {
        let observed = self
            .timers(group_id, group, now, monotonic_now)
            .collect::<Vec<_>>();
        let timers = self.groups.entry(group_id.to_owned()).or_default();
        timers.extend(
            observed
                .into_iter()
                .map(|(wait, end)| (wait, observation.timer(end))),
        );
        timers.retain(|_, timer| observation.includes(timer));
        if let Some(extensions) = self.extensions.get_mut(group_id) {
            extensions.retain(|original, _| timers.contains_key(&(Deadline::Join, *original)));
            if extensions.is_empty() {
                _ = self.extensions.remove(group_id);
            }
        }
        if timers.is_empty() {
            _ = self.groups.remove(group_id);
        }
    }

    pub(super) fn join_remaining(
        &self,
        group_id: &str,
        stored_deadline: Option<SystemTime>,
        now: Instant,
    ) -> Option<Duration> {
        self.groups
            .get(group_id)?
            .get(&(Deadline::Join, stored_deadline?))
            .map(|timer| timer.instant.saturating_duration_since(now))
    }

    pub(super) fn remember_extension(
        &mut self,
        group_id: &str,
        original: Option<SystemTime>,
        group: &Wrapper,
        now: Instant,
    ) {
        if let Some(original) = original
            && let Some(phase) = group.join_phase()
            && let Some(delay) = phase.initial_delay
            && original != phase.deadline
        {
            _ = self
                .extensions
                .entry(group_id.to_owned())
                .or_default()
                .entry(original)
                .or_insert(Extension {
                    extended: phase.deadline,
                    end: now + Duration::from_millis(delay.delay_ms),
                });
        }
    }

    pub(super) fn passed_sync(&self, group_id: &str, now: Instant) -> PassedDeadlines {
        self.groups
            .get(group_id)
            .into_iter()
            .flatten()
            .filter(|((deadline, _), timer)| *deadline == Deadline::Sync && timer.instant <= now)
            .map(|(wait, _)| wait.clone())
            .collect()
    }

    pub(super) fn passed_extension(
        &self,
        group_id: &str,
        original: Option<SystemTime>,
        now: Instant,
    ) -> Option<PassedDeadlines> {
        self.extensions
            .get(group_id)?
            .get(&original?)
            .filter(|extension| extension.end <= now)
            .map(|extension| PassedDeadlines::from_iter([(Deadline::Join, extension.extended)]))
    }

    /// Returns each wait of `group` that has lasted its whole length by `monotonic_now`.
    pub(super) fn passed(
        &self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) -> PassedDeadlines {
        self.timers(group_id, group, now, monotonic_now)
            .filter(|(_, end)| *end <= monotonic_now)
            .map(|(wait, _)| wait)
            .collect()
    }

    /// Returns the earliest end across all waits of `group`.
    pub(super) fn next_end(
        &self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) -> Option<Instant> {
        self.timers(group_id, group, now, monotonic_now)
            .map(|(_, end)| end)
            .min()
    }

    /// Forgets the deadlines of `group_id`.
    pub(super) fn forget(&mut self, group_id: &str) {
        _ = self.groups.remove(group_id);
        _ = self.extensions.remove(group_id);
    }

    /// Forgets the deadlines of each group for which `keep` returns false.
    pub(super) fn retain_groups(&mut self, keep: impl Fn(&str) -> bool) {
        self.extensions.retain(|group_id, _| keep(group_id));
        self.groups.retain(|group_id, _| keep(group_id));
    }
}
