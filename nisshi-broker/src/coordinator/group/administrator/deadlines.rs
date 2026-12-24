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

//! The deadlines that this coordinator has read, each with the instant on the monotonic clock at
//! which it first read them, so that it times each wait of a group on that clock.

use std::{collections::BTreeMap, time::SystemTime};

use nisshi_coordinator::{Deadline, GroupCoordinatorConfig, PassedDeadlines, StoredDeadline};
use tokio::time::{Duration, Instant};

use super::Wrapper;

/// A stored deadline, when this coordinator first read it, and the length that it gave the wait
/// then.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Seen {
    at: SystemTime,
    first_read: Instant,
    length: Duration,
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
    groups: BTreeMap<String, BTreeMap<Deadline, Seen>>,
    /// A read-only request can extend the initial delay while storage still holds the first
    /// delay. Keep both timers until storage changes the phase.
    extensions: BTreeMap<String, Seen>,
}

impl Deadlines {
    pub(super) fn new(config: GroupCoordinatorConfig) -> Self {
        Self {
            config,
            groups: BTreeMap::new(),
            extensions: BTreeMap::new(),
        }
    }

    /// Records each wait that `group` stores, as read at `now` on the wall clock and at
    /// `monotonic_now`. A wait keeps the instant and the length of this coordinator's first read
    /// until the group stores another value for it. A wait that the group no longer has is
    /// forgotten, and so is a group without waits.
    pub(super) fn observe(
        &mut self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) {
        let mut seen = self.groups.remove(group_id).unwrap_or_default();
        let join = group.join_phase().map(|phase| phase.deadline);
        if join != seen.get(&Deadline::Join).map(|timer| timer.at)
            && let Some(extension) = self.extensions.remove(group_id)
            && Some(extension.at) == join
        {
            _ = seen.insert(Deadline::Join, extension);
        }

        let observed = group
            .deadlines(now, &self.config)
            .into_iter()
            .map(|stored| {
                let first = seen
                    .get(&stored.deadline)
                    .filter(|seen| seen.at == stored.at)
                    .copied()
                    .unwrap_or(Seen {
                        at: stored.at,
                        first_read: monotonic_now,
                        length: stored.length,
                    });

                (stored.deadline, first)
            })
            .collect::<BTreeMap<_, _>>();

        if !observed.is_empty() {
            _ = self.groups.insert(group_id.to_owned(), observed);
        }
    }

    pub(super) fn issue(&mut self, group_id: &str, issued: Issued) {
        _ = self.groups.entry(group_id.to_owned()).or_default().insert(
            Deadline::PendingMember(issued.member_id),
            Seen {
                at: issued.expires,
                first_read: issued.start,
                length: issued.timeout,
            },
        );
    }

    pub(super) fn remember_extension(&mut self, group_id: &str, group: &Wrapper, now: Instant) {
        if let Some(phase) = group.join_phase()
            && let Some(delay) = phase.initial_delay
            && let Some(original) = self
                .groups
                .get(group_id)
                .and_then(|seen| seen.get(&Deadline::Join))
            && original.at != phase.deadline
        {
            _ = self.extensions.entry(group_id.to_owned()).or_insert(Seen {
                at: phase.deadline,
                first_read: now,
                length: Duration::from_millis(delay.delay_ms),
            });
        }
    }

    pub(super) fn passed_sync(&self, group_id: &str, now: Instant) -> PassedDeadlines {
        self.groups
            .get(group_id)
            .and_then(|seen| seen.get(&Deadline::Sync))
            .filter(|seen| seen.first_read + seen.length <= now)
            .map(|seen| (Deadline::Sync, seen.at))
            .into_iter()
            .collect()
    }

    pub(super) fn passed_extension(&self, group_id: &str, now: Instant) -> Option<PassedDeadlines> {
        self.extensions
            .get(group_id)
            .filter(|seen| seen.first_read + seen.length <= now)
            .map(|seen| PassedDeadlines::from_iter([(Deadline::Join, seen.at)]))
    }

    /// Returns the instant at which each wait of `group` ends, with the stored value that
    /// identifies it. A wait that this coordinator has not read counts from `monotonic_now`.
    fn ends(
        &self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) -> Vec<(StoredDeadline, Instant)> {
        let seen = self.groups.get(group_id);

        group
            .deadlines(now, &self.config)
            .into_iter()
            .map(|stored| {
                let end = seen
                    .and_then(|seen| seen.get(&stored.deadline))
                    .filter(|seen| seen.at == stored.at)
                    .map_or(monotonic_now + stored.length, |seen| {
                        seen.first_read + seen.length
                    });

                (stored, end)
            })
            .collect()
    }

    /// Returns each wait of `group` that has lasted its whole length by `monotonic_now`.
    pub(super) fn passed(
        &self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) -> PassedDeadlines {
        self.ends(group_id, group, now, monotonic_now)
            .into_iter()
            .filter(|(_, end)| *end <= monotonic_now)
            .map(|(stored, _)| (stored.deadline, stored.at))
            .collect()
    }

    /// Returns the instant at which the first wait of `group` ends.
    pub(super) fn next_end(
        &self,
        group_id: &str,
        group: &Wrapper,
        now: SystemTime,
        monotonic_now: Instant,
    ) -> Option<Instant> {
        self.ends(group_id, group, now, monotonic_now)
            .into_iter()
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
