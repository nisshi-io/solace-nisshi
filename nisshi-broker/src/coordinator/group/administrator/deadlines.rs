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

/// The stored deadline of each wait of each group that this coordinator has read, with the
/// instant at which it first read that value and the length that the wait lasts from then.
///
/// A coordinator times each wait on its own monotonic clock, as Kafka 3.9.1 times each of its
/// group timers (`DelayedJoin`, `InitialDelayedJoin`, `DelayedSync` and the `DelayedHeartbeat`
/// of a pending member id) on `System.nanoTime` ([`SystemTimer`]). The stored wall-clock value
/// only identifies the wait, and is only compared for equality, so a step of the wall clock,
/// forward or back, ends no wait early and keeps none late. A step that starts a new wait stores
/// a new value, which counts from when this coordinator reads it.
///
/// The length is fixed at the first read, as Kafka fixes a timer's delay when it schedules it:
/// the rebalance timeout for a join phase and for the sync wait, the delay for the join phase of
/// a group that forms from empty, and for a pending member id the time that its stored expiry has
/// left by this broker's wall clock, between none and the configured `max_session_timeout`
/// ([`Wrapper::deadlines`]). The broker that gives out an id reads it at once, so the id gets the
/// whole session timeout of its `JoinGroup`. Another broker counts the skew between the two wall
/// clocks once, at its first read.
///
/// A coordinator that has not read a wait before, as after a restart, gives a join phase or a sync
/// wait its whole length from its first read. Kafka keeps no join phase, sync wait or pending
/// member id when another broker takes over a group: [`onGroupLoaded`] loads only a stable or
/// empty group, and the clients start a new rebalance. A pending member id gets the time that
/// its expiry has left, so a wall clock that stepped forward while the broker was down can end it
/// at once, and its client then joins again, as with Kafka.
///
/// The broker that starts a wait reads it at once, when it caches its own write, so it ends the
/// wait on time while it keeps reading the group. A broker that first reads the wait later gives
/// it a whole length from then. So if the starting broker stops reading the group, a wait can last
/// up to almost twice its length. The hold limit still answers each held request
/// ([`Wrapper::hold_limit`]).
///
/// [`SystemTimer`]: https://github.com/apache/kafka/blob/3.9.1/server-common/src/main/java/org/apache/kafka/server/util/timer/SystemTimer.java#L70
/// [`onGroupLoaded`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1214-L1225
#[derive(Debug)]
pub(super) struct Deadlines {
    config: GroupCoordinatorConfig,
    groups: BTreeMap<String, BTreeMap<Deadline, Seen>>,
}

impl Deadlines {
    pub(super) fn new(config: GroupCoordinatorConfig) -> Self {
        Self {
            config,
            groups: BTreeMap::new(),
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
        let seen = self.groups.remove(group_id).unwrap_or_default();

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
    }

    /// Forgets the deadlines of each group for which `keep` returns false.
    pub(super) fn retain_groups(&mut self, keep: impl Fn(&str) -> bool) {
        self.groups.retain(|group_id, _| keep(group_id));
    }
}
