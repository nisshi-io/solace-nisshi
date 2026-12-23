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

use std::time::Duration;

use super::SessionTimeout;

/// The settings of the group coordinator.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct GroupCoordinatorConfig {
    /// How long the first join phase of an empty group lasts, so that other members can join the
    /// same generation, as Kafka's `group.initial.rebalance.delay.ms` sets it.
    pub initial_rebalance_delay: Duration,

    /// How long a held `JoinGroup` or `SyncGroup` waits at most before it reads the group from
    /// storage again. A broker can wake the request on a local change, but needs this read to
    /// detect a change by another broker. The state machine in this crate ignores this setting.
    pub poll_interval: Duration,

    /// The shortest session timeout that a `JoinGroup` may ask for, as Kafka's
    /// `group.min.session.timeout.ms` sets it.
    pub min_session_timeout: Duration,

    /// The longest session timeout that a `JoinGroup` may ask for, as Kafka's
    /// `group.max.session.timeout.ms` sets it.
    pub max_session_timeout: Duration,
}

impl GroupCoordinatorConfig {
    /// The default settings. Each setting that Kafka also has takes Kafka's default.
    pub const DEFAULT: Self = Self {
        initial_rebalance_delay: Duration::from_secs(3),
        poll_interval: Duration::from_millis(500),
        min_session_timeout: Duration::from_secs(6),
        max_session_timeout: Duration::from_secs(30 * 60),
    };

    /// Returns whether the coordinator accepts a `JoinGroup` that asks for `session_timeout_ms`.
    pub fn accepts_session_timeout(&self, session_timeout_ms: i32) -> bool {
        SessionTimeout::new(session_timeout_ms, self).is_ok()
    }
}

impl Default for GroupCoordinatorConfig {
    fn default() -> Self {
        Self::DEFAULT
    }
}
