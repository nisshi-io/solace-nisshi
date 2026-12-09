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

use std::time::{Duration, Instant};

use super::later;
use crate::consumer::backoff::ExponentialBackoff;

/// The three timers of a member's liveness: when to send the next heartbeat, when the session
/// ends without a heartbeat response, and when the application has not polled for too long.
///
/// This is Kafka's [`Heartbeat`]. A timer that has not started holds `None`, and has not expired.
///
/// [`Heartbeat`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Heartbeat.java#L31-L144
#[derive(Clone, Debug)]
pub(super) struct Heartbeat {
    interval: Duration,
    session_timeout: Duration,
    max_poll_interval: Duration,
    backoff: ExponentialBackoff,
    failed_attempts: u32,
    heartbeat_due: Option<Instant>,
    session_deadline: Option<Instant>,
    poll_deadline: Option<Instant>,
}

impl Heartbeat {
    pub(super) fn new(
        interval: Duration,
        session_timeout: Duration,
        max_poll_interval: Duration,
        backoff: ExponentialBackoff,
    ) -> Self {
        Self {
            interval,
            session_timeout,
            max_poll_interval,
            backoff,
            failed_attempts: 0,
            heartbeat_due: None,
            session_deadline: None,
            poll_deadline: None,
        }
    }

    /// Restarts the poll timer, because the application polled.
    pub(super) fn poll(&mut self, now: Instant) {
        self.poll_deadline = Some(later(now, self.max_poll_interval));
    }

    /// Restarts the heartbeat timer when a heartbeat goes out, not when its response arrives.
    pub(super) fn sent(&mut self, now: Instant) {
        self.heartbeat_due = Some(later(now, self.interval));
    }

    /// Schedules the next heartbeat after the backoff of one more failed attempt.
    pub(super) fn failed(&mut self, now: Instant) {
        self.heartbeat_due = Some(later(now, self.backoff.delay(self.failed_attempts)));
        self.failed_attempts = self.failed_attempts.saturating_add(1);
    }

    /// Restarts the session timer, because the coordinator answered a heartbeat.
    pub(super) fn received(&mut self, now: Instant) {
        self.failed_attempts = 0;
        self.reset_session(now);
    }

    /// Restarts every timer, as a member does when it joins a generation.
    pub(super) fn reset_timeouts(&mut self, now: Instant) {
        self.reset_session(now);
        self.poll(now);
        self.sent(now);
    }

    pub(super) fn reset_session(&mut self, now: Instant) {
        self.session_deadline = Some(later(now, self.session_timeout));
    }

    pub(super) fn is_due(&self, now: Instant) -> bool {
        self.heartbeat_due.is_some_and(|due| now >= due)
    }

    pub(super) fn session_expired(&self, now: Instant) -> bool {
        self.session_deadline
            .is_some_and(|deadline| now >= deadline)
    }

    pub(super) fn poll_expired(&self, now: Instant) -> bool {
        self.poll_deadline.is_some_and(|deadline| now >= deadline)
    }

    /// Returns whether the application polled within the maximum poll interval before `now`.
    pub(super) fn polled_recently(&self, now: Instant) -> bool {
        self.poll_deadline.is_some_and(|deadline| now < deadline)
    }

    /// Returns the earliest time at which one of the timers expires.
    pub(super) fn next_expiry(&self) -> Option<Instant> {
        [
            self.heartbeat_due,
            self.session_deadline,
            self.poll_deadline,
        ]
        .into_iter()
        .flatten()
        .min()
    }
}
