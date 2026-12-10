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

//! Timeouts, times and the async runtime, as rust-rdkafka's `rdkafka::util` offers them.

use std::{
    future::Future,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// How long an operation may wait.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Timeout {
    /// Wait at most this long.
    After(Duration),
    /// Wait until the operation ends. An operation of Kafka's Java consumer that needs a
    /// timeout, such as a synchronous commit, waits `default.api.timeout.ms` instead.
    Never,
}

impl Timeout {
    /// Returns the instant at which the timeout ends from `now`, or `None` for
    /// [`Timeout::Never`] or a duration too long to add.
    pub(crate) fn deadline(self, now: Instant) -> Option<Instant> {
        match self {
            Self::After(duration) => now.checked_add(duration),
            Self::Never => None,
        }
    }

    /// Returns the duration, or `None` for [`Timeout::Never`].
    pub(crate) fn duration(self) -> Option<Duration> {
        match self {
            Self::After(duration) => Some(duration),
            Self::Never => None,
        }
    }
}

impl From<Duration> for Timeout {
    fn from(duration: Duration) -> Self {
        Self::After(duration)
    }
}

impl From<Option<Duration>> for Timeout {
    fn from(duration: Option<Duration>) -> Self {
        duration.map_or(Self::Never, Self::After)
    }
}

/// Returns the version of this crate, in place of librdkafka's: as a number in librdkafka's
/// form, `0xMMmmrrff`, and as text.
pub fn get_rdkafka_version() -> (i32, String) {
    let part = |text: &str| text.parse::<i32>().unwrap_or_default() & 0xff;
    let number = (part(env!("CARGO_PKG_VERSION_MAJOR")) << 24)
        | (part(env!("CARGO_PKG_VERSION_MINOR")) << 16)
        | (part(env!("CARGO_PKG_VERSION_PATCH")) << 8)
        | 0xff;
    (
        number,
        format!("nisshi-rdkafka {}", env!("CARGO_PKG_VERSION")),
    )
}

/// Returns `time` as milliseconds since the Unix epoch, or 0 for a time before it.
pub fn millis_to_epoch(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|since| i64::try_from(since.as_millis()).ok())
        .unwrap_or_default()
}

/// Returns the current time as milliseconds since the Unix epoch.
pub fn current_time_millis() -> i64 {
    millis_to_epoch(SystemTime::now())
}

/// An async runtime, as rust-rdkafka's `AsyncRuntime`: it spawns a task and makes a delay.
///
/// A [`StreamConsumer`][`crate::consumer::StreamConsumer`] takes a runtime type for
/// rust-rdkafka's signature, but awaits with Tokio's timers whatever the type, because
/// `nisshi_client` runs on Tokio. [`TokioRuntime`] is the only implementation.
pub trait AsyncRuntime: Send + Sync + 'static {
    /// The future of [`AsyncRuntime::delay_for`].
    type Delay: Future<Output = ()> + Send;

    /// Runs `task` in the background.
    fn spawn<T>(task: T)
    where
        T: Future<Output = ()> + Send + 'static;

    /// Returns a future that ends after `duration`.
    fn delay_for(duration: Duration) -> Self::Delay;
}

/// The Tokio runtime, the only async runtime that this crate supports.
#[derive(Clone, Copy, Debug, Default)]
pub struct TokioRuntime;

impl AsyncRuntime for TokioRuntime {
    type Delay = tokio::time::Sleep;

    fn spawn<T>(task: T)
    where
        T: Future<Output = ()> + Send + 'static,
    {
        drop(tokio::spawn(task));
    }

    fn delay_for(duration: Duration) -> Self::Delay {
        tokio::time::sleep(duration)
    }
}

/// The default async runtime of a [`StreamConsumer`][`crate::consumer::StreamConsumer`].
pub type DefaultRuntime = TokioRuntime;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_number_has_librdkafkas_layout() {
        let (number, text) = get_rdkafka_version();
        assert_eq!(0xff, number & 0xff);
        assert_eq!(
            env!("CARGO_PKG_VERSION_MINOR").parse::<i32>().unwrap(),
            (number >> 16) & 0xff
        );
        assert!(text.ends_with(env!("CARGO_PKG_VERSION")));
    }

    #[test]
    fn timeout_converts_from_an_optional_duration() {
        assert_eq!(Timeout::Never, Timeout::from(None));
        assert_eq!(
            Timeout::After(Duration::from_secs(1)),
            Timeout::from(Some(Duration::from_secs(1)))
        );
        assert_eq!(None, Timeout::Never.duration());
    }
}
