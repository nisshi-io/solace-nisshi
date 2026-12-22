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

//! The clock that a replay runs the state machine on.

use std::time::{Duration, SystemTime};

/// Turns a time of the recording, the time since the recording proxy started, into the `now`
/// that the state machine's steps take, and back.
///
/// The replay never reads the system clock: every `now` comes from here, so a run on any day
/// gives the same answers. This is the one place that names the type of `now`.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReplayClock {
    epoch: SystemTime,
}

impl Default for ReplayClock {
    fn default() -> Self {
        Self {
            epoch: SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
        }
    }
}

impl ReplayClock {
    /// Returns the `now` at `time` since the recording started.
    pub(crate) fn at(self, time: Duration) -> SystemTime {
        self.epoch + time
    }

    /// Returns the time since the recording started at `now`, or zero for a `now` before it.
    pub(crate) fn since_start(self, now: SystemTime) -> Duration {
        now.duration_since(self.epoch).unwrap_or_default()
    }
}
