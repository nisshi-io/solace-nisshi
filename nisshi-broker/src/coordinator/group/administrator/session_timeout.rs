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

use nisshi_sans_io::ErrorCode;

use super::{GroupCoordinatorConfig, positive_millis};

/// A session timeout that the coordinator accepts for a join.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SessionTimeout(i32);

impl SessionTimeout {
    /// Returns [`ErrorCode::InvalidSessionTimeout`] if the timeout falls outside the
    /// configured bounds. Both bounds are inclusive, as in Kafka's [`handleJoinGroup`].
    ///
    /// Even if the minimum is zero, Nisshi rejects zero. Kafka accepts it, but Nisshi
    /// would replace it with the fallback timeout when it reads the group from storage.
    ///
    /// [`handleJoinGroup`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L181-L183
    pub fn new(
        session_timeout_ms: i32,
        config: &GroupCoordinatorConfig,
    ) -> Result<Self, ErrorCode> {
        positive_millis(session_timeout_ms)
            .filter(|timeout| {
                (config.min_session_timeout..=config.max_session_timeout).contains(timeout)
            })
            .map(|_| Self(session_timeout_ms))
            .ok_or(ErrorCode::InvalidSessionTimeout)
    }

    pub fn as_millis(self) -> i32 {
        self.0
    }

    pub fn duration(self) -> Duration {
        Duration::from_millis(self.0 as u64)
    }
}
