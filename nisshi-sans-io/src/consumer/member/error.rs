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

use crate::ErrorCode;

/// Why a member refused its configuration, or stopped on a response.
#[derive(Clone, Debug, Eq, Hash, PartialEq, thiserror::Error)]
#[non_exhaustive]
pub enum MemberError {
    /// A response of `api` carried `error`, which Kafka's consumer raises to the application.
    #[error("{api} response: {error:?} ({code}): {error}", code = i16::from(*error))]
    Response { api: &'static str, error: ErrorCode },
    #[error("the heartbeat interval must be shorter than the session timeout")]
    HeartbeatIntervalNotBelowSessionTimeout,
    #[error("the heartbeat interval must be longer than zero")]
    ZeroHeartbeatInterval,
    #[error("max.poll.interval.ms must be at least 1 ms")]
    PollIntervalBelowMinimum,
    #[error("group.instance.id {0:?} is not a legal name: 1 to 249 of [a-zA-Z0-9._-], not . or ..")]
    InvalidGroupInstanceId(String),
    #[error("the assignor {0} is configured more than once")]
    DuplicateAssignor(String),
    #[error("a topic to subscribe to is empty or blank")]
    BlankTopic,
    #[error(
        "the member is leaving the group, and waits for the revocation; subscribe again once it \
         has left"
    )]
    Leaving,
    /// `close` has been called: the member has closed, or closes once the application completes
    /// the revocation of its close. The member refuses every subscription then, as Kafka
    /// refuses every call after `close`.
    #[error("the member is closed or closing")]
    Closed,
    #[error("not authorized to access topics {0:?}")]
    TopicAuthorization(std::collections::BTreeSet<String>),
    #[error("invalid topics {0:?}")]
    InvalidTopics(std::collections::BTreeSet<String>),
    #[error("the member has no assignor")]
    NoAssignors,
    #[error("the assignors of the member support no rebalance protocol in common")]
    NoCommonRebalanceProtocol,
    #[error("{0} is longer than i32::MAX milliseconds")]
    DurationOutOfRange(&'static str),
    #[error("the FindCoordinator response holds {0} coordinators instead of one")]
    CoordinatorCount(usize),
    #[error("the coordinator selected protocol {0:?}, which is not an assignor of the member")]
    UnknownProtocol(Option<String>),
    #[error("the assignment of {0} bytes is too short to hold its version")]
    AssignmentTooShort(usize),
    #[error("expected {expected}, received {received}")]
    UnexpectedResponse {
        expected: &'static str,
        received: &'static str,
    },
}

impl MemberError {
    /// Returns whether the member failed for good to find its coordinator: with a fatal error
    /// of its FindCoordinator request, or a response of the wrong shape. The consumer then ends
    /// each operation that waits for the coordinator, as Kafka's `ensureCoordinatorReady`
    /// throws to them.
    pub fn is_coordinator_discovery_failure(&self) -> bool {
        matches!(
            self,
            Self::Response {
                api: "FindCoordinator",
                ..
            } | Self::CoordinatorCount(_)
        )
    }
}
