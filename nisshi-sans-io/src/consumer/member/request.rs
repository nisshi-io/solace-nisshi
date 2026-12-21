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

use std::{
    fmt,
    time::{Duration, Instant},
};

use crate::Body;

/// The id that a member gives a request, so that the driver can return the request's outcome.
///
/// The member gives each request a new id, in increasing order.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RequestId(pub(super) u64);

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The shortest time that a request waits for its response before it times out.
const MIN_TIMEOUT: Duration = Duration::from_millis(1);

/// Returns how long a request with the configured `timeout` waits for its response: at least
/// a millisecond. Kafka counts in milliseconds and expires a request once more than its timeout
/// has passed ([`InFlightRequests`]), so with a timeout of zero it waits for the next
/// millisecond, and a retry with no backoff does not follow at the same instant.
///
/// [`InFlightRequests`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/InFlightRequests.java#L155-L162
pub(crate) fn effective_timeout(timeout: Duration) -> Duration {
    timeout.max(MIN_TIMEOUT)
}

/// Returns when a request times out if the sender sent it at `sent_at` with the configured
/// `timeout`: [`effective_timeout`] later, or at `sent_at` if that instant overflows.
pub(crate) fn expiry(sent_at: Instant, timeout: Duration) -> Instant {
    sent_at
        .checked_add(effective_timeout(timeout))
        .unwrap_or(sent_at)
}

/// A request that a member asks its driver to send.
///
/// The driver chooses the API version and the request header. It reports the outcome with the
/// request's `id`, with a response or a [`RequestFailure`].
#[derive(Clone, Debug)]
pub struct OutboundRequest {
    pub id: RequestId,
    pub destination: Destination,
    pub body: Body,
    /// How long the member waits for the response: the configured timeout, and at least a
    /// millisecond. The member treats a request without a response after this time as
    /// [`RequestFailure::TimedOut`], when the driver next calls
    /// [`ClassicGroupMember::next_request`]: a response that the driver delivers before that
    /// call still counts, even after the timeout, as Kafka's client handles the responses that
    /// it read before it expires requests ([`NetworkClient.poll`]).
    ///
    /// [`ClassicGroupMember::next_request`]: crate::consumer::member::ClassicGroupMember::next_request
    /// [`NetworkClient.poll`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L603-L611
    pub timeout: Duration,
}

/// The broker that a request goes to.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum Destination {
    /// Any broker of the cluster. Kafka sends such a request to its least loaded broker.
    AnyBroker,
    /// The coordinator of the member's group.
    Coordinator(Coordinator),
}

/// The broker that coordinates a group, from a FindCoordinator response.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Coordinator {
    pub node_id: i32,
    pub host: String,
    pub port: i32,
}

/// Why a request ended without a response.
///
/// Kafka's client closes the connection when a request times out, so the member treats both
/// failures as a disconnection.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum RequestFailure {
    Disconnected,
    TimedOut,
}
