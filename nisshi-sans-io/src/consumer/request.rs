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

//! The requests that a sans-io consumer or group member asks its driver to send, and their
//! outcomes.

use std::{
    fmt,
    time::{Duration, Instant},
};

use crate::Body;

/// The id that a consumer or a member gives a request, so that the driver can return the
/// request's outcome.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct RequestId(pub(crate) u64);

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The shortest time that a request waits for its response before it times out.
const MIN_TIMEOUT: Duration = Duration::from_millis(1);

/// The sequence of request ids of one driver: each id is new, in increasing order.
///
/// A consumer and its member take their ids from one sequence, so that their ids never
/// collide.
#[derive(Clone, Debug, Default)]
pub(crate) struct RequestIds {
    next: u64,
}

impl RequestIds {
    pub(crate) fn allocate(&mut self) -> RequestId {
        let id = RequestId(self.next);
        self.next = self.next.wrapping_add(1);
        id
    }
}

/// A request that a consumer or a member asks its driver to send.
///
/// The driver chooses the API version and the request header. It reports the outcome with the
/// request's `id`, with a response or a [`RequestFailure`].
#[derive(Clone, Debug)]
pub struct OutboundRequest {
    pub id: RequestId,
    pub destination: Destination,
    pub body: Body,
    /// How long the sender waits for the response: the configured timeout, and at least a
    /// millisecond. The sender treats a request without a response after this time as
    /// [`RequestFailure::TimedOut`], the next time that the driver asks it for a request: a
    /// response that the driver delivers before then still counts, even after the timeout, as
    /// Kafka's client handles the responses that it read before it expires requests
    /// ([`NetworkClient.poll`]).
    ///
    /// [`NetworkClient.poll`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L603-L611
    pub timeout: Duration,
    /// The highest API version that the driver may send the request at, or `None` for the
    /// highest that both sides support. A Fetch request that names a topic without an id
    /// needs a version that names topics, as Kafka's [`createFetchRequest`] caps it.
    ///
    /// [`createFetchRequest`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L296-L298
    pub max_version: Option<i16>,
}

impl OutboundRequest {
    /// Returns a request that waits for its response for the configured `timeout`, and at
    /// least a millisecond. Kafka counts in milliseconds and expires a request once more than
    /// its timeout has passed ([`InFlightRequests`]), so with a timeout of zero it waits for the
    /// next millisecond, and a retry with no backoff does not follow at the same instant.
    ///
    /// [`InFlightRequests`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/InFlightRequests.java#L155-L162
    pub(crate) fn new(
        id: RequestId,
        destination: Destination,
        body: Body,
        timeout: Duration,
    ) -> Self {
        Self {
            id,
            destination,
            body,
            timeout: timeout.max(MIN_TIMEOUT),
            max_version: None,
        }
    }

    /// Returns when the request times out if the sender sent it at `sent_at`: its `timeout`
    /// later, or at `sent_at` if that instant overflows.
    pub(crate) fn expires_at(&self, sent_at: Instant) -> Instant {
        sent_at.checked_add(self.timeout).unwrap_or(sent_at)
    }
}

/// The broker that a request goes to.
///
/// The driver connects to a broker that a response named with the security protocol and the
/// SASL settings of the bootstrap brokers, and checks the TLS host name against `host`. A
/// Metadata response can name any number of brokers, so the driver caps its connections.
///
/// The driver also caps the size of a response frame. A Fetch response fills up to
/// `fetch.max.bytes`, and a broker returns the first batch of a fetch whole even beyond it, so
/// that the consumer makes progress ([`ReplicaManager`]). So the cap is at least the larger of
/// `fetch.max.bytes` and the largest batch that the cluster accepts (its `message.max.bytes`,
/// or a topic's larger `max.message.bytes`), with the overhead of the response. A frame over
/// the cap fails its request, and the consumer sends the same fetch again, so the driver logs
/// such a frame with its size and the cap, for an operator to raise the cap.
///
/// [`ReplicaManager`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/ReplicaManager.scala#L1731-L1741
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum Destination {
    /// Any broker of the cluster. Kafka sends such a request to its least loaded broker.
    AnyBroker,
    /// The coordinator of the member's group.
    Coordinator(Coordinator),
    /// The broker `node_id`, at `host` and `port`, from a Metadata response: the leader of
    /// the partitions that a consumer fetches from or lists the offsets of.
    Broker {
        node_id: i32,
        host: String,
        port: u16,
    },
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
/// Kafka's client closes the connection when a request times out, so the sender treats both
/// failures as a disconnection.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[non_exhaustive]
pub enum RequestFailure {
    Disconnected,
    TimedOut,
}
