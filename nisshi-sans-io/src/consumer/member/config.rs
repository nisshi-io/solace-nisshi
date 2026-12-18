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

use crate::{
    Error,
    consumer::{Assignor, ConsumerAssignor as _, RebalanceProtocol, member::MemberError},
};

/// The configuration of a member of a classic consumer group: the settings of its group
/// membership only. Fetch and offset settings belong to the consumer that drives the member.
///
/// [`MemberConfig::new`] gives each field the default of Kafka's consumer configuration of the
/// same name.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct MemberConfig {
    /// `group.id`.
    pub group_id: String,
    /// `group.instance.id`: a static member sets it, to a name that follows Kafka's rules for a
    /// topic name. A static member does not leave the group when it closes, and keeps its
    /// partitions while it restarts within the session timeout.
    pub group_instance_id: Option<String>,
    /// `session.timeout.ms`.
    pub session_timeout: Duration,
    /// `heartbeat.interval.ms`, which must be shorter than the session timeout, and longer than
    /// zero. Kafka accepts zero, because its heartbeat thread reads the network between
    /// heartbeats; a driver that drains [`ClassicGroupMember::next_request`] at one instant would
    /// get a heartbeat that is due again at once, and never reach the member's next request.
    ///
    /// [`ClassicGroupMember::next_request`]: crate::consumer::member::ClassicGroupMember::next_request
    pub heartbeat_interval: Duration,
    /// `max.poll.interval.ms`, which is also the rebalance timeout: at least 1 ms, as in Kafka.
    pub max_poll_interval: Duration,
    /// `retry.backoff.ms`.
    pub retry_backoff: Duration,
    /// `retry.backoff.max.ms`.
    pub retry_backoff_max: Duration,
    /// `request.timeout.ms`.
    pub request_timeout: Duration,
    /// The timeout of the consumer's `close`. Before it leaves, the member waits for the
    /// application to complete the revocation for at most the shorter of this and
    /// `request_timeout`, and then leaves without it. Kafka's `close` runs the rebalance
    /// listener to its end before it leaves, so a closing Kafka consumer never leaves while the
    /// application still handles the partitions, and this member can.
    pub close_timeout: Duration,
    /// `partition.assignment.strategy`, in the order of preference that the member sends to the
    /// coordinator, each once.
    pub assignors: Vec<Assignor>,
    /// `internal.leave.group.on.close`.
    pub leave_group_on_close: bool,
    /// `allow.auto.create.topics`, for the Metadata request of a group leader.
    pub allow_auto_create_topics: bool,
}

impl MemberConfig {
    /// Returns the configuration of a member of `group_id`, with Kafka's defaults.
    ///
    /// The defaults are those of Kafka's [`ConsumerConfig`] and [`CommonClientConfigs`].
    ///
    /// [`ConsumerConfig`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L403-L424
    /// [`CommonClientConfigs`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/CommonClientConfigs.java#L99-L109
    pub fn new(group_id: impl Into<String>) -> Self {
        Self {
            group_id: group_id.into(),
            group_instance_id: None,
            session_timeout: Duration::from_secs(45),
            heartbeat_interval: Duration::from_secs(3),
            max_poll_interval: Duration::from_secs(300),
            retry_backoff: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(1),
            request_timeout: Duration::from_secs(30),
            close_timeout: Duration::from_secs(30),
            assignors: vec![Assignor::Range, Assignor::CooperativeSticky],
            leave_group_on_close: true,
            allow_auto_create_topics: true,
        }
    }

    /// Returns the highest rebalance protocol that every assignor supports.
    ///
    /// This is Kafka's [`ConsumerCoordinator`] constructor, which refuses a configuration
    /// without one.
    ///
    /// [`ConsumerCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L209-L233
    pub fn rebalance_protocol(&self) -> Result<RebalanceProtocol, Error> {
        if self.assignors.is_empty() {
            return Err(MemberError::NoAssignors.into());
        }

        highest_common_protocol(
            self.assignors
                .iter()
                .map(|assignor| assignor.rebalance_protocols()),
        )
        .ok_or_else(|| MemberError::NoCommonRebalanceProtocol.into())
    }

    /// Returns the values that a member uses from a configuration that it can use, as Kafka
    /// checks it ([`ConsumerConfig`], [`GroupRebalanceConfig`], [`getAssignorInstances`]).
    ///
    /// The durations that a member sends to the coordinator, and those that it adds to an
    /// `Instant`, must each fit in an `i32` of milliseconds, as Kafka's do.
    ///
    /// [`ConsumerConfig`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L605-L610
    /// [`GroupRebalanceConfig`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/GroupRebalanceConfig.java#L63-L69
    /// [`getAssignorInstances`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerPartitionAssignor.java#L312-L319
    pub(crate) fn validate(&self) -> Result<Validated, Error> {
        if self.heartbeat_interval >= self.session_timeout {
            return Err(MemberError::HeartbeatIntervalNotBelowSessionTimeout.into());
        }

        if self.heartbeat_interval.is_zero() {
            return Err(MemberError::ZeroHeartbeatInterval.into());
        }

        if self.max_poll_interval < Duration::from_millis(1) {
            return Err(MemberError::PollIntervalBelowMinimum.into());
        }

        if let Some(instance_id) = &self.group_instance_id
            && !crate::topic::is_valid_topic_name(instance_id)
        {
            return Err(MemberError::InvalidGroupInstanceId(instance_id.clone()).into());
        }

        let mut seen = std::collections::BTreeSet::new();
        if let Some(duplicate) = self
            .assignors
            .iter()
            .find(|assignor| !seen.insert(**assignor))
        {
            return Err(MemberError::DuplicateAssignor(duplicate.as_ref().into()).into());
        }

        // `validate` reports the first timeout that does not fit the protocol's milliseconds, in
        // the order of the settings, and keeps the two that the member sends.
        let session_timeout_ms = milliseconds("session.timeout.ms", self.session_timeout)?;
        _ = milliseconds("heartbeat.interval.ms", self.heartbeat_interval)?;
        let rebalance_timeout_ms = milliseconds("max.poll.interval.ms", self.max_poll_interval)?;
        for (name, duration) in [
            ("retry.backoff.ms", self.retry_backoff),
            ("retry.backoff.max.ms", self.retry_backoff_max),
            ("request.timeout.ms", self.request_timeout),
            ("close timeout", self.close_timeout),
        ] {
            _ = milliseconds(name, duration)?;
        }

        Ok(Validated {
            protocol: self.rebalance_protocol()?,
            session_timeout_ms,
            rebalance_timeout_ms,
        })
    }
}

/// The values of a valid [`MemberConfig`] that a member sends or decides by.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Validated {
    pub(crate) protocol: RebalanceProtocol,
    pub(crate) session_timeout_ms: i32,
    pub(crate) rebalance_timeout_ms: i32,
}

/// Returns the highest protocol in every list of `supported`, or `None` when the lists have no
/// protocol in common.
pub(super) fn highest_common_protocol(
    supported: impl IntoIterator<Item = &'static [RebalanceProtocol]>,
) -> Option<RebalanceProtocol> {
    let mut supported = supported.into_iter();
    let first = supported.next()?;
    let others = supported.collect::<Vec<_>>();

    first
        .iter()
        .filter(|protocol| others.iter().all(|other| other.contains(protocol)))
        .max()
        .copied()
}

/// Returns `duration` in whole milliseconds, as the protocol sends a timeout.
pub(crate) fn milliseconds(name: &'static str, duration: Duration) -> Result<i32, Error> {
    i32::try_from(duration.as_millis()).map_err(|_| MemberError::DurationOutOfRange(name).into())
}
