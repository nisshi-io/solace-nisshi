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

//! The configuration that a member accepts, and the rebalance protocol that it selects.

use super::*;

/// Kafka's [`testSelectRebalanceProtocol`]: the member selects the highest protocol that every
/// assignor supports.
///
/// [`testSelectRebalanceProtocol`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L466-L483
#[test]
fn member_selects_the_highest_protocol_of_every_assignor() -> Result<(), Error> {
    assert_eq!(
        RebalanceProtocol::Cooperative,
        ClassicGroupMember::new(cooperative())?.rebalance_protocol()
    );
    assert_eq!(
        RebalanceProtocol::Eager,
        ClassicGroupMember::new(MemberConfig::new(GROUP_ID))?.rebalance_protocol()
    );
    Ok(())
}

/// The other half of Kafka's [`testSelectRebalanceProtocol`]: assignors that support only
/// eager and only cooperative have no protocol in common. Each of Kafka's assignors supports
/// eager, so this test passes the protocols of such assignors directly.
///
/// [`testSelectRebalanceProtocol`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L466-L483
#[test]
fn assignors_without_a_common_protocol_have_none() {
    assert_eq!(
        None,
        config::highest_common_protocol([
            &[RebalanceProtocol::Eager][..],
            &[RebalanceProtocol::Cooperative][..],
        ])
    );
    assert_eq!(
        Some(RebalanceProtocol::Cooperative),
        config::highest_common_protocol([
            &[RebalanceProtocol::Eager, RebalanceProtocol::Cooperative][..],
            &[RebalanceProtocol::Cooperative, RebalanceProtocol::Eager][..],
        ])
    );
}

#[test]
fn configuration_without_an_assignor_is_refused() {
    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            assignors: Vec::new(),
            ..MemberConfig::new(GROUP_ID)
        }),
        Err(Error::Member(MemberError::NoAssignors))
    );
}

/// Kafka's `Heartbeat` constructor refuses a heartbeat interval that is not shorter than the
/// session timeout.
#[test]
fn heartbeat_interval_must_be_shorter_than_the_session_timeout() {
    let config = MemberConfig::new(GROUP_ID);

    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            heartbeat_interval: config.session_timeout,
            ..config
        }),
        Err(Error::Member(
            MemberError::HeartbeatIntervalNotBelowSessionTimeout
        ))
    );
}

#[test]
fn duration_beyond_i32_milliseconds_is_refused() {
    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            max_poll_interval: Duration::from_millis(u64::from(i32::MAX.unsigned_abs()) + 1),
            ..MemberConfig::new(GROUP_ID)
        }),
        Err(Error::Member(MemberError::DurationOutOfRange(
            "max.poll.interval.ms"
        )))
    );
}

#[test]
fn defaults_are_kafkas() {
    let config = MemberConfig::new(GROUP_ID);

    assert_eq!(Duration::from_secs(45), config.session_timeout);
    assert_eq!(Duration::from_secs(3), config.heartbeat_interval);
    assert_eq!(Duration::from_secs(300), config.max_poll_interval);
    assert_eq!(Duration::from_millis(100), config.retry_backoff);
    assert_eq!(Duration::from_secs(1), config.retry_backoff_max);
    assert_eq!(Duration::from_secs(30), config.request_timeout);
    assert_eq!(
        vec![Assignor::Range, Assignor::CooperativeSticky],
        config.assignors
    );
    assert!(config.leave_group_on_close);
    assert!(config.allow_auto_create_topics);
    assert_eq!(None, config.group_instance_id);
}

/// Kafka accepts a heartbeat interval of zero, because its heartbeat thread reads the network
/// between heartbeats. A driver that drains the member's requests at one instant would only
/// ever get heartbeats, so the member refuses it.
#[test]
fn zero_heartbeat_interval_is_refused() {
    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            heartbeat_interval: Duration::ZERO,
            ..MemberConfig::new(GROUP_ID)
        }),
        Err(Error::Member(MemberError::ZeroHeartbeatInterval))
    );
}

/// Kafka's `max.poll.interval.ms` is at least 1 ms, and the member sends it in whole
/// milliseconds, so less than 1 ms would send zero.
#[test]
fn poll_interval_below_one_millisecond_is_refused() {
    for max_poll_interval in [Duration::ZERO, Duration::from_micros(999)] {
        assert_matches!(
            ClassicGroupMember::new(MemberConfig {
                max_poll_interval,
                ..MemberConfig::new(GROUP_ID)
            }),
            Err(Error::Member(MemberError::PollIntervalBelowMinimum)),
            "{max_poll_interval:?}"
        );
    }

    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            max_poll_interval: Duration::from_millis(1),
            heartbeat_interval: Duration::from_millis(1),
            session_timeout: Duration::from_millis(2),
            ..MemberConfig::new(GROUP_ID)
        }),
        Ok(_)
    );
}

/// Kafka refuses two assignors of one name, which would send two JoinGroup protocols of that
/// name.
#[test]
fn duplicate_assignors_are_refused() {
    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            assignors: vec![Assignor::Range, Assignor::CooperativeSticky, Assignor::Range],
            ..MemberConfig::new(GROUP_ID)
        }),
        Err(Error::Member(MemberError::DuplicateAssignor(name))) if name == Assignor::RANGE
    );
}

/// Kafka applies the rules of a topic name to `group.instance.id`. An empty or malformed id
/// would make a static member, which sends no LeaveGroup request.
#[test]
fn malformed_group_instance_id_is_refused() {
    for instance_id in ["", ".", "..", "has space", &"x".repeat(250)] {
        assert_matches!(
            ClassicGroupMember::new(MemberConfig {
                group_instance_id: Some(instance_id.to_owned()),
                ..MemberConfig::new(GROUP_ID)
            }),
            Err(Error::Member(MemberError::InvalidGroupInstanceId(_))),
            "{instance_id:?}"
        );
    }

    assert_matches!(
        ClassicGroupMember::new(MemberConfig {
            group_instance_id: Some("instance-1".to_owned()),
            ..MemberConfig::new(GROUP_ID)
        }),
        Ok(_)
    );
}

/// Kafka's `subscribe` refuses a topic that is empty or only whitespace, and keeps the
/// subscription.
#[test]
fn blank_topic_is_refused_and_keeps_the_subscription() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    for blank in ["", "  "] {
        assert_matches!(
            member.subscribe([TOPIC2.to_owned(), blank.to_owned()], now),
            Err(Error::Member(MemberError::BlankTopic))
        );
    }
    assert_eq!(&BTreeSet::from([TOPIC1.to_owned()]), member.subscription());
    Ok(())
}
