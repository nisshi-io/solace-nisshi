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

//! How an eager member gives up and receives partitions in a rebalance.

use super::*;

/// Kafka's [`testRejoinGroup`], for the eager protocol: a new subscription rejoins, the member
/// revokes all its partitions first, and each partition of the new assignment is added.
///
/// [`testRejoinGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2256-L2286
#[test]
fn subscription_change_revokes_everything_and_rejoins() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    member.subscribe([TOPIC1.to_owned(), TOPIC2.to_owned()], now)?;
    let join = next_request_after_revocation(&mut member, now)?;

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(revoked)] if *revoked == partitions(&[(TOPIC1, 0)])
    );
    assert_eq!(
        Some("subscription has changed".into()),
        body::<JoinGroupRequest>(&join)?.reason
    );

    let subscription = first_subscription(&join)?;
    assert_eq!(
        vec![TOPIC1.to_owned(), TOPIC2.to_owned()],
        subscription.topics
    );
    assert_eq!(Some(Vec::new()), subscription.owned_partitions);
    assert_eq!(Some(1), subscription.generation_id);

    member.on_response(
        join.id,
        Ok(joined(2, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0), (TOPIC2, 0)])?), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsAssigned { added, .. }]
            if *added == partitions(&[(TOPIC1, 0), (TOPIC2, 0)])
    );
    Ok(())
}

/// Kafka's [`onJoinPrepare`] calls `onPartitionsRevoked` before every eager rejoin, also when
/// the member owns nothing.
///
/// [`onJoinPrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L786-L793
#[test]
fn eager_member_revokes_an_empty_assignment() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[], now)?;

    member.enforce_rebalance(None);
    assert_matches!(member.next_request(now), None);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(revoked)] if revoked.is_empty()
    );

    // An empty revocation needs its end too, as Kafka calls the listener for it.
    member.revocation_complete();
    _ = body::<JoinGroupRequest>(&next_request(&mut member, now)?)?;
    Ok(())
}

/// An empty eager revocation that the application does not acknowledge within the maximum
/// poll interval times out like any other: the member reports `RevocationTimedOut` with no
/// partitions, and then joins.
#[test]
fn empty_revocation_that_the_application_does_not_acknowledge_times_out() -> Result<(), Error> {
    let now = Instant::now();
    let max_poll_interval = Duration::from_secs(10);
    let mut member = stable_member(
        MemberConfig {
            max_poll_interval,
            ..eager()
        },
        &[TOPIC1],
        &[],
        now,
    )?;

    member.enforce_rebalance(None);
    assert_matches!(member.next_request(now), None);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(revoked)] if revoked.is_empty()
    );

    // The application polls, but does not complete the revocation.
    poll_without_acknowledging(&mut member, now, now + max_poll_interval)?;

    let deadline = now + max_poll_interval;
    member.poll(deadline);
    let join = std::iter::from_fn(|| member.next_request(deadline))
        .find_map(|request| body::<JoinGroupRequest>(&request).ok());
    assert!(join.is_some());
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::RevocationTimedOut(partitions)] if partitions.is_empty()
    );
    Ok(())
}

/// Kafka's [`testOutdatedCoordinatorAssignment`]: an assignment of a topic that the member no
/// longer subscribes to does not apply, and the member rejoins with its subscription.
///
/// [`testOutdatedCoordinatorAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1017-L1073
#[test]
fn assignment_outside_the_subscription_rejoins() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC2], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(joined(1, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;

    member.subscribe([TOPIC1.to_owned()], now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC2, 0)])?), now);

    assert!(member.assignment().is_empty());
    assert!(events(&mut member).is_empty());

    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Some("received assignment does not match the current subscription".into()),
        body::<JoinGroupRequest>(&join)?.reason
    );
    assert_eq!(vec![TOPIC1.to_owned()], first_subscription(&join)?.topics);

    member.on_response(
        join.id,
        Ok(joined(2, MEMBER_ID, LEADER_ID, Assignor::RANGE)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    assert_eq!(&partitions(&[(TOPIC1, 0)]), member.assignment());
    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::PartitionsRevoked(revoked),
            MemberEvent::PartitionsAssigned { added, .. },
        ] if revoked.is_empty() && *added == partitions(&[(TOPIC1, 0)])
    );
    Ok(())
}

/// Kafka's `sticky` assignor sends its last assignment and the generation of it in its user
/// data, because an eager member owns nothing when it rejoins.
#[test]
fn sticky_member_sends_its_last_assignment() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        assignors: vec![Assignor::Sticky],
        ..MemberConfig::new(GROUP_ID)
    };
    let mut member = subscribed_member(config, &[TOPIC1], now)?;
    discover(&mut member, now)?;

    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(None, first_subscription(&join)?.user_data);
    member.on_response(
        join.id,
        Ok(joined(4, MEMBER_ID, LEADER_ID, Assignor::STICKY)),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0), (TOPIC1, 2)])?), now);

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Assignor::Sticky.subscription_user_data(
            Some(&[TopicPartition {
                topic: TOPIC1.into(),
                partitions: vec![0, 2],
            }]),
            4
        )?,
        first_subscription(&join)?.user_data
    );
    Ok(())
}

/// Kafka calls `onAssignment` only on the assignor that the group chose. So when the group
/// chose `range`, the `cooperative-sticky` protocol of the next JoinGroup still sends the
/// generation of a member without an assignment, -1, in its user data.
#[test]
fn assignor_that_the_group_did_not_choose_sends_no_last_assignment() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        assignors: vec![Assignor::Range, Assignor::CooperativeSticky],
        ..MemberConfig::new(GROUP_ID)
    };
    let mut member = stable_member(config, &[TOPIC1], &[(TOPIC1, 0)], now)?;

    member.enforce_rebalance(None);
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    let cooperative = join
        .protocols
        .unwrap_or_default()
        .into_iter()
        .find(|protocol| protocol.name == Assignor::COOPERATIVE_STICKY)
        .ok_or_else(|| Error::Message("no cooperative-sticky protocol".into()))?;

    assert_eq!(
        Some(Bytes::copy_from_slice(&(-1_i32).to_be_bytes())),
        MemberMetadata::try_from(cooperative.metadata)?
            .subscription
            .user_data
    );
    Ok(())
}

/// Kafka runs `onPartitionsRevoked`, and commits offsets, before it sends the JoinGroup
/// request. The member waits for the application to complete the revocation, and keeps
/// heartbeating meanwhile.
#[test]
fn join_waits_for_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    member.enforce_rebalance(None);
    assert_matches!(member.next_request(now), None);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(_)]
    );

    let due = now + Duration::from_secs(3);
    _ = body::<HeartbeatRequest>(&next_request(&mut member, due)?)?;
    assert_matches!(member.next_request(due), None);

    member.revocation_complete();
    _ = body::<JoinGroupRequest>(&next_request(&mut member, due)?)?;
    Ok(())
}

/// The member joins after the rebalance timeout without the end of the revocation, and
/// raises [`MemberEvent::RevocationTimedOut`] for the partition that it revoked.
/// [`PendingRevocation`] compares this with Kafka.
#[test]
fn join_goes_on_after_the_rebalance_timeout_without_the_revocation() -> Result<(), Error> {
    let now = Instant::now();
    let rebalance_timeout = Duration::from_secs(10);
    let mut member = stable_member(
        MemberConfig {
            max_poll_interval: rebalance_timeout,
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;
    member.enforce_rebalance(None);
    assert_matches!(member.next_request(now), None);

    // The application polls, but does not complete the revocation.
    poll_without_acknowledging(&mut member, now, now + rebalance_timeout)?;

    let timeout = now + rebalance_timeout;
    member.poll(timeout);
    let join = std::iter::from_fn(|| member.next_request(timeout))
        .find_map(|request| body::<JoinGroupRequest>(&request).ok());
    assert!(join.is_some());
    let revoked = partitions(&[(TOPIC1, 0)]);
    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::PartitionsRevoked(first),
            MemberEvent::RevocationTimedOut(timed_out),
        ] if *first == revoked && *timed_out == revoked
    );
    Ok(())
}

/// A revocation that times out names only the partitions that the application has not
/// acknowledged: partition 0, revoked and acknowledged in the first rebalance, is left out of
/// the second's [`MemberEvent::RevocationTimedOut`].
#[test]
fn revocation_timeout_names_only_the_unacknowledged_partitions() -> Result<(), Error> {
    let now = Instant::now();
    let rebalance_timeout = Duration::from_secs(10);
    let mut member = stable_member(
        MemberConfig {
            max_poll_interval: rebalance_timeout,
            heartbeat_interval: Duration::from_secs(20),
            session_timeout: Duration::from_secs(30),
            ..eager()
        },
        &[TOPIC1],
        &[(TOPIC1, 0)],
        now,
    )?;
    member.enforce_rebalance(None);
    assert_matches!(member.next_request(now), None);
    member.revocation_complete();
    join_as_follower(&mut member, now, 2, MEMBER_ID, &[(TOPIC1, 1)])?;
    _ = events(&mut member);

    member.enforce_rebalance(None);
    assert_matches!(member.next_request(now), None);
    let timeout = now + rebalance_timeout;
    member.poll(timeout);
    let join = std::iter::from_fn(|| member.next_request(timeout))
        .find_map(|request| body::<JoinGroupRequest>(&request).ok());
    assert!(join.is_some());

    let revoked = partitions(&[(TOPIC1, 1)]);
    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::PartitionsRevoked(_),
            MemberEvent::RevocationTimedOut(timed_out),
        ] if *timed_out == revoked
    );
    Ok(())
}

/// Polls once a second from `from` until a second before `until`, and sends each request, a
/// heartbeat, without acknowledging the member's revocation.
fn poll_without_acknowledging(
    member: &mut ClassicGroupMember,
    from: Instant,
    until: Instant,
) -> Result<(), Error> {
    let mut at = from;
    while at < until - Duration::from_secs(1) {
        at += Duration::from_secs(1);
        member.poll(at);
        while let Some(request) = member.next_request(at) {
            _ = body::<HeartbeatRequest>(&request)?;
        }
    }
    Ok(())
}
