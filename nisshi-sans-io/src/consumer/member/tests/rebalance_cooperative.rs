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

//! How a cooperative member keeps its partitions in a rebalance, and revokes only those that
//! move.

use super::*;

/// A cooperative member keeps its partitions while it rejoins, and sends them as its owned
/// partitions, with the generation in the subscription and in the user data of
/// `cooperative-sticky`.
#[test]
fn cooperative_member_keeps_its_partitions_while_it_rejoins() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0), (TOPIC1, 1)], now)?;

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;

    assert!(events(&mut member).is_empty());
    assert_eq!(
        &partitions(&[(TOPIC1, 0), (TOPIC1, 1)]),
        member.assignment()
    );

    let subscription = first_subscription(&join)?;
    assert_eq!(
        Some(vec![TopicPartition {
            topic: TOPIC1.into(),
            partitions: vec![0, 1],
        }]),
        subscription.owned_partitions
    );
    assert_eq!(Some(1), subscription.generation_id);
    assert_eq!(
        Some(Bytes::from_static(&[0, 0, 0, 1])),
        subscription.user_data
    );
    Ok(())
}

/// Kafka's [`onJoinPrepare`] revokes, before a cooperative member joins, only the partitions of
/// the topics that it no longer subscribes to.
///
/// [`onJoinPrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L795-L809
#[test]
fn subscription_change_revokes_the_partitions_of_dropped_topics() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(
        cooperative(),
        &[TOPIC1, TOPIC2],
        &[(TOPIC1, 0), (TOPIC2, 0)],
        now,
    )?;

    member.subscribe([TOPIC1.to_owned()], now)?;
    assert_matches!(member.next_request(now), None);
    member.revocation_complete();
    let join = next_request(&mut member, now)?;

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsRevoked(revoked)] if *revoked == partitions(&[(TOPIC2, 0)])
    );
    assert_eq!(&partitions(&[(TOPIC1, 0)]), member.assignment());
    assert_eq!(
        Some("subscription has changed".into()),
        body::<JoinGroupRequest>(&join)?.reason
    );
    Ok(())
}

/// Kafka's [`testRejoinGroup`], for the cooperative protocol: an assignment without an owned
/// partition revokes it after the SyncGroup response, and the member rejoins at once.
///
/// [`testRejoinGroup`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L2256-L2286
#[test]
fn partition_that_moves_is_revoked_after_the_assignment() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0), (TOPIC1, 1)], now)?;

    member.enforce_rebalance(None);
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(joined(
            2,
            MEMBER_ID,
            LEADER_ID,
            Assignor::COOPERATIVE_STICKY,
        )),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    // The member sends the follow-up JoinGroup request only after the revocation.
    assert_matches!(member.next_request(now), None);

    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::PartitionsRevoked(revoked),
            MemberEvent::PartitionsAssigned { added, assignment },
        ] if *revoked == partitions(&[(TOPIC1, 1)])
            && added.is_empty()
            && *assignment == partitions(&[(TOPIC1, 0)])
    );

    let rejoin = next_request_after_revocation(&mut member, now)?;
    assert_eq!(
        Some("need to revoke partitions and re-join".into()),
        body::<JoinGroupRequest>(&rejoin)?.reason
    );
    assert_eq!(
        Some(vec![TopicPartition {
            topic: TOPIC1.into(),
            partitions: vec![0],
        }]),
        first_subscription(&rejoin)?.owned_partitions
    );
    Ok(())
}

/// A cooperative member whose generation was reset loses its partitions when it rejoins, as an
/// eager one does.
#[test]
fn reset_generation_loses_the_partitions() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    let due = now + Duration::from_secs(3);
    let heartbeat = next_request_after_revocation(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        due,
    );
    // The member waits for the application to handle the lost partitions.
    assert_matches!(member.next_request(due), None);
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)])
    );
    member.revocation_complete();
    let join = next_request(&mut member, due)?;
    assert_eq!(
        Some(Vec::new()),
        first_subscription(&join)?.owned_partitions
    );
    Ok(())
}

/// Kafka's [`testPrepareJoinAndRejoinAfterFailedRebalance`]: after a failed rebalance resets
/// the generation, the member gives up its partitions as lost, and rejoins without owned
/// partitions. An unknown member id also drops the member id, and an illegal generation keeps
/// it.
///
/// [`testPrepareJoinAndRejoinAfterFailedRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L3520-L3567
#[test]
fn failed_rebalance_loses_the_partitions_and_rejoins() -> Result<(), Error> {
    for (in_sync, error, member_id) in [
        (false, ErrorCode::UnknownMemberId, ""),
        (true, ErrorCode::IllegalGeneration, MEMBER_ID),
    ] {
        let now = Instant::now();
        let mut member = stable_member(cooperative(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
        member.enforce_rebalance(None);
        let join = next_request(&mut member, now)?;

        if in_sync {
            member.on_response(
                join.id,
                Ok(joined(
                    2,
                    MEMBER_ID,
                    LEADER_ID,
                    Assignor::COOPERATIVE_STICKY,
                )),
                now,
            );
            let sync = next_request(&mut member, now)?;
            member.on_response(sync.id, Ok(sync_error(error)), now);
        } else {
            member.on_response(join.id, Ok(join_error(error, "")), now);
        }

        assert_matches!(member.next_request(now), None, "{error:?}");
        assert_matches!(
            events(&mut member).as_slice(),
            [MemberEvent::PartitionsLost(lost)] if *lost == partitions(&[(TOPIC1, 0)]),
            "{error:?}"
        );

        member.revocation_complete();
        let rejoin = next_request(&mut member, now)?;
        assert_eq!(
            member_id,
            body::<JoinGroupRequest>(&rejoin)?.member_id,
            "{error:?}"
        );
        assert_eq!(
            Some(Vec::new()),
            first_subscription(&rejoin)?.owned_partitions,
            "{error:?}"
        );
    }
    Ok(())
}
