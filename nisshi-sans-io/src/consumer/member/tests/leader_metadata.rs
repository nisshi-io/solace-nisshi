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

//! How a leader computes the assignment of its group, and watches the metadata of the group's
//! topics.

use super::*;

const OTHER_MEMBER_ID: &str = "consumer-2";

/// A JoinGroup response that makes [`MEMBER_ID`] the leader of `generation_id`, with `members`.
fn leader_joined(
    generation_id: i32,
    protocol: &str,
    members: Vec<JoinGroupResponseMember>,
) -> Body {
    JoinGroupResponse::default()
        .generation_id(generation_id)
        .protocol_type(Some(CONSUMER.into()))
        .protocol_name(Some(protocol.into()))
        .leader(MEMBER_ID.into())
        .member_id(MEMBER_ID.into())
        .members(Some(members))
        .into()
}

/// Returns a member that subscribes to [`TOPIC1`], and is the leader of generation 1 with
/// another member that subscribes to both topics, before it asks for metadata.
fn elected(now: Instant) -> Result<ClassicGroupMember, Error> {
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(leader_joined(
            1,
            Assignor::RANGE,
            vec![
                subscription(MEMBER_ID, &[TOPIC1])?,
                subscription(OTHER_MEMBER_ID, &[TOPIC1, TOPIC2])?,
            ],
        )),
        now,
    );
    Ok(member)
}

/// Returns a member that [`elected`] returns, with its Metadata request in flight.
fn electing(now: Instant) -> Result<(ClassicGroupMember, OutboundRequest), Error> {
    let mut member = elected(now)?;
    let request = next_request_after_revocation(&mut member, now)?;
    _ = body::<MetadataRequest>(&request)?;
    Ok((member, request))
}

/// Returns a stable leader of generation 1, which assigned from [`TOPIC1`] and [`TOPIC2`] with
/// two partitions each, with its events read.
fn stable_leader(now: Instant) -> Result<ClassicGroupMember, Error> {
    let (mut member, request) = electing(now)?;
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 2)]).into()),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);
    assert_eq!(MemberState::Stable, member.state());
    _ = events(&mut member);
    Ok(member)
}

/// Kafka's [`testNormalJoinGroupLeader`]: the leader asks for the metadata of every member's
/// topics, assigns, and sends each member's assignment in its SyncGroup request.
///
/// [`testNormalJoinGroupLeader`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L980-L1015
#[test]
fn leader_assigns_from_fresh_metadata() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;

    assert_eq!(Destination::AnyBroker, request.destination);
    let metadata_request = body::<MetadataRequest>(&request)?;
    assert_eq!(
        vec![Some(TOPIC1.to_owned()), Some(TOPIC2.to_owned())],
        metadata_request
            .topics
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|topic| topic.name.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(Some(true), metadata_request.allow_auto_topic_creation);
    assert!(
        metadata_request
            .topics
            .as_deref()
            .unwrap_or_default()
            .iter()
            .all(|topic| topic.topic_id == Some(NULL_TOPIC_ID))
    );
    assert_eq!(
        BTreeSet::from([TOPIC1.to_owned(), TOPIC2.to_owned()]),
        member.metadata_topics()
    );

    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 1)]).into()),
        now,
    );

    let sync = body::<SyncGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(1, sync.generation_id);
    assert_eq!(MEMBER_ID, sync.member_id);

    let assignments = sync
        .assignments
        .unwrap_or_default()
        .into_iter()
        .map(|assignment| {
            MemberAssignment::try_from(assignment.assignment).map(|decoded| {
                (
                    assignment.member_id,
                    Partition::ungroup(&decoded.assignment.assigned_partitions),
                )
            })
        })
        .collect::<Result<BTreeMap<_, _>, _>>()?;

    assert_eq!(
        BTreeMap::from([
            (MEMBER_ID.to_owned(), partitions(&[(TOPIC1, 0)])),
            (
                OTHER_MEMBER_ID.to_owned(),
                partitions(&[(TOPIC1, 1), (TOPIC2, 0)])
            ),
        ]),
        assignments
    );
    Ok(())
}

/// Kafka's leader keeps asking for fresh metadata until it has it.
#[test]
fn failed_metadata_request_is_retried_after_the_backoff() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;

    member.on_response(request.id, Err(RequestFailure::Disconnected), now);

    assert!(member.coordinator().is_some());
    assert_matches!(member.next_request(now), None);
    let retry_at = now + Duration::from_millis(100);
    _ = body::<MetadataRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
    Ok(())
}

/// Kafka's [`testMetadataChangeTriggersRebalance`] and [`testRebalanceWithMetadataChange`]: the
/// leader rejoins when a topic of the group gains partitions or disappears.
///
/// [`testMetadataChangeTriggersRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1948-L1974
/// [`testRebalanceWithMetadataChange`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1487-L1563
#[test]
fn metadata_change_rejoins_the_leader() -> Result<(), Error> {
    for changed in [
        metadata(&[(TOPIC1, 2), (TOPIC2, 3)]),
        MetadataResponse::default().topics(Some(vec![
            MetadataResponseTopic::default()
                .name(Some(TOPIC2.into()))
                .error_code(ErrorCode::UnknownTopicOrPartition.into()),
        ])),
    ] {
        let now = Instant::now();
        let mut member = stable_leader(now)?;

        driver_metadata(&mut member, &metadata(&[(TOPIC1, 2), (TOPIC2, 2)]));
        assert_matches!(member.next_request(now), None);

        driver_metadata(&mut member, &changed);
        let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
        assert_eq!(Some("cached metadata has changed".into()), join.reason);
    }
    Ok(())
}

/// Kafka's [`rejoinNeededOrPending`]: only the leader watches the metadata.
///
/// [`rejoinNeededOrPending`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L873-L896
#[test]
fn follower_ignores_a_metadata_change() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;

    driver_metadata(&mut member, &metadata(&[(TOPIC1, 2)]));
    driver_metadata(&mut member, &metadata(&[(TOPIC1, 5)]));

    assert_matches!(member.next_request(now), None);
    assert_eq!(
        BTreeSet::from([TOPIC1.to_owned()]),
        member.metadata_topics()
    );
    Ok(())
}

/// Kafka's [`testMetadataRefreshDuringRebalance`], for a change of partitions: metadata that
/// changes after the leader assigned rejoins once the rebalance completes.
///
/// [`testMetadataRefreshDuringRebalance`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinatorTest.java#L1146-L1217
#[test]
fn metadata_change_during_the_rebalance_rejoins_after_it() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 2)]).into()),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;

    driver_metadata(&mut member, &metadata(&[(TOPIC1, 3), (TOPIC2, 2)]));
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsAssigned { .. }]
    );
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(Some("cached metadata has changed".into()), join.reason);
    Ok(())
}

/// Kafka's [`onLeaderElected`] throws an `IllegalStateException` when the coordinator chose a
/// protocol that is not an assignor of the member.
///
/// [`onLeaderElected`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L616-L618
#[test]
fn leader_of_an_unknown_protocol_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(leader_joined(
            1,
            Assignor::ROUND_ROBIN,
            vec![subscription(MEMBER_ID, &[TOPIC1])?],
        )),
        now,
    );

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(MemberError::UnknownProtocol(Some(name))))]
            if name == Assignor::ROUND_ROBIN
    );
    member.poll(now);
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(
        Some("rebalance failed due to IllegalStateException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's [`ConsumerProtocol`] throws a `SchemaException` for a subscription that does not
/// decode, and the leader raises it.
///
/// [`ConsumerProtocol`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerProtocol.java#L215-L231
#[test]
fn subscription_that_does_not_decode_is_fatal() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;
    discover(&mut member, now)?;
    let join = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        join.id,
        Ok(leader_joined(
            1,
            Assignor::RANGE,
            vec![
                JoinGroupResponseMember::default()
                    .member_id(MEMBER_ID.into())
                    .metadata(Bytes::from_static(&[0xff, 0xff])),
            ],
        )),
        now,
    );

    assert_matches!(events(&mut member).as_slice(), [MemberEvent::Fatal(_)]);
    member.poll(now);
    let rejoin = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(
        Some("rebalance failed due to SchemaException".into()),
        rejoin.reason
    );
    Ok(())
}

/// Kafka's leader refreshes its metadata before it assigns, and the refresh throws a
/// `TopicAuthorizationException` for a topic of the group that it may not read. The member
/// fails the join with the topic, instead of assigning without it.
#[test]
fn unauthorized_topic_fails_the_leader_s_join() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;

    let mut response = metadata(&[(TOPIC1, 2), (TOPIC2, 2)]);
    if let Some(topics) = response.topics.as_mut() {
        topics[1].error_code = ErrorCode::TopicAuthorizationFailed.into();
    }
    member.on_response(request.id, Ok(response.into()), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(MemberError::TopicAuthorization(topics)))]
            if *topics == BTreeSet::from([TOPIC2.to_owned()])
    );
    assert_matches!(member.next_request(now), None);
    Ok(())
}

/// A topic that is not valid fails the join with Kafka's `InvalidTopicException`.
#[test]
fn invalid_topic_fails_the_leader_s_join() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;

    let mut response = metadata(&[(TOPIC1, 2), (TOPIC2, 2)]);
    if let Some(topics) = response.topics.as_mut() {
        topics[1].error_code = ErrorCode::InvalidTopicException.into();
    }
    member.on_response(request.id, Ok(response.into()), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::Fatal(Error::Member(MemberError::InvalidTopics(topics)))]
            if *topics == BTreeSet::from([TOPIC2.to_owned()])
    );
    Ok(())
}

/// A leader that leaves its generation while its Metadata request is in flight, here after a
/// heartbeat answered `UNKNOWN_MEMBER_ID`, drops the assignment of that generation: it rejoins,
/// and sends no SyncGroup request without a generation.
#[test]
fn generation_reset_during_metadata_rejoins_instead_of_syncing() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;

    let due = now + Duration::from_secs(3);
    let heartbeat = next_request(&mut member, due)?;
    _ = body::<HeartbeatRequest>(&heartbeat)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        due,
    );
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 2)]).into()),
        due,
    );

    member.poll(due);
    let rejoin = next_request_after_revocation(&mut member, due)?;
    let join = body::<JoinGroupRequest>(&rejoin)?;
    assert_eq!("", join.member_id);
    Ok(())
}

/// The Metadata response of an election that the member left serves no later election: after
/// a reset and a new election, the leader waits for its own Metadata response before it
/// assigns.
#[test]
fn metadata_of_an_earlier_election_is_not_used() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, first) = electing(now)?;

    let due = now + Duration::from_secs(3);
    let heartbeat = next_request(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        due,
    );

    member.poll(due);
    let join = next_request_after_revocation(&mut member, due)?;
    member.on_response(
        join.id,
        Ok(leader_joined(
            2,
            Assignor::RANGE,
            vec![
                subscription(MEMBER_ID, &[TOPIC1])?,
                subscription(OTHER_MEMBER_ID, &[TOPIC1, TOPIC2])?,
            ],
        )),
        due,
    );
    let second = next_request(&mut member, due)?;
    _ = body::<MetadataRequest>(&second)?;

    member.on_response(first.id, Ok(metadata(&[(TOPIC1, 2)]).into()), due);
    assert_matches!(member.next_request(due), None);

    member.on_response(
        second.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 2)]).into()),
        due,
    );
    _ = body::<SyncGroupRequest>(&next_request(&mut member, due)?)?;
    Ok(())
}

/// When the Metadata response of an election that the member left arrives after the next
/// election assigned, the member keeps the newer metadata, so the leader neither rejoins nor
/// gives up its assignment.
#[test]
fn late_metadata_of_an_earlier_election_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, first) = electing(now)?;

    let due = now + Duration::from_secs(3);
    let heartbeat = next_request(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::UnknownMemberId)),
        due,
    );

    member.poll(due);
    let join = next_request_after_revocation(&mut member, due)?;
    member.on_response(
        join.id,
        Ok(leader_joined(
            2,
            Assignor::RANGE,
            vec![
                subscription(MEMBER_ID, &[TOPIC1])?,
                subscription(OTHER_MEMBER_ID, &[TOPIC1, TOPIC2])?,
            ],
        )),
        due,
    );
    let second = next_request(&mut member, due)?;
    member.on_response(
        second.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 2)]).into()),
        due,
    );
    let sync = next_request_after_revocation(&mut member, due)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0), (TOPIC1, 1)])?), due);
    assert_eq!(MemberState::Stable, member.state());
    _ = events(&mut member);

    member.on_response(first.id, Ok(metadata(&[(TOPIC1, 1)]).into()), due);
    member.poll(due);
    assert_eq!(MemberState::Stable, member.state());
    assert_eq!(
        BTreeSet::from([Partition::new(TOPIC1, 0), Partition::new(TOPIC1, 1)]),
        *member.assignment()
    );
    assert_matches!(member.next_request(due), None);
    assert!(events(&mut member).is_empty());
    Ok(())
}

/// When the response to an earlier Metadata request of the driver arrives after the election
/// assigned, the member keeps the election's metadata: the leader assigned from 4 partitions of
/// [`TOPIC1`], and does not rejoin for the driver's 2.
#[test]
fn late_metadata_of_the_driver_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = elected(now)?;
    let earlier = member.new_request_id();
    let request = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 4), (TOPIC2, 2)]).into()),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0), (TOPIC1, 1)])?), now);
    assert_eq!(MemberState::Stable, member.state());
    _ = events(&mut member);

    member.update_metadata(earlier, &metadata(&[(TOPIC1, 2), (TOPIC2, 2)]));
    member.poll(now);

    assert_matches!(member.next_request(now), None);
    assert!(events(&mut member).is_empty());
    assert_eq!(MemberState::Stable, member.state());
    Ok(())
}

/// When a later Metadata response of the driver gives [`TOPIC1`] 4 partitions before the
/// election's response gives it 2, the leader assigns from the election's 2, and rejoins once
/// the rebalance completes, so that the next assignment covers all 4.
#[test]
fn assignment_from_older_metadata_than_the_drivers_rejoins() -> Result<(), Error> {
    let now = Instant::now();
    let (mut member, request) = electing(now)?;
    driver_metadata(&mut member, &metadata(&[(TOPIC1, 4), (TOPIC2, 2)]));
    member.on_response(
        request.id,
        Ok(metadata(&[(TOPIC1, 2), (TOPIC2, 2)]).into()),
        now,
    );
    let sync = next_request_after_revocation(&mut member, now)?;
    member.on_response(sync.id, Ok(synced(&[(TOPIC1, 0)])?), now);

    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::PartitionsAssigned { .. }]
    );
    let join = body::<JoinGroupRequest>(&next_request_after_revocation(&mut member, now)?)?;
    assert_eq!(Some("cached metadata has changed".into()), join.reason);
    Ok(())
}
