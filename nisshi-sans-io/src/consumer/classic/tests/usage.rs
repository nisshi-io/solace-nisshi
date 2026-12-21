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

//! How the consumer checks the calls of its application, and the lag: Kafka's
//! `KafkaConsumerTest`.

use super::*;

/// Kafka's [`testPollWithNoSubscription`] and [`testPollWithEmptyUserAssignment`]: a poll
/// without a subscription or an assignment fails.
///
/// [`testPollWithNoSubscription`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1720-L1725
/// [`testPollWithEmptyUserAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1735-L1741
#[test]
fn poll_without_a_subscription_fails() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::NotSubscribed))
    );

    consumer.assign([], now)?;
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::NotSubscribed))
    );
    Ok(())
}

/// Kafka's [`testSubscriptionOnEmptyTopic`] and [`testAssignOnEmptyTopicInPartition`]: a blank
/// topic is refused.
///
/// [`testSubscriptionOnEmptyTopic`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L477-L483
/// [`testAssignOnEmptyTopicInPartition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L546-L551
#[test]
fn blank_topics_are_refused() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;

    assert_matches!(
        consumer.subscribe([" ".to_owned()], now),
        Err(Error::Consumer(ConsumerError::BlankTopic))
    );
    assert_matches!(
        consumer.assign([Partition::new("", 0)], now),
        Err(Error::Consumer(ConsumerError::BlankTopic))
    );
    Ok(())
}

/// Kafka's [`testSeekNegative`]: a seek to a negative offset is refused.
///
/// [`testSeekNegative`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L514-L521
#[test]
fn negative_seek_is_refused() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    assert_matches!(
        consumer.seek(&tp(0), -1),
        Err(Error::Consumer(ConsumerError::NegativeOffset(-1)))
    );
    assert_matches!(
        consumer.seek(&tp(1), 0),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    assert_matches!(
        consumer.seek_to_end([tp(1)]),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    Ok(())
}

/// Kafka's [`testOperationsBySubscribingConsumerWithDefaultGroupId`]: a consumer without a group
/// cannot subscribe, nor ask the group to rebalance.
///
/// [`testOperationsBySubscribingConsumerWithDefaultGroupId`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L1826-L1850
#[test]
fn consumer_without_a_group_cannot_subscribe() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;

    assert_matches!(
        consumer.subscribe([TOPIC.to_owned()], now),
        Err(Error::Consumer(ConsumerError::NoGroupId))
    );
    assert_matches!(
        consumer.enforce_rebalance(None),
        Err(Error::Consumer(ConsumerError::NoGroupId))
    );
    Ok(())
}

/// A subscription and a manual assignment exclude each other, as in Kafka's
/// `SubscriptionState`.
#[test]
fn subscription_and_assignment_exclude_each_other() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    assert_eq!(BTreeSet::from([TOPIC.to_owned()]), consumer.subscription());

    assert_matches!(
        consumer.assign([tp(0)], now),
        Err(Error::Consumer(
            ConsumerError::SubscriptionsMutuallyExclusive
        ))
    );

    consumer.unsubscribe(now)?;
    consumer.assign([tp(0)], now)?;
    assert!(consumer.subscription().is_empty());
    assert_eq!(BTreeSet::from([tp(0)]), consumer.assignment());
    assert_matches!(
        consumer.subscribe([TOPIC.to_owned()], now),
        Err(Error::Consumer(
            ConsumerError::SubscriptionsMutuallyExclusive
        ))
    );
    Ok(())
}

/// Kafka's [`testCurrentLag`] and [`testListOffsetShouldUpdateSubscriptions`]: the lag needs the
/// end of the partition, which the consumer looks up once when the application asks.
///
/// [`testCurrentLag`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L2456-L2508
/// [`testListOffsetShouldUpdateSubscriptions`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L2512-L2534
#[test]
fn lag_looks_up_the_end_offset_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 10, now)?;

    assert_eq!(None, consumer.current_lag(&tp(0))?);
    assert_eq!(None, consumer.current_lag(&tp(0))?);

    let request = next_request(&mut consumer, now)?;
    let list = body::<ListOffsetsRequest>(&request)?;
    assert_matches!(
        list.topics.as_deref(),
        Some([topic]) if topic.partitions.as_deref().is_some_and(|partitions| {
            partitions.len() == 1 && partitions[0].timestamp == -1
        })
    );
    _ = fetch_request(&mut consumer, now)?;
    assert_matches!(consumer.next_request(now), None);

    consumer.on_response(
        request.id,
        Ok(listed_offsets(&[(0, ErrorCode::None, 25)])),
        now,
    );
    assert_eq!(Some(15), consumer.current_lag(&tp(0))?);
    assert_matches!(
        consumer.current_lag(&tp(1)),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    Ok(())
}

/// Kafka's [`testOffsetIsValidAfterSeek`]: a seek gives a position at once.
///
/// [`testOffsetIsValidAfterSeek`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/KafkaConsumerTest.java#L996-L1011
#[test]
fn seek_gives_a_position_at_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    consumer.seek(&tp(0), 20)?;

    assert_eq!(Some(20), consumer.position(&tp(0))?);
    assert_matches!(
        consumer.position(&tp(3)),
        Err(Error::Consumer(ConsumerError::NotAssigned(_)))
    );
    Ok(())
}

/// The consumer refreshes its metadata every `metadata.max.age.ms`, and after the backoff when
/// a topic is missing from a response.
#[test]
fn metadata_is_refreshed() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    // The paused partition keeps the consumer from fetching.
    consumer.pause([tp(0)])?;
    assert_matches!(consumer.next_request(now), None);

    let refresh = now + Duration::from_secs(300);
    assert_eq!(Some(refresh), consumer.next_deadline());
    answer_metadata(&mut consumer, refresh, &[])?;

    assert_eq!(
        Some(refresh + Duration::from_millis(100)),
        consumer.next_deadline()
    );
    assert_matches!(consumer.next_request(refresh), None);
    answer_metadata(
        &mut consumer,
        refresh + Duration::from_millis(100),
        &[(TOPIC, 4)],
    )?;
    Ok(())
}

/// The consumer raises a topic that the Metadata response refuses with
/// `TOPIC_AUTHORIZATION_FAILED`.
#[test]
fn unauthorized_topic_in_metadata_is_raised() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;

    let request = next_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(MetadataResponse::default()
            .topics(Some(vec![
                MetadataResponseTopic::default()
                    .name(Some(TOPIC.into()))
                    .error_code(ErrorCode::TopicAuthorizationFailed.into()),
            ]))
            .into()),
        now,
    );

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::TopicAuthorization(_)))
    );
    Ok(())
}

/// A failed Metadata request retries after the backoff.
#[test]
fn failed_metadata_request_retries_after_the_backoff() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;

    let request = next_request(&mut consumer, now)?;
    consumer.on_response(request.id, Err(RequestFailure::TimedOut), now);
    assert_matches!(consumer.next_request(now), None);
    answer_metadata(
        &mut consumer,
        now + Duration::from_millis(100),
        &[(TOPIC, 4)],
    )?;
    Ok(())
}

/// The consumer reads a Metadata response only while it waits for it, so a response after its
/// request timed out changes nothing, also for the topics of the member.
#[test]
fn late_metadata_response_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(grouped())?;
    consumer.subscribe([TOPIC.to_owned()], now)?;
    _ = consumer.poll(now)?;

    let requests = std::iter::from_fn(|| consumer.next_request(now)).collect::<Vec<_>>();
    let late = requests
        .iter()
        .find(|request| body::<MetadataRequest>(request).is_ok())
        .ok_or_else(|| Error::Message("no Metadata request".into()))?;

    let timeout = now + Duration::from_secs(30);
    _ = std::iter::from_fn(|| consumer.next_request(timeout)).count();
    consumer.on_response(late.id, Ok(metadata(&[(TOPIC, 4)])), timeout);

    assert!(!consumer.metadata.contains_topic(TOPIC));
    Ok(())
}

/// The consumer treats a broker whose port is not a TCP port as unknown, and fetches nothing
/// from the partitions that it leads.
#[test]
fn broker_with_an_invalid_port_is_ignored() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 0)?;

    let request = next_request(&mut consumer, now)?;
    let mut invalid = MetadataResponse::try_from(metadata(&[(TOPIC, 4)]))?;
    for broker in invalid.brokers.iter_mut().flatten() {
        broker.port = 70_000;
    }
    consumer.on_response(request.id, Ok(invalid.into()), now);

    assert_matches!(consumer.next_request(now), None);
    assert!(consumer.metadata.leader(&tp(0)).is_none());
    Ok(())
}

/// The consumer raises the first error of a Metadata response or of its driver, and keeps it
/// until `poll` raises it.
#[test]
fn first_other_error_is_raised() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;
    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(request.id, Ok(listed_offsets(&[])), now);

    let refresh = now + Duration::from_millis(100);
    let request = next_request(&mut consumer, refresh)?;
    consumer.on_response(
        request.id,
        Ok(MetadataResponse::default()
            .topics(Some(vec![
                MetadataResponseTopic::default()
                    .name(Some(TOPIC.into()))
                    .error_code(ErrorCode::TopicAuthorizationFailed.into()),
            ]))
            .into()),
        refresh,
    );

    assert_matches!(
        consumer.poll(refresh),
        Err(Error::Consumer(ConsumerError::UnexpectedResponse { .. }))
    );
    Ok(())
}

/// The consumer keeps a lookup of the end offset that the application asked for before it had
/// the partition's leader, and sends it once the metadata names the leader.
#[test]
fn lag_asked_for_before_the_metadata_is_looked_up() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;
    consumer.seek(&tp(0), 0)?;
    consumer.pause([tp(0)])?;

    assert_eq!(None, consumer.current_lag(&tp(0))?);
    let request = next_request(&mut consumer, now)?;
    _ = body::<MetadataRequest>(&request)?;
    assert_matches!(consumer.next_request(now), None);

    consumer.on_response(request.id, Ok(metadata(&[(TOPIC, 4)])), now);
    _ = body::<ListOffsetsRequest>(&next_request(&mut consumer, now)?)?;
    Ok(())
}

/// The consumer raises a topic name that the Metadata response refuses as invalid, and does
/// not ask for its metadata again before its next periodic refresh.
#[test]
fn invalid_topic_in_metadata_is_raised_once() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    let invalid = Partition::new("bad/name", 0);
    consumer.assign([invalid.clone()], now)?;

    let request = next_request(&mut consumer, now)?;
    consumer.on_response(
        request.id,
        Ok(MetadataResponse::default()
            .topics(Some(vec![
                MetadataResponseTopic::default()
                    .name(Some(invalid.topic.clone()))
                    .error_code(ErrorCode::InvalidTopicException.into()),
            ]))
            .into()),
        now,
    );

    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::InvalidTopics(topics)))
            if topics == BTreeSet::from([invalid.topic.clone()])
    );
    assert!(consumer.poll(now)?.is_empty());
    assert!(settle(&mut consumer, now + Duration::from_secs(1)).is_empty());
    Ok(())
}

/// A Metadata update before the next periodic refresh, here for the leader of a fetch that
/// failed, leaves out a topic name that the broker refused as invalid. The update does not
/// postpone the periodic refresh, which asks for the name again.
#[test]
fn update_before_the_periodic_refresh_leaves_out_an_invalid_topic() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    let invalid = Partition::new("bad/name", 0);
    consumer.assign([tp(0), invalid.clone()], now)?;

    let request = next_request(&mut consumer, now)?;
    let mut response = MetadataResponse::try_from(metadata(&[(TOPIC, 4)]))?;
    response.topics.get_or_insert_default().push(
        MetadataResponseTopic::default()
            .name(Some(invalid.topic.clone()))
            .error_code(ErrorCode::InvalidTopicException.into()),
    );
    consumer.on_response(request.id, Ok(response.into()), now);
    assert_matches!(
        consumer.poll(now),
        Err(Error::Consumer(ConsumerError::InvalidTopics(_)))
    );
    consumer.seek(&tp(0), 0)?;

    let (fetch, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(fetch.id, Err(RequestFailure::Disconnected), now);

    let later = now + Duration::from_secs(1);
    let requests = settle(&mut consumer, later);
    assert_eq!(vec![vec![TOPIC.to_owned()]], requested_topics(&requests)?);
    for request in requests {
        if matches!(request.body, Body::MetadataRequest(_)) {
            consumer.on_response(request.id, Ok(metadata(&[(TOPIC, 4)])), later);
        }
    }

    // The update for the leader asked for only some topics, so the periodic refresh is still
    // due `metadata.max.age.ms` after the first response.
    let refresh = now + Duration::from_secs(300);
    let requests = settle(&mut consumer, refresh);
    assert!(
        requested_topics(&requests)?
            .iter()
            .any(|topics| topics.contains(&invalid.topic))
    );
    Ok(())
}
