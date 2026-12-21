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

//! When the consumer asks its driver to call it again: after each step that sends every
//! request, the next deadline is in the future, so a driver never calls the consumer again at
//! once without a request to send.

use super::*;

/// A Metadata response for [`TOPIC`] with 4 partitions and no leader.
fn leaderless() -> Body {
    MetadataResponse::default()
        .brokers(Some(Vec::new()))
        .topics(Some(vec![
            MetadataResponseTopic::default()
                .name(Some(TOPIC.into()))
                .topic_id(Some([1; 16]))
                .partitions(Some(
                    (0..4)
                        .map(|index| {
                            MetadataResponsePartition::default()
                                .partition_index(index)
                                .leader_id(-1)
                        })
                        .collect(),
                )),
        ]))
        .into()
}

/// Answers each of `requests` that is a `T` with `response`.
fn answer<T>(
    consumer: &mut ClassicConsumer,
    requests: &[OutboundRequest],
    now: Instant,
    response: Body,
) where
    T: TryFrom<Body, Error = Error>,
{
    for request in requests {
        if body::<T>(request).is_ok() {
            consumer.on_response(request.id, Ok(response.clone()), now);
        }
    }
}

/// A lookup of committed offsets that retries after a backoff leaves no deadline in the past.
#[test]
fn committed_offset_retry_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let (mut consumer, request) = joined(grouped(), &[0], now)?;
    let request = request.ok_or_else(|| Error::Message("no OffsetFetch request".into()))?;
    consumer.on_response(
        request.id,
        Ok(committed_offsets(ErrorCode::CoordinatorLoadInProgress, &[])),
        now,
    );
    assert!(settle(&mut consumer, now).is_empty());

    let retry = now + Duration::from_secs(1);
    let requests = settle(&mut consumer, retry);
    answer::<OffsetFetchRequest>(
        &mut consumer,
        &requests,
        retry,
        committed_offsets(ErrorCode::None, &[(0, ErrorCode::None, 5)]),
    );
    _ = settle(&mut consumer, retry);
    assert_eq!(Some(5), consumer.position(&tp(0))?);
    Ok(())
}

/// A reset that waits for the leader of its partition leaves no deadline in the past, also
/// after its retry time has passed.
#[test]
fn reset_without_a_leader_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = assigned(manual(), &[0], now)?;

    let requests = settle(&mut consumer, now);
    answer::<ListOffsetsRequest>(
        &mut consumer,
        &requests,
        now,
        listed_offsets(&[(0, ErrorCode::LeaderNotAvailable, -1)]),
    );
    assert!(settle(&mut consumer, now).is_empty());

    // The Metadata request comes before the retry of the reset, and its response names no
    // leader, so the retry time of the reset passes while the partition has no leader.
    let refresh = now + Duration::from_millis(100);
    let request = next_request(&mut consumer, refresh)?;
    _ = body::<MetadataRequest>(&request)?;
    consumer.on_response(request.id, Ok(leaderless()), refresh);

    for at in [refresh, refresh + Duration::from_millis(100)] {
        let requests = settle(&mut consumer, at);
        answer::<MetadataRequest>(&mut consumer, &requests, at, leaderless());
        assert!(
            requests
                .iter()
                .all(|request| body::<ListOffsetsRequest>(request).is_err())
        );
    }
    Ok(())
}

/// A partition without a leader asks for metadata at each fetch step, and its Metadata request
/// in flight leaves no deadline in the past.
#[test]
fn metadata_in_flight_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;
    let requests = settle(&mut consumer, now);
    answer::<MetadataRequest>(&mut consumer, &requests, now, leaderless());
    consumer.seek(&tp(0), 0)?;

    let refresh = now + Duration::from_millis(100);
    let requests = settle(&mut consumer, refresh);
    assert!(
        requests
            .iter()
            .any(|request| body::<MetadataRequest>(request).is_ok())
    );
    _ = settle(&mut consumer, refresh + Duration::from_millis(100));
    Ok(())
}

/// A broker that the consumer backs off from, after a failed fetch, leaves no deadline in the
/// past.
#[test]
fn backoff_of_a_broker_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    let requests = settle(&mut consumer, now);
    for request in &requests {
        consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);
    }
    assert!(settle(&mut consumer, now).is_empty());

    let retry = now + Duration::from_millis(100);
    let requests = settle(&mut consumer, retry);
    assert!(
        requests
            .iter()
            .any(|request| body::<FetchRequest>(request).is_ok())
    );
    answer::<MetadataRequest>(&mut consumer, &requests, retry, metadata(&[(TOPIC, 4)]));
    _ = settle(&mut consumer, retry);
    Ok(())
}

/// A commit that retries after a backoff leaves no deadline in the past once it has sent its
/// retry.
#[test]
fn commit_retry_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = consuming(grouped(), &[0], now)?;
    consumer.pause([tp(0)])?;
    _ = consumer.commit_sync(
        Some(BTreeMap::from([(tp(0), OffsetAndMetadata::new(1))])),
        None,
        now,
    )?;

    let requests = settle(&mut consumer, now);
    answer::<crate::OffsetCommitRequest>(
        &mut consumer,
        &requests,
        now,
        commit_response(&[(0, ErrorCode::CoordinatorLoadInProgress)]),
    );
    assert!(settle(&mut consumer, now).is_empty());

    let retry = now + Duration::from_secs(1);
    assert!(
        settle(&mut consumer, retry)
            .iter()
            .any(|request| body::<crate::OffsetCommitRequest>(request).is_ok())
    );
    Ok(())
}

/// An auto-commit that is due waits for `poll`, so it leaves no deadline in the past for a
/// driver that calls only `next_request`.
#[test]
fn due_auto_commit_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = grouped();
    config.enable_auto_commit = true;
    let mut consumer = consuming(config, &[0], now)?;
    consumer.pause([tp(0)])?;

    let due = now + Duration::from_secs(6);
    _ = settle(&mut consumer, due);
    assert!(consumer.next_auto_commit().is_some_and(|at| at <= due));
    Ok(())
}

/// Metadata that expires during the backoff after its last refresh leaves no deadline before
/// the backoff ends, as the consumer refreshes it only then.
#[test]
fn metadata_expiry_during_the_backoff_leaves_no_past_deadline() -> Result<(), Error> {
    let now = Instant::now();
    let config = ConsumerConfig {
        metadata_max_age: Duration::from_millis(10),
        ..manual()
    };
    let mut consumer = positioned(config, &[0], 0, now)?;
    let requests = settle(&mut consumer, now);
    assert!(
        requests
            .iter()
            .any(|request| body::<FetchRequest>(request).is_ok())
    );

    let expired = now + Duration::from_millis(10);
    assert!(settle(&mut consumer, expired).is_empty());

    let allowed = now + Duration::from_millis(100);
    assert!(
        settle(&mut consumer, allowed)
            .iter()
            .any(|request| body::<MetadataRequest>(request).is_ok())
    );
    Ok(())
}

/// The backoff of a broker grows with each failed request to it, also after a backoff has
/// passed, until a request to it succeeds, as Kafka keeps the count of failed connections.
#[test]
fn backoff_of_a_broker_grows_until_a_request_succeeds() -> Result<(), Error> {
    let now = Instant::now();
    let mut consumer = positioned(manual(), &[0], 0, now)?;

    // reconnect.backoff.ms is 50 ms: the first backoff is at most 60 ms, with its jitter, and
    // the second at least 80 ms.
    let (request, _) = fetch_request(&mut consumer, now)?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), now);

    let retry = now + Duration::from_millis(60);
    let (request, _) = fetch_request(&mut consumer, retry)?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), retry);

    let requests = settle(&mut consumer, retry + Duration::from_millis(70));
    assert!(
        !requests
            .iter()
            .any(|request| body::<FetchRequest>(request).is_ok()),
        "{requests:?}"
    );

    // A Metadata response without the broker forgets its backoff, so the next failure backs
    // off by the first delay again.
    let metadata_request = requests
        .iter()
        .find(|request| body::<MetadataRequest>(request).is_ok())
        .ok_or_else(|| Error::Message("no Metadata request".into()))?;
    let refreshed = retry + Duration::from_millis(70);
    consumer.on_response(
        metadata_request.id,
        Ok(MetadataResponse::default().brokers(Some(Vec::new())).into()),
        refreshed,
    );
    let known = refreshed + Duration::from_millis(100);
    answer_metadata(&mut consumer, known, &[(TOPIC, 4)])?;
    let (request, _) = fetch_request(&mut consumer, known)?;
    consumer.on_response(request.id, Err(RequestFailure::Disconnected), known);
    assert!(
        settle(&mut consumer, known + Duration::from_millis(60))
            .iter()
            .any(|request| body::<FetchRequest>(request).is_ok())
    );
    Ok(())
}

/// With a request timeout and a retry backoff of zero, the consumer sends a Metadata request at
/// 0 µs and waits for its millisecond, so it sends nothing at 100 µs. The response comes at
/// 200 µs, and the consumer then sends a second Metadata request, which the reset asked for
/// while the first was in flight, and one ListOffsets request to reset the partition. It
/// resends neither at 300 µs. The driver sees the same millisecond as each request's timeout.
#[test]
fn zero_timeouts_resend_no_request_within_its_millisecond() -> Result<(), Error> {
    let now = Instant::now();
    let mut config = manual();
    config.member.request_timeout = Duration::ZERO;
    config.member.retry_backoff = Duration::ZERO;
    config.member.retry_backoff_max = Duration::ZERO;
    let mut consumer = ClassicConsumer::new(config)?;
    consumer.assign([tp(0)], now)?;

    let request = next_request(&mut consumer, now)?;
    _ = body::<MetadataRequest>(&request)?;
    assert_eq!(Duration::from_millis(1), request.timeout);
    assert_matches!(consumer.next_request(now), None);
    // A real clock moves on between two steps of a driver; the request still waits for its
    // millisecond.
    assert_matches!(
        consumer.next_request(now + Duration::from_micros(100)),
        None
    );
    assert_eq!(
        Some(now + Duration::from_millis(1)),
        consumer.next_deadline()
    );

    let answered = now + Duration::from_micros(200);
    consumer.on_response(request.id, Ok(metadata(&[(TOPIC, 1)])), answered);
    let requests = std::iter::from_fn(|| consumer.next_request(answered))
        .take(10)
        .collect::<Vec<_>>();
    assert_matches!(
        requests.as_slice(),
        [metadata, reset]
            if body::<MetadataRequest>(metadata).is_ok()
                && body::<ListOffsetsRequest>(reset).is_ok(),
        "{requests:?}"
    );
    assert!(
        requests
            .iter()
            .all(|request| request.timeout == Duration::from_millis(1))
    );
    assert_matches!(
        consumer.next_request(answered + Duration::from_micros(100)),
        None
    );
    Ok(())
}

/// The consumer forgets each request that it abandoned once the request's own deadline has
/// passed, so a driver that never reads [`ClassicConsumer::next_abandoned`] does not make the
/// consumer keep them all.
#[test]
fn abandoned_requests_are_forgotten_after_their_deadline() -> Result<(), Error> {
    let mut now = Instant::now();
    let mut consumer = ClassicConsumer::new(manual())?;
    consumer.assign([tp(0)], now)?;

    // Every request times out, one minute after the next, as no response ever comes.
    for _ in 0..1_000 {
        now += Duration::from_secs(60);
        _ = consumer.poll(now);
        while consumer.next_request(now).is_some() {}
        _ = events(&mut consumer);
    }

    let abandoned = std::iter::from_fn(|| consumer.next_abandoned()).count();
    assert!(
        abandoned <= 2,
        "the consumer kept {abandoned} abandoned requests"
    );
    Ok(())
}
