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

//! How a member finds its coordinator.

use super::*;

#[test]
fn find_coordinator_asks_any_broker_for_the_group() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    let find = body::<FindCoordinatorRequest>(&request)?;

    assert_eq!(Destination::AnyBroker, request.destination);
    assert_eq!(Duration::from_secs(30), request.timeout);
    assert_eq!(Some(GROUP_ID.to_owned()), find.key);
    assert_eq!(Some(0), find.key_type);
    assert_eq!(Some(vec![GROUP_ID.to_owned()]), find.coordinator_keys);
    Ok(())
}

/// Kafka's [`testLookupCoordinator`]: one lookup at a time.
///
/// [`testLookupCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L1279-L1303
#[test]
fn one_lookup_at_a_time() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    assert_matches!(member.next_request(now), None);

    member.on_response(request.id, Ok(found_coordinator(ErrorCode::None)), now);

    assert_eq!(
        Some(&Coordinator {
            node_id: COORDINATOR_NODE_ID,
            host: "localhost".into(),
            port: 9092,
        }),
        member.coordinator()
    );
    Ok(())
}

/// A lookup with a request timeout and a retry backoff of zero does not expire at the instant
/// that it was sent, so the member sends no second lookup at that instant, and waits for the
/// response, as Kafka expires a request only once more time than its timeout has passed.
#[test]
fn zero_timeouts_send_one_lookup_at_an_instant() -> Result<(), Error> {
    let now = Instant::now();
    let config = MemberConfig {
        request_timeout: Duration::ZERO,
        retry_backoff: Duration::ZERO,
        retry_backoff_max: Duration::ZERO,
        ..eager()
    };
    let mut member = subscribed_member(config, &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    // The driver sees the same millisecond, so it does not time the lookup out sooner.
    assert_eq!(Duration::from_millis(1), request.timeout);
    assert_matches!(member.next_request(now), None);
    // A real clock moves on between two steps of a driver; the request still waits for its
    // millisecond.
    assert_matches!(member.next_request(now + Duration::from_micros(100)), None);
    assert_eq!(Some(now + Duration::from_millis(1)), member.next_deadline());

    member.on_response(request.id, Ok(found_coordinator(ErrorCode::None)), now);
    assert!(member.coordinator().is_some());
    Ok(())
}

/// Kafka's [`testCoordinatorDiscoveryExponentialBackoff`]: retries at 10, 20, 40 and 80 ms,
/// each within the jitter.
///
/// [`testCoordinatorDiscoveryExponentialBackoff`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinatorTest.java#L263-L291
#[test]
fn discovery_backs_off_exponentially() -> Result<(), Error> {
    let start = Instant::now();
    let mut member = subscribed_member(
        MemberConfig {
            retry_backoff: Duration::from_millis(10),
            retry_backoff_max: Duration::from_millis(100),
            ..eager()
        },
        &[TOPIC1],
        start,
    )?;

    let mut now = start;
    for attempt in 0..4 {
        let request = next_request_after_revocation(&mut member, now)?;
        _ = body::<FindCoordinatorRequest>(&request)?;
        member.on_response(request.id, Err(RequestFailure::Disconnected), now);
        assert_matches!(member.next_request(now), None);

        let backoff = Duration::from_millis(10 * 2u64.pow(attempt));
        let retry_at = member
            .next_deadline()
            .ok_or_else(|| Error::Message("no retry".into()))?;
        assert!(retry_at >= now + backoff.mul_f64(0.8), "{attempt}");
        assert!(retry_at <= now + backoff.mul_f64(1.2), "{attempt}");

        now = retry_at;
        member.poll(now);
    }

    discover(&mut member, now)?;
    assert!(member.coordinator().is_some());

    // The lower and upper bounds of Kafka's test: the sum of the four backoffs within the
    // jitter.
    let elapsed = now - start;
    assert!(elapsed >= Duration::from_millis(120), "{elapsed:?}");
    assert!(elapsed <= Duration::from_millis(180), "{elapsed:?}");
    Ok(())
}

#[test]
fn retriable_error_backs_off() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        request.id,
        Ok(found_coordinator(ErrorCode::CoordinatorNotAvailable)),
        now,
    );

    assert!(events(&mut member).is_empty());
    assert_matches!(member.next_request(now), None);
    assert!(
        member
            .next_deadline()
            .is_some_and(|retry_at| retry_at > now)
    );
    Ok(())
}

/// Kafka's [`FindCoordinatorResponseHandler`] raises a group authorization failure, and every
/// other error that is not retriable, out of `poll`.
///
/// [`FindCoordinatorResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L915-L961
#[test]
fn error_that_is_not_retriable_is_fatal() -> Result<(), Error> {
    for error in [
        ErrorCode::GroupAuthorizationFailed,
        ErrorCode::InvalidRequest,
    ] {
        let now = Instant::now();
        let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

        let request = next_request_after_revocation(&mut member, now)?;
        member.on_response(request.id, Ok(found_coordinator(error)), now);

        assert_matches!(
            events(&mut member).as_slice(),
            [
                MemberEvent::CoordinatorLookupFailed(Error::Member(MemberError::Response {
                    error: failed,
                    ..
                })),
                MemberEvent::Fatal(Error::Member(MemberError::Response { error: raised, .. })),
            ] if *failed == error && *raised == error
        );
        assert_eq!(None, member.coordinator());
    }
    Ok(())
}

/// After a fatal error, the member continues only once the application polls again.
#[test]
fn member_waits_for_a_poll_after_a_fatal_error() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        request.id,
        Ok(found_coordinator(ErrorCode::GroupAuthorizationFailed)),
        now,
    );
    let retry_at = member
        .next_deadline()
        .ok_or_else(|| Error::Message("no retry".into()))?;

    assert_matches!(member.next_request(retry_at), None);

    member.poll(retry_at);
    _ = body::<FindCoordinatorRequest>(&next_request_after_revocation(&mut member, retry_at)?)?;
    Ok(())
}

/// Kafka's [`FindCoordinatorResponseHandler`] raises an `IllegalStateException` for a response
/// that does not hold exactly one coordinator.
///
/// [`FindCoordinatorResponseHandler`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L920-L925
#[test]
fn response_without_exactly_one_coordinator_is_fatal() -> Result<(), Error> {
    for count in [0, 2] {
        let now = Instant::now();
        let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

        let request = next_request_after_revocation(&mut member, now)?;
        member.on_response(
            request.id,
            Ok(FindCoordinatorResponse::default()
                .coordinators(Some(vec![FoundCoordinator::default(); count]))
                .into()),
            now,
        );

        assert_matches!(
            events(&mut member).as_slice(),
            [
                MemberEvent::CoordinatorLookupFailed(Error::Member(
                    MemberError::CoordinatorCount(failed)
                )),
                MemberEvent::Fatal(Error::Member(MemberError::CoordinatorCount(found))),
            ] if *failed == count && *found == count
        );
        assert_eq!(None, member.coordinator());
    }
    Ok(())
}

/// A response before version 4 names the coordinator in fields of the response itself, which
/// Kafka's [`FindCoordinatorResponse`] reads as a list of one.
///
/// [`FindCoordinatorResponse`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/FindCoordinatorResponse.java#L125-L138
#[test]
fn response_before_version_4_names_the_coordinator_in_its_own_fields() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    member.on_response(
        request.id,
        Ok(FindCoordinatorResponse::default()
            .error_code(Some(0))
            .node_id(Some(7))
            .host(Some("broker".into()))
            .port(Some(9093))
            .into()),
        now,
    );

    assert_eq!(
        Some(&Coordinator {
            node_id: 7,
            host: "broker".into(),
            port: 9093,
        }),
        member.coordinator()
    );
    Ok(())
}

#[test]
fn lookup_that_times_out_backs_off() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    assert_eq!(Some(now + request.timeout), member.next_deadline());

    let later = now + request.timeout;
    member.poll(later);
    assert_matches!(member.next_request(later), None);
    assert!(
        member
            .next_deadline()
            .is_some_and(|retry_at| retry_at > later)
    );

    member.on_response(request.id, Ok(found_coordinator(ErrorCode::None)), later);
    assert_eq!(None, member.coordinator());
    Ok(())
}

/// Four lookups fail with GROUP_AUTHORIZATION_FAILED, and a fifth with a response that names no
/// coordinator, and the driver reads no event and the application does not poll between them.
/// The member queues one `CoordinatorLookupFailed`, with the fifth error, and one `Fatal`, with
/// the first, as Kafka throws one error out of each `poll`. After the
/// driver reads them, the next failure raises `CoordinatorLookupFailed` again, and no `Fatal`
/// until the application polls.
#[test]
fn repeated_fatal_lookups_queue_one_event_of_each_kind() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = stable_member(eager(), &[TOPIC1], &[(TOPIC1, 0)], now)?;
    let due = now + Duration::from_secs(3);
    let heartbeat = next_request(&mut member, due)?;
    member.on_response(
        heartbeat.id,
        Ok(heartbeat_response(ErrorCode::NotCoordinator)),
        due,
    );

    let mut at = due;
    for _ in 0..4 {
        at = deny_lookup(&mut member, at)?;
    }
    let request = next_request(&mut member, at)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    member.on_response(
        request.id,
        Ok(FindCoordinatorResponse::default()
            .coordinators(Some(vec![]))
            .into()),
        at,
    );

    assert_matches!(
        events(&mut member).as_slice(),
        [
            MemberEvent::CoordinatorLookupFailed(Error::Member(MemberError::CoordinatorCount(0))),
            MemberEvent::Fatal(Error::Member(MemberError::Response {
                api: "FindCoordinator",
                error: ErrorCode::GroupAuthorizationFailed,
            })),
        ]
    );

    let at = member
        .next_deadline()
        .ok_or_else(|| Error::Message("no retry".into()))?;
    _ = deny_lookup(&mut member, at)?;
    assert_matches!(
        events(&mut member).as_slice(),
        [MemberEvent::CoordinatorLookupFailed(_)]
    );
    Ok(())
}

/// A response that the driver delivers after its request's timeout, but before the member
/// next expires its requests, still counts, as Kafka's client handles the responses that it
/// read before it fails the requests that timed out.
#[test]
fn response_delivered_before_expiry_processing_counts() -> Result<(), Error> {
    let now = Instant::now();
    let mut member = subscribed_member(eager(), &[TOPIC1], now)?;

    let request = next_request_after_revocation(&mut member, now)?;
    let late = now + request.timeout + Duration::from_millis(1);
    member.on_response(request.id, Ok(found_coordinator(ErrorCode::None)), late);

    assert!(member.coordinator().is_some());
    Ok(())
}

/// Answers the member's next request, a coordinator lookup at `at`, with
/// GROUP_AUTHORIZATION_FAILED, and returns when the member looks up the coordinator again.
fn deny_lookup(member: &mut ClassicGroupMember, at: Instant) -> Result<Instant, Error> {
    let request = next_request(member, at)?;
    _ = body::<FindCoordinatorRequest>(&request)?;
    member.on_response(
        request.id,
        Ok(found_coordinator(ErrorCode::GroupAuthorizationFailed)),
        at,
    );
    member
        .next_deadline()
        .ok_or_else(|| Error::Message("no retry".into()))
}
