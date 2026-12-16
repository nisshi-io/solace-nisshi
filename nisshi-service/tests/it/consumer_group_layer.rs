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

//! [`ConsumerGroupLayer`] sends the session and rebalance timeouts that it is given, and paces
//! its heartbeats by the interval that it is given.
//!
//! Each request passes through [`FrameBytesLayer`] and is decoded again by [`Recorder`], so the
//! tests read what a broker reads at the version that the layer sends.

use std::{
    assert_matches, mem,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use nisshi_sans_io::{
    ApiKey as _, Body, BytesInput, Error as ProtocolError, ErrorCode, Frame, Header,
    HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse, MetadataResponse,
    SyncGroupRequest, SyncGroupResponse, consumer::MemberAssignment,
};
use nisshi_service::{
    ConsumerGroupLayer, ConsumerGroupService, Error, FrameBytesLayer, FrameBytesService,
    routable_max_version,
};
use rama::{Layer as _, Service};
use tokio::time::Instant;

/// Records when the consumer sends each request and assigns it a follower role.
#[derive(Clone, Default)]
struct Recorder {
    requests: Arc<Mutex<Vec<(Instant, Frame)>>>,
    next_error: Arc<Mutex<ErrorCode>>,
}

impl Recorder {
    fn requests(&self) -> Vec<(Instant, Frame)> {
        self.requests.lock().unwrap().clone()
    }

    fn fail_next_request(&self, error: ErrorCode) {
        *self.next_error.lock().unwrap() = error;
    }
}

impl Service<BytesInput> for Recorder {
    type Output = Bytes;
    type Error = Error;

    async fn serve(&self, input: BytesInput) -> Result<Bytes, Error> {
        let frame = Frame::request_from_bytes(input.bytes)?;
        let api_key = frame.api_key()?;
        let api_version = frame.api_version()?;
        let correlation_id = frame.correlation_id()?;
        self.requests.lock().unwrap().push((Instant::now(), frame));
        let error = mem::take(&mut *self.next_error.lock().unwrap());

        let body: Body = match api_key {
            JoinGroupRequest::KEY => JoinGroupResponse::default()
                .throttle_time_ms(Some(0))
                .error_code(error.into())
                .generation_id(3)
                .member_id("me".into())
                .leader("leader".into())
                .protocol_name(Some("range".into()))
                .protocol_type(Some("consumer".into()))
                .skip_assignment(Some(false))
                .members(Some(vec![]))
                .into(),
            SyncGroupRequest::KEY => SyncGroupResponse::default()
                .error_code(error.into())
                .assignment(Bytes::try_from(&MemberAssignment::default())?)
                .throttle_time_ms(Some(0))
                .into(),
            HeartbeatRequest::KEY => HeartbeatResponse::default()
                .error_code(error.into())
                .throttle_time_ms(Some(0))
                .into(),
            other => return Err(Error::Message(format!("unexpected api key {other}"))),
        };

        Frame::response(
            Header::Response { correlation_id },
            body,
            api_key,
            api_version,
        )
        .map_err(Into::into)
    }
}

type Consumer = ConsumerGroupService<FrameBytesService<Recorder>>;

fn consumer(layer: ConsumerGroupLayer) -> (Consumer, Recorder) {
    let recorder = Recorder::default();
    let service = (layer, FrameBytesLayer).into_layer(recorder.clone());
    (service, recorder)
}

fn layer() -> ConsumerGroupLayer {
    ConsumerGroupLayer::new("g", ["t"], MetadataResponse::default())
}

/// Sends the consumer's first JoinGroup and returns the request as the broker decoded it.
async fn first_join(layer: ConsumerGroupLayer) -> Result<(i16, JoinGroupRequest), Error> {
    let (consumer, recorder) = consumer(layer);
    _ = consumer.serve(None).await?;

    let (_, frame) = recorder.requests().remove(0);
    let api_version = frame.api_version()?;
    let request = JoinGroupRequest::try_from(frame.body)?;
    Ok((api_version, request))
}

async fn join_and_sync(consumer: &Consumer) -> Result<Body, Error> {
    let join = consumer.serve(None).await?;
    consumer.serve(Some(join)).await
}

async fn assert_heartbeat_timing(
    layer: ConsumerGroupLayer,
    expected_wait: Duration,
) -> Result<(), Error> {
    let (consumer, recorder) = consumer(layer);
    let start = Instant::now();
    let mut expected = vec![
        (start, JoinGroupRequest::KEY),
        (start, SyncGroupRequest::KEY),
    ];
    let mut reply = join_and_sync(&consumer).await?;

    for index in 0..3 {
        expected.push((start + expected_wait * index, HeartbeatRequest::KEY));
        let before = Instant::now();
        reply = consumer.serve(Some(reply)).await?;
        assert_eq!(expected_wait, before.elapsed());
    }

    let sent = recorder
        .requests()
        .iter()
        .map(|(at, frame)| Ok((*at, frame.api_key()?)))
        .collect::<Result<Vec<_>, Error>>()?;
    assert_eq!(expected, sent);
    Ok(())
}

#[tokio::test]
async fn join_group_carries_the_session_timeout_it_is_given() -> Result<(), Error> {
    let (api_version, request) =
        first_join(layer().session_timeout(Some(Duration::from_secs(45)))).await?;

    assert_eq!(
        routable_max_version(JoinGroupRequest::KEY),
        Some(api_version)
    );
    assert_eq!(45_000, request.session_timeout_ms);
    Ok(())
}

#[tokio::test]
async fn join_group_carries_the_rebalance_timeout_it_is_given() -> Result<(), Error> {
    let (api_version, request) =
        first_join(layer().rebalance_timeout(Some(Duration::from_secs(300)))).await?;

    // JoinGroup v0 has no rebalance timeout field, and the broker then uses the session timeout.
    assert!(api_version >= 1, "JoinGroup v{api_version}");
    assert_eq!(Some(300_000), request.rebalance_timeout_ms);
    Ok(())
}

#[tokio::test]
async fn join_group_carries_the_defaults_when_no_timeout_is_set() -> Result<(), Error> {
    let (_, request) = first_join(layer()).await?;

    assert_eq!(10_000, request.session_timeout_ms);
    assert_eq!(Some(60_000), request.rebalance_timeout_ms);
    Ok(())
}

#[tokio::test]
async fn rejected_session_timeout_returns_the_broker_error_without_retrying() -> Result<(), Error> {
    let (consumer, recorder) = consumer(layer().session_timeout(Some(Duration::from_secs(5))));
    recorder.fail_next_request(ErrorCode::InvalidSessionTimeout);
    let reply = consumer.serve(None).await?;

    assert_matches!(
        consumer.serve(Some(reply)).await,
        Err(Error::Protocol(ProtocolError::ApiError(
            ErrorCode::InvalidSessionTimeout
        )))
    );
    assert_eq!(1, recorder.requests().len());
    assert_eq!(
        Some(&1),
        consumer.errors()?.get(&ErrorCode::InvalidSessionTimeout)
    );
    Ok(())
}

#[tokio::test]
async fn oversized_timeouts_fail_before_join_group() {
    let oversized = Some(Duration::from_millis(i32::MAX as u64 + 1));
    for layer in [
        layer().session_timeout(oversized),
        layer().rebalance_timeout(oversized),
    ] {
        let (consumer, recorder) = consumer(layer);
        assert_matches!(
            consumer.serve(None).await,
            Err(Error::Protocol(ProtocolError::TryFromInt(_)))
        );
        assert!(recorder.requests().is_empty());
    }
}

#[tokio::test]
async fn heartbeat_interval_must_be_shorter_than_the_session_before_join_group() {
    let session = Some(Duration::from_secs(20));
    for layer in [
        layer().session_timeout(session).heartbeat_interval(session),
        layer().heartbeat_interval(session).session_timeout(session),
        layer().heartbeat_interval(Some(Duration::from_secs(11))),
    ] {
        let (consumer, recorder) = consumer(layer);
        assert_matches!(
            consumer.serve(None).await,
            Err(Error::Protocol(ProtocolError::Message(_)))
        );
        assert!(recorder.requests().is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn rebalance_resets_the_heartbeat_count_and_rejoins_immediately() -> Result<(), Error> {
    let (consumer, recorder) = consumer(layer().session_timeout(Some(Duration::from_secs(45))));
    let sync = join_and_sync(&consumer).await?;
    let heartbeat = consumer.serve(Some(sync)).await?;
    assert_eq!(Some(1), consumer.stable_heartbeat_count()?);

    recorder.fail_next_request(ErrorCode::RebalanceInProgress);
    let start = Instant::now();
    let rebalance = consumer.serve(Some(heartbeat)).await?;
    assert_eq!(None, consumer.stable_heartbeat_count()?);
    _ = consumer.serve(Some(rebalance)).await?;

    let requests = recorder.requests();
    let (at, request) = requests.last().unwrap();
    assert_eq!(JoinGroupRequest::KEY, request.api_key()?);
    assert_eq!(start, *at);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn heartbeats_are_paced_by_the_interval_it_is_given() -> Result<(), Error> {
    assert_heartbeat_timing(
        layer()
            .session_timeout(Some(Duration::from_secs(45)))
            .heartbeat_interval(Some(Duration::from_millis(1500))),
        Duration::from_millis(1500),
    )
    .await
}

#[tokio::test(start_paused = true)]
async fn heartbeats_wait_a_third_of_the_session_when_no_interval_is_set() -> Result<(), Error> {
    assert_heartbeat_timing(
        layer().session_timeout(Some(Duration::from_secs(45))),
        Duration::from_secs(15),
    )
    .await
}
