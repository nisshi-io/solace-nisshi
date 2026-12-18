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
//! tests read what a broker reads at the version that the layer sends. [`Recorder`] fails with
//! [`STOP`] to end the loop when the consumer would keep sending requests.

use std::{
    assert_matches,
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use nisshi_client::{ConsumerGroupLayer, Error};
use nisshi_sans_io::{
    ApiKey as _, Body, BytesInput, ErrorCode, Frame, Header, HeartbeatRequest, HeartbeatResponse,
    JoinGroupRequest, JoinGroupResponse, MetadataResponse, SyncGroupRequest, SyncGroupResponse,
    consumer::MemberAssignment,
};
use nisshi_service::{FrameBytesLayer, routable_max_version};
use rama::{Layer as _, Service};
use tokio::time::Instant;

/// The message of the error that [`Recorder`] fails with to end the service's loop.
const STOP: &str = "the test has seen enough requests";

/// A request that [`Recorder`] received, and when.
#[derive(Clone, Debug)]
struct Received {
    at: Instant,
    frame: Frame,
}

/// Decodes each request, keeps it, and answers it as a coordinator that makes the consumer a
/// follower.
///
/// It answers `joins` JoinGroups, then fails with [`STOP`] on the next. It answers each Heartbeat
/// with the next error code from `heartbeats`, and fails with [`STOP`] once none is left.
#[derive(Clone)]
struct Recorder {
    received: Arc<Mutex<Vec<Received>>>,
    joins: Arc<Mutex<usize>>,
    join_error: ErrorCode,
    heartbeat_reply_delay: Duration,
    heartbeats: Arc<Mutex<VecDeque<ErrorCode>>>,
}

impl Recorder {
    fn new(joins: usize, heartbeats: impl IntoIterator<Item = ErrorCode>) -> Self {
        Self {
            received: Default::default(),
            joins: Arc::new(Mutex::new(joins)),
            join_error: ErrorCode::None,
            heartbeat_reply_delay: Duration::ZERO,
            heartbeats: Arc::new(Mutex::new(heartbeats.into_iter().collect())),
        }
    }

    fn received(&self) -> Result<Vec<Received>, Error> {
        Ok(self.received.lock()?.clone())
    }

    fn join_reply(&self) -> Result<Body, Error> {
        let mut joins = self.joins.lock()?;
        if *joins == 0 {
            return Err(Error::Message(STOP.into()));
        }
        *joins -= 1;

        Ok(JoinGroupResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(self.join_error.into())
            .generation_id(1)
            .protocol_type(Some("consumer".into()))
            .protocol_name(Some("range".into()))
            .leader("leader".into())
            .skip_assignment(Some(false))
            .member_id("me".into())
            .members(Some(vec![]))
            .into())
    }

    fn sync_reply() -> Result<Body, Error> {
        Bytes::try_from(&MemberAssignment::default())
            .map(|assignment| {
                SyncGroupResponse::default()
                    .throttle_time_ms(Some(0))
                    .error_code(ErrorCode::None.into())
                    .protocol_type(Some("consumer".into()))
                    .protocol_name(Some("range".into()))
                    .assignment(assignment)
                    .into()
            })
            .map_err(Into::into)
    }

    fn heartbeat_reply(&self) -> Result<Body, Error> {
        self.heartbeats
            .lock()?
            .pop_front()
            .map(|error_code| {
                HeartbeatResponse::default()
                    .throttle_time_ms(Some(0))
                    .error_code(error_code.into())
                    .into()
            })
            .ok_or_else(|| Error::Message(STOP.into()))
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
        self.received.lock()?.push(Received {
            at: Instant::now(),
            frame,
        });

        let body = match api_key {
            JoinGroupRequest::KEY => self.join_reply()?,
            SyncGroupRequest::KEY => Self::sync_reply()?,
            HeartbeatRequest::KEY => {
                let reply = self.heartbeat_reply()?;
                if !self.heartbeat_reply_delay.is_zero() {
                    tokio::time::sleep(self.heartbeat_reply_delay).await;
                }
                reply
            }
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

fn layer() -> ConsumerGroupLayer {
    ConsumerGroupLayer::new("g", ["t"], MetadataResponse::default())
}

/// Runs the consumer until `recorder` stops it, and returns the requests that it received.
async fn run(layer: ConsumerGroupLayer, recorder: Recorder) -> Result<Vec<Received>, Error> {
    let outcome = (layer, FrameBytesLayer)
        .into_layer(recorder.clone())
        .serve(())
        .await;
    assert_matches!(outcome, Err(Error::Message(message)) if message == STOP);
    recorder.received()
}

/// Sends the consumer's first JoinGroup and returns the request as the broker decoded it.
async fn first_join(layer: ConsumerGroupLayer) -> Result<(i16, JoinGroupRequest), Error> {
    let received = run(layer, Recorder::new(0, [])).await?;
    let [Received { frame, .. }] = received.as_slice() else {
        panic!("{received:?}");
    };

    let api_version = frame.api_version()?;
    let request = JoinGroupRequest::try_from(frame.body.clone())?;
    Ok((api_version, request))
}

/// The API key of each request in `received`, and how long after the previous request it came.
fn gaps(received: &[Received]) -> Result<Vec<(i16, Duration)>, Error> {
    received
        .windows(2)
        .map(|pair| {
            pair[1]
                .frame
                .api_key()
                .map(|api_key| (api_key, pair[1].at - pair[0].at))
                .map_err(Into::into)
        })
        .collect()
}

/// Makes the consumer a follower and answers three Heartbeats, then returns the wait before
/// each of its four Heartbeats.
async fn waits_before_heartbeats(layer: ConsumerGroupLayer) -> Result<Vec<Duration>, Error> {
    let received = run(layer, Recorder::new(1, [ErrorCode::None; 3])).await?;
    let gaps = gaps(&received)?;

    assert_eq!(
        vec![
            SyncGroupRequest::KEY,
            HeartbeatRequest::KEY,
            HeartbeatRequest::KEY,
            HeartbeatRequest::KEY,
            HeartbeatRequest::KEY
        ],
        gaps.iter().map(|(api_key, _)| *api_key).collect::<Vec<_>>()
    );

    Ok(gaps.into_iter().skip(1).map(|(_, wait)| wait).collect())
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
async fn a_rejected_session_timeout_returns_the_error_after_one_join() -> Result<(), Error> {
    let recorder = Recorder {
        join_error: ErrorCode::InvalidSessionTimeout,
        ..Recorder::new(1, [])
    };
    let outcome = (
        layer().session_timeout(Some(Duration::from_secs(31 * 60))),
        FrameBytesLayer,
    )
        .into_layer(recorder.clone())
        .serve(())
        .await;

    assert_matches!(
        outcome,
        Err(Error::Protocol(nisshi_sans_io::Error::ApiError(
            ErrorCode::InvalidSessionTimeout
        )))
    );
    let received = recorder.received()?;
    assert_eq!(1, received.len());
    assert_eq!(JoinGroupRequest::KEY, received[0].frame.api_key()?);
    Ok(())
}

#[tokio::test]
async fn oversized_timeouts_fail_before_join_group() -> Result<(), Error> {
    let overflow = Duration::from_millis(i32::MAX as u64 + 1);
    for layer in [
        layer().session_timeout(Some(overflow)),
        layer().rebalance_timeout(Some(overflow)),
    ] {
        let recorder = Recorder::new(0, []);
        let outcome = (layer, FrameBytesLayer)
            .into_layer(recorder.clone())
            .serve(())
            .await;

        assert_matches!(
            outcome,
            Err(Error::Protocol(nisshi_sans_io::Error::TryFromInt(_)))
        );
        assert!(recorder.received()?.is_empty());
    }
    Ok(())
}

#[tokio::test]
async fn an_interval_at_or_above_the_session_fails_before_join_group() -> Result<(), Error> {
    for layer in [
        layer().heartbeat_interval(Some(Duration::from_secs(15))),
        layer()
            .session_timeout(Some(Duration::from_secs(6)))
            .heartbeat_interval(Some(Duration::from_secs(6))),
        // JoinGroup drops the fractional millisecond, leaving exactly 6 s for the session.
        layer()
            .session_timeout(Some(Duration::from_micros(6_000_500)))
            .heartbeat_interval(Some(Duration::from_secs(6))),
    ] {
        let recorder = Recorder::new(0, []);
        let outcome = (layer, FrameBytesLayer)
            .into_layer(recorder.clone())
            .serve(())
            .await;

        assert_matches!(
            outcome,
            Err(Error::Protocol(nisshi_sans_io::Error::Message(_)))
        );
        assert!(recorder.received()?.is_empty());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn the_heartbeat_interval_starts_after_the_reply() -> Result<(), Error> {
    let received = run(
        layer().heartbeat_interval(Some(Duration::from_secs(3))),
        Recorder {
            heartbeat_reply_delay: Duration::from_secs(1),
            ..Recorder::new(1, [ErrorCode::None])
        },
    )
    .await?;

    assert_eq!(
        vec![
            (SyncGroupRequest::KEY, Duration::ZERO),
            (HeartbeatRequest::KEY, Duration::from_secs(3)),
            (HeartbeatRequest::KEY, Duration::from_secs(4)),
        ],
        gaps(&received)?
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn heartbeats_are_paced_by_the_interval_it_is_given() -> Result<(), Error> {
    let waits = waits_before_heartbeats(
        layer()
            .session_timeout(Some(Duration::from_secs(45)))
            .heartbeat_interval(Some(Duration::from_millis(1_250))),
    )
    .await?;

    assert_eq!(vec![Duration::from_millis(1_250); 4], waits);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn heartbeats_wait_a_third_of_the_session_when_no_interval_is_set() -> Result<(), Error> {
    let waits =
        waits_before_heartbeats(layer().session_timeout(Some(Duration::from_secs(45)))).await?;

    assert_eq!(vec![Duration::from_secs(15); 4], waits);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn heartbeats_wait_a_third_of_the_default_session_when_nothing_is_set() -> Result<(), Error> {
    let waits = waits_before_heartbeats(layer()).await?;

    assert_eq!(vec![Duration::from_millis(3_333); 4], waits);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_rebalance_rejoins_without_waiting() -> Result<(), Error> {
    let received = run(
        layer().heartbeat_interval(Some(Duration::from_secs(3))),
        Recorder::new(1, [ErrorCode::None, ErrorCode::RebalanceInProgress]),
    )
    .await?;

    assert_eq!(
        vec![
            (SyncGroupRequest::KEY, Duration::ZERO),
            (HeartbeatRequest::KEY, Duration::from_secs(3)),
            (HeartbeatRequest::KEY, Duration::from_secs(3)),
            (JoinGroupRequest::KEY, Duration::ZERO),
        ],
        gaps(&received)?
    );
    Ok(())
}
