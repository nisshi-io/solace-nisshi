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
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use nisshi_sans_io::{
    ApiKey as _, Body, BytesInput, ErrorCode, Frame, Header, HeartbeatRequest, HeartbeatResponse,
    JoinGroupRequest, JoinGroupResponse, MetadataResponse, SyncGroupRequest, SyncGroupResponse,
};
use nisshi_service::{
    ConsumerGroupLayer, ConsumerGroupService, Error, FrameBytesLayer, FrameBytesService,
    routable_max_version,
};
use rama::{Layer as _, Service};
use tokio::time::Instant;

/// Decodes each request, keeps it, and answers it with an empty response of the same API.
#[derive(Clone, Default)]
struct Recorder {
    requests: Arc<Mutex<Vec<Frame>>>,
}

impl Recorder {
    fn requests(&self) -> Vec<Frame> {
        self.requests.lock().unwrap().clone()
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
        self.requests.lock().unwrap().push(frame);

        let body: Body = match api_key {
            JoinGroupRequest::KEY => JoinGroupResponse::default()
                .throttle_time_ms(Some(0))
                .protocol_name(Some(String::new()))
                .generation_id(-1)
                .skip_assignment(Some(false))
                .members(Some(vec![]))
                .into(),
            SyncGroupRequest::KEY => SyncGroupResponse::default()
                .throttle_time_ms(Some(0))
                .into(),
            HeartbeatRequest::KEY => HeartbeatResponse::default()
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

    let frame = recorder.requests().remove(0);
    let api_version = frame.api_version()?;
    let request = JoinGroupRequest::try_from(frame.body)?;
    Ok((api_version, request))
}

/// How many Heartbeat replies each pacing test serves.
const HEARTBEATS: usize = 3;

/// Makes the consumer a follower, then serves it [`HEARTBEATS`] Heartbeat replies, each the
/// answer to its previous Heartbeat. Returns how long it waits after each reply before it
/// returns, which is when it is free to send the next Heartbeat.
async fn waits_after_heartbeats(layer: ConsumerGroupLayer) -> Result<Vec<Duration>, Error> {
    let (consumer, recorder) = consumer(layer);

    _ = consumer
        .serve(Some(
            JoinGroupResponse::default()
                .error_code(ErrorCode::None.into())
                .generation_id(3)
                .member_id("me".into())
                .leader("leader".into())
                .protocol_name(Some("range".into()))
                .protocol_type(Some("consumer".into()))
                .into(),
        ))
        .await?;

    let mut reply: Body = HeartbeatResponse::default()
        .error_code(ErrorCode::None.into())
        .into();
    let mut waits = Vec::with_capacity(HEARTBEATS);
    for _ in 0..HEARTBEATS {
        let start = Instant::now();
        reply = consumer.serve(Some(reply)).await?;
        waits.push(start.elapsed());
    }

    let sent = recorder
        .requests()
        .iter()
        .map(Frame::api_key)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        vec![
            SyncGroupRequest::KEY,
            HeartbeatRequest::KEY,
            HeartbeatRequest::KEY,
            HeartbeatRequest::KEY
        ],
        sent
    );

    Ok(waits)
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

#[tokio::test(start_paused = true)]
async fn heartbeats_are_paced_by_the_interval_it_is_given() -> Result<(), Error> {
    let waits = waits_after_heartbeats(
        layer()
            .session_timeout(Some(Duration::from_secs(45)))
            .heartbeat_interval(Some(Duration::from_secs(3))),
    )
    .await?;

    assert_eq!(vec![Duration::from_secs(3); HEARTBEATS], waits);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn heartbeats_wait_a_third_of_the_session_when_no_interval_is_set() -> Result<(), Error> {
    let waits =
        waits_after_heartbeats(layer().session_timeout(Some(Duration::from_secs(45)))).await?;

    assert_eq!(vec![Duration::from_secs(15); HEARTBEATS], waits);
    Ok(())
}
