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

use nisshi_sans_io::{
    ApiKey as _, ErrorCode, MetadataRequest, MetadataResponse, SaslAuthenticateRequest,
    SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
};
use rama::error::BoxError;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::common::{ProxyOptions, proxy_with_origin, send};

#[tokio::test]
async fn sasl_requests_never_reach_the_origin() -> Result<(), BoxError> {
    let cancellation = CancellationToken::new();
    let mut join = JoinSet::new();
    let (proxy_addr, received) = proxy_with_origin(
        &mut join,
        ProxyOptions {
            cancellation: cancellation.clone(),
            ..ProxyOptions::default()
        },
    )
    .await?;

    let handshake = send(
        proxy_addr,
        SaslHandshakeRequest::KEY,
        1,
        SaslHandshakeRequest::default()
            .mechanism("PLAIN".into())
            .into(),
    )
    .await
    .and_then(|frame| SaslHandshakeResponse::try_from(frame.body).map_err(Into::into))?;

    assert_eq!(i16::from(ErrorCode::IllegalSaslState), handshake.error_code);

    let authenticate = send(
        proxy_addr,
        SaslAuthenticateRequest::KEY,
        2,
        SaslAuthenticateRequest::default()
            .auth_bytes(b"\0alice\0secret".as_slice().into())
            .into(),
    )
    .await
    .and_then(|frame| SaslAuthenticateResponse::try_from(frame.body).map_err(Into::into))?;

    assert_eq!(
        i16::from(ErrorCode::IllegalSaslState),
        authenticate.error_code
    );

    let received = received.lock().unwrap().clone();
    assert!(
        !received.contains(&SaslHandshakeRequest::KEY),
        "{received:?}"
    );
    assert!(
        !received.contains(&SaslAuthenticateRequest::KEY),
        "{received:?}"
    );

    cancellation.cancel();
    join.abort_all();

    Ok(())
}

#[tokio::test]
async fn metadata_reaches_the_origin() -> Result<(), BoxError> {
    let cancellation = CancellationToken::new();
    let mut join = JoinSet::new();
    let (proxy_addr, received) = proxy_with_origin(
        &mut join,
        ProxyOptions {
            cancellation: cancellation.clone(),
            ..ProxyOptions::default()
        },
    )
    .await?;

    let metadata = send(
        proxy_addr,
        MetadataRequest::KEY,
        12,
        MetadataRequest::default()
            .topics(Some([].into()))
            .allow_auto_topic_creation(Some(false))
            .include_cluster_authorized_operations(Some(false))
            .include_topic_authorized_operations(Some(false))
            .into(),
    )
    .await
    .and_then(|frame| MetadataResponse::try_from(frame.body).map_err(Into::into))?;

    assert_eq!(Some("origin"), metadata.cluster_id.as_deref());

    let received = received.lock().unwrap().clone();
    assert!(received.contains(&MetadataRequest::KEY), "{received:?}");

    cancellation.cancel();
    join.abort_all();

    Ok(())
}
