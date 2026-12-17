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

//! How a proxy stops when its cancellation token is cancelled.

use std::time::Duration;

use nisshi_proxy::Proxy;
use rama::error::BoxError;
use tokio::{
    net::TcpListener,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::common::stalled_origin;

/// The longest that the test waits for the proxy to stop after the cancellation.
const STOP_TIMEOUT: Duration = Duration::from_secs(5);

/// How long the test waits to show that the proxy is still connecting to its origin.
const STARTUP_WAIT: Duration = Duration::from_millis(500);

#[tokio::test]
async fn cancellation_stops_a_proxy_whose_origin_never_answers() -> Result<(), BoxError> {
    let cancellation = CancellationToken::new();
    let (_origin, origin_url) = stalled_origin().await?;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let proxy_url = Url::parse(&format!("tcp://{}", listener.local_addr()?))?;
    let proxy =
        Proxy::new(proxy_url.clone(), proxy_url, origin_url).cancellation(cancellation.clone());
    let serving = tokio::spawn(async move { proxy.serve(listener).await });

    sleep(STARTUP_WAIT).await;
    // The proxy is still waiting for the origin's ApiVersions response.
    assert!(!serving.is_finished());

    cancellation.cancel();
    timeout(STOP_TIMEOUT, serving).await???;
    Ok(())
}
