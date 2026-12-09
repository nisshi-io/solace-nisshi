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

use nisshi_proxy::Proxy;
use nisshi_sans_io::{ApiKey as _, SaslHandshakeRequest};
use rama::error::BoxError;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::sasl::{Received, origin, send};

/// A recording proxy that is cancelled writes the lines of the requests that it answered
/// before its `serve` returns, so a proxy stopped by a signal keeps its last lines.
#[tokio::test]
async fn cancelled_proxy_writes_every_line_before_it_returns() -> Result<(), BoxError> {
    let path = std::env::temp_dir().join(format!("record-{}.jsonl", uuid::Uuid::new_v4()));
    let cancellation = CancellationToken::new();

    let origin_listener = TcpListener::bind("127.0.0.1:0").await?;
    let origin_url = Url::parse(&format!("tcp://{}", origin_listener.local_addr()?))?;
    let origin = tokio::spawn(origin(
        origin_listener,
        Received::default(),
        cancellation.clone(),
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let proxy_url = Url::parse(&format!("tcp://{address}"))?;
    let proxy = Proxy::new(proxy_url.clone(), proxy_url, origin_url)
        .record(Some(path.clone()))
        .cancellation(cancellation.clone());
    let serving = tokio::spawn(async move { proxy.serve(listener).await });

    _ = send(
        address,
        SaslHandshakeRequest::KEY,
        1,
        SaslHandshakeRequest::default()
            .mechanism("PLAIN".into())
            .into(),
    )
    .await?;

    cancellation.cancel();
    serving.await??;
    origin.await??;

    let recording = tokio::fs::read_to_string(&path).await?;
    tokio::fs::remove_file(&path).await?;
    let directions = recording
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|line| line["direction"].as_str().unwrap_or("header").to_owned())
        .collect::<Vec<_>>();

    assert_eq!(vec!["header", "request", "response"], directions);
    Ok(())
}
