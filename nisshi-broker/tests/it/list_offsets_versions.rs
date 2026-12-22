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

//! A broker advertises the ListOffsets versions that its storage engine answers: up to version 9
//! on an engine that answers the max-timestamp lookup, and up to version 6 on one that does not,
//! because a client asks for that lookup only at version 7 and later.

use std::{sync::Arc, time::Duration};

use anyhow::Result;
use nisshi_broker::{broker::builtin_storage_factories, service::extend_routes::ExtendRoutes};
use nisshi_sans_io::{ApiKey as _, ApiVersionsRequest, ApiVersionsResponse, ListOffsetsRequest};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout},
};

use crate::common::{
    init_tracing,
    recording_factory::RecordingFactory,
    test_broker::{self, ReadyBuilder},
    wire::{round_trip, wait_until_listening},
};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Runs the broker that `builder` builds, and returns the ListOffsets versions that it
/// advertises.
async fn advertised_list_offsets_versions(
    builder: ReadyBuilder,
    addr: std::net::SocketAddr,
) -> Result<Option<(i16, i16)>> {
    let broker = builder.build().await?;
    let run = tokio::spawn(broker.run(Instant::now()));
    wait_until_listening(addr).await?;

    let mut stream = TcpStream::connect(addr).await?;
    let frame = round_trip(
        &mut stream,
        ApiVersionsRequest::KEY,
        0,
        1,
        ApiVersionsRequest::default().into(),
    )
    .await?;

    run.abort();

    Ok(ApiVersionsResponse::try_from(frame.body)?
        .api_keys
        .unwrap_or_default()
        .iter()
        .find(|api| api.api_key == ListOffsetsRequest::KEY)
        .map(|api| (api.min_version, api.max_version)))
}

#[tokio::test]
async fn engine_with_the_max_timestamp_lookup_gets_every_version() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let (builder, addr) =
            test_broker::builder(builtin_storage_factories(), "memory://").await?;

        assert_eq!(
            Some((0, 9)),
            advertised_list_offsets_versions(builder, addr).await?
        );

        Ok(())
    })
    .await?
}

/// The recording factory's engine reports no capability.
#[tokio::test]
async fn engine_without_the_max_timestamp_lookup_gets_versions_up_to_6() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let factory = RecordingFactory::new("embedded");
        let (builder, addr) = test_broker::builder(vec![Arc::new(factory)], "embedded://").await?;

        assert_eq!(
            Some((0, 6)),
            advertised_list_offsets_versions(builder, addr).await?
        );

        Ok(())
    })
    .await?
}

/// The cap applies before the broker's own extension, so an extension that serves the lookup in
/// place of the engine can set the wider range.
#[tokio::test]
async fn extension_can_set_a_wider_range_than_the_engines_cap() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let factory = RecordingFactory::new("embedded");
        let (builder, addr) = test_broker::builder(vec![Arc::new(factory)], "embedded://").await?;

        let builder = builder.extend_routes(ExtendRoutes::new(|builder, _, _| {
            builder
                .with_versions(ListOffsetsRequest::KEY, 0..=9)
                .map_err(Into::into)
        }));

        assert_eq!(
            Some((0, 9)),
            advertised_list_offsets_versions(builder, addr).await?
        );

        Ok(())
    })
    .await?
}
