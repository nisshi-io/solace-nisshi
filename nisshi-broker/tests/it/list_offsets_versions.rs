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
use nisshi_broker::{
    Error,
    broker::builtin_storage_factories,
    coordinator::group::administrator::Controller,
    service::{extend_routes::ExtendRoutes, routes},
};
use nisshi_sans_io::{
    ApiKey as _, ApiVersionsRequest, ApiVersionsResponse, Frame, FrameInput, Header,
    ListOffsetsRequest,
};
use nisshi_storage::{
    ArcDynStorage, AutoCreateRefusals, KnownTopics, LatencyIntroducingStorage,
    ProduceRequestBatcher, RequestChannelService, SemaphoreProxy, StorageCapabilities,
    TopicCreationConfig, bounded_channel,
};
use rama::{Service as _, extensions::Extensions};
use tokio::time::{Instant, timeout};
use uuid::Uuid;

use crate::common::{
    self, StorageType, init_tracing,
    recording_factory::RecordingFactory,
    test_broker::{self, ReadyBuilder},
    wire::{advertised_versions, wait_until_listening},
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

    let versions = advertised_versions(addr).await;
    run.abort();
    Ok(versions?.get(&ListOffsetsRequest::KEY).copied())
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

/// The factory declares no capabilities but returns the in-memory engine.
#[tokio::test]
async fn built_engine_sets_versions_even_when_factory_reports_no_capabilities() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let factory = RecordingFactory::new("embedded");
        let (builder, addr) = test_broker::builder(vec![Arc::new(factory)], "embedded://").await?;

        assert_eq!(
            Some((0, 9)),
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

    let (sender, _receiver) = bounded_channel(1);
    let storage: ArcDynStorage = Arc::new(RequestChannelService::new(sender));
    assert_eq!(
        Some((0, 6)),
        routed_list_offsets_versions(storage.clone(), None).await?
    );
    let extension = ExtendRoutes::new(|builder, _, _| {
        builder
            .with_versions(ListOffsetsRequest::KEY, 0..=9)
            .map_err(Into::into)
    });
    assert_eq!(
        Some((0, 9)),
        routed_list_offsets_versions(storage, Some(&extension)).await?
    );
    Ok(())
}

async fn routed_list_offsets_versions(
    storage: ArcDynStorage,
    extension: Option<&ExtendRoutes<Controller<ArcDynStorage>, ArcDynStorage>>,
) -> Result<Option<(i16, i16)>> {
    let route = routes(
        Controller::with_storage(storage.clone())?,
        storage,
        StorageCapabilities::default(),
        None,
        TopicCreationConfig::default(),
        AutoCreateRefusals::default(),
        KnownTopics::default(),
        extension,
    )?
    .build()
    .map_err(Error::from)?;

    let response = route
        .serve(FrameInput {
            frame: Frame {
                size: 0,
                header: Header::Request {
                    api_key: ApiVersionsRequest::KEY,
                    api_version: 0,
                    correlation_id: 0,
                    client_id: None,
                },
                body: ApiVersionsRequest::default().into(),
            },
            extensions: Extensions::default(),
        })
        .await?;

    Ok(ApiVersionsResponse::try_from(response.body)?
        .api_keys
        .unwrap_or_default()
        .iter()
        .find(|api| api.api_key == ListOffsetsRequest::KEY)
        .map(|api| (api.min_version, api.max_version)))
}

/// A caller that builds the routes itself, as a test harness does, gets the versions that a
/// broker on the same engine advertises.
#[tokio::test]
async fn routes_serve_the_versions_of_the_engines_capabilities() -> Result<()> {
    let _guard = init_tracing()?;

    let storage = common::storage_container(
        StorageType::InMemory,
        Uuid::now_v7().to_string(),
        111,
        "tcp://localhost:9092".parse()?,
        None,
    )
    .await?;

    let storage = ProduceRequestBatcher::new(storage);
    let storage = SemaphoreProxy::new(storage);
    let storage = LatencyIntroducingStorage::new(storage);
    let storage: ArcDynStorage = Arc::new(Box::new(storage));
    assert_eq!(
        Some((0, 9)),
        routed_list_offsets_versions(storage, None).await?
    );
    Ok(())
}
