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

//! The `Builder` setup that every test broker shares.

use std::net::SocketAddr;

use anyhow::Result;
use nisshi_broker::{
    NODE_ID,
    broker::{Broker, Builder},
    coordinator::group::administrator::Controller,
};
use nisshi_storage::{ArcDynStorage, ArcDynStorageFactory};
use url::Url;
use uuid::Uuid;

use crate::common::wire::free_port;

/// A broker that the `Builder` builds.
pub(crate) type TestBroker = Broker<Controller<ArcDynStorage>, ArcDynStorage>;

/// A `Builder` with every setting that it requires.
pub(crate) type ReadyBuilder = Builder<i32, String, Uuid, Url, Url, Url>;

/// Returns a builder for a silent broker on `storage`, with `factories` added in order as the
/// caller's storage factories, and the address of the free port that the broker will listen on.
///
/// The caller adds any other setting and builds the broker.
pub(crate) async fn builder(
    factories: Vec<ArcDynStorageFactory>,
    storage: &str,
) -> Result<(ReadyBuilder, SocketAddr)> {
    let addr = SocketAddr::from(([127, 0, 0, 1], free_port().await?));
    let listener = Url::parse(&format!("tcp://{addr}"))?;

    // The factories go in before every setter that changes the builder's type, so each of those
    // setters must carry them over for the build to use them.
    let builder = factories
        .into_iter()
        .fold(TestBroker::builder(), |builder, factory| {
            builder.with_factory(factory)
        });

    let builder = builder
        .node_id(NODE_ID)
        .cluster_id(format!("test-{}", Uuid::now_v7()))
        .incarnation_id(Uuid::now_v7())
        .advertised_listener(listener.clone())
        .storage(Url::parse(storage)?)
        .listener(listener)
        .silent(true);

    Ok((builder, addr))
}
