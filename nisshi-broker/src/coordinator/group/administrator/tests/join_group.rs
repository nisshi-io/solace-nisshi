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

use bytes::Bytes;
use nisshi_storage::{ArcDynStorage, StorageContainer};
use url::Url;

use super::*;

pub(in super::super) const GROUP: &str = "group";
pub(in super::super) const PROTOCOL_TYPE: &str = "consumer";
pub(in super::super) const CLIENT_ID: &str = "client";
pub(in super::super) const CLIENT_HOST: &str = "/192.0.2.7";

pub(in super::super) fn protocols(metadata: &'static [u8]) -> Vec<JoinGroupRequestProtocol> {
    vec![
        JoinGroupRequestProtocol::default()
            .name("range".into())
            .metadata(Bytes::from_static(metadata)),
    ]
}

pub(in super::super) async fn null_storage() -> Result<ArcDynStorage> {
    let mut builder = StorageContainer::builder();
    builder.with_factory(Arc::new(nisshi_storage_null::EngineFactory));

    builder
        .cluster_id("cluster")
        .node_id(111)
        .advertised_listener(Url::parse("tcp://127.0.0.1:9092/")?)
        .schema_registry(None)
        .storage(Url::parse("null://")?)
        .build()
        .await
        .map_err(Into::into)
}

pub(in super::super) async fn controller_without_delay() -> Result<Controller<ArcDynStorage>> {
    Ok(Controller::new(
        null_storage().await?,
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::ZERO,
            ..GroupCoordinatorConfig::default()
        },
    ))
}

pub(in super::super) async fn join(
    controller: &Controller<ArcDynStorage>,
    session_timeout_ms: i32,
    member_id: &str,
) -> Result<JoinGroupResponse> {
    join_member(controller, 3, session_timeout_ms, member_id, None).await
}

pub(super) async fn join_member(
    controller: &Controller<ArcDynStorage>,
    api_version: i16,
    session_timeout_ms: i32,
    member_id: &str,
    group_instance_id: Option<&str>,
) -> Result<JoinGroupResponse> {
    join_with_metadata(
        controller,
        api_version,
        session_timeout_ms,
        300_000,
        member_id,
        group_instance_id,
        b"",
    )
    .await
}

pub(super) async fn join_with_metadata(
    controller: &Controller<impl Storage + Clone>,
    api_version: i16,
    session_timeout_ms: i32,
    rebalance_timeout_ms: i32,
    member_id: &str,
    group_instance_id: Option<&str>,
    metadata: &'static [u8],
) -> Result<JoinGroupResponse> {
    let body = controller
        .join(
            api_version,
            Some(CLIENT_ID),
            Some(CLIENT_HOST),
            GROUP,
            session_timeout_ms,
            Some(rebalance_timeout_ms),
            member_id,
            group_instance_id,
            PROTOCOL_TYPE,
            Some(&protocols(metadata)),
            None,
        )
        .await?;

    Ok(JoinGroupResponse::try_from(body)?)
}
