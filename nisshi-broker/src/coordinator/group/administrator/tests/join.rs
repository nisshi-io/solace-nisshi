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

//! Tests of `Controller::join` over storage: what the coordinator stores when a member joins.

use nisshi_sans_io::join_group_response::JoinGroupResponse;
use pretty_assertions::assert_eq;

use super::{
    super::*,
    join_group::{self, CLIENT_HOST, CLIENT_ID, GROUP, PROTOCOL_TYPE},
};

const SESSION_TIMEOUT_MS: i32 = 45_000;
const REBALANCE_TIMEOUT_MS: i32 = 20_000;
const LATEST_JOIN_GROUP_VERSION: i16 = 9;

#[track_caller]
fn error_code(code: i16) -> ErrorCode {
    ErrorCode::try_from(code).expect("an error code")
}

#[tokio::test]
async fn version_0_join_uses_the_session_timeout_as_the_rebalance_timeout() -> Result<()> {
    let storage = join_group::null_storage().await?;
    let controller = Controller::new(
        storage.clone(),
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(10),
            ..GroupCoordinatorConfig::default()
        },
    );

    let protocols = join_group::protocols(b"m");
    let body = controller
        .join(
            0,
            Some(CLIENT_ID),
            Some(CLIENT_HOST),
            GROUP,
            SESSION_TIMEOUT_MS,
            None,
            "",
            None,
            PROTOCOL_TYPE,
            Some(&protocols),
            None,
        )
        .await?;

    let response = JoinGroupResponse::try_from(body)?;
    assert_eq!(ErrorCode::None, error_code(response.error_code));
    assert_eq!(response.member_id, response.leader);

    let (detail, _) = storage
        .group_with_version(GROUP)
        .await?
        .expect("the stored group");
    assert_eq!(Some(SESSION_TIMEOUT_MS), detail.rebalance_timeout_ms);
    Ok(())
}

/// `DescribeGroups` reports each member's client id and host from the stored group, so the
/// coordinator must store them when the member joins.
#[tokio::test]
async fn join_stores_the_member_client_id_and_host() -> Result<()> {
    let storage = join_group::null_storage().await?;
    let controller = Controller::new(
        storage.clone(),
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(10),
            ..GroupCoordinatorConfig::default()
        },
    );

    let protocols = join_group::protocols(b"m");
    let body = controller
        .join(
            LATEST_JOIN_GROUP_VERSION,
            Some(CLIENT_ID),
            Some(CLIENT_HOST),
            GROUP,
            SESSION_TIMEOUT_MS,
            Some(REBALANCE_TIMEOUT_MS),
            "",
            Some("instance"),
            PROTOCOL_TYPE,
            Some(&protocols),
            None,
        )
        .await?;

    let response = JoinGroupResponse::try_from(body)?;
    assert_eq!(ErrorCode::None, error_code(response.error_code));

    let (detail, _) = storage
        .group_with_version(GROUP)
        .await?
        .expect("the stored group");
    let member = &detail.members[&response.member_id];
    assert_eq!(
        (CLIENT_ID, CLIENT_HOST),
        (member.client_id.as_str(), member.client_host.as_str())
    );
    Ok(())
}
