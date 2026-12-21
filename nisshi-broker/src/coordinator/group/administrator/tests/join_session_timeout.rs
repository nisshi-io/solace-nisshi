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

//! The group state machine's check of the session timeout that a `JoinGroup` asks for.

use nisshi_sans_io::join_group_response::JoinGroupResponse;
use pretty_assertions::assert_eq;

use super::{
    super::*,
    expire_member::{at, formed},
};

fn join_request<'a>(
    session_timeout_ms: i32,
    protocols: &'a [JoinGroupRequestProtocol],
) -> JoinRequest<'a> {
    JoinRequest {
        api_version: 9,
        client_id: Some("client"),
        client_host: None,
        group_id: "group",
        session_timeout_ms,
        rebalance_timeout_ms: 300_000,
        member_id: "",
        group_instance_id: None,
        protocol_type: "consumer",
        protocols: Some(protocols),
        reason: None,
    }
}

/// Joins `group` with a session timeout of 0 ms, and checks that the join is refused with
/// `INVALID_SESSION_TIMEOUT` and leaves the group as it was.
fn assert_join_refused(group: Wrapper) -> Result<()> {
    let protocols = [JoinGroupRequestProtocol::default()
        .name("range".into())
        .metadata(Bytes::from_static(b"m"))];

    let (joined, reply) = group.clone().join(
        at(20_000),
        &join_request(0, &protocols),
        &GroupCoordinatorConfig::default(),
    );

    let Reply::Ready(body) = reply else {
        panic!("the join was held: {reply:?}");
    };

    assert_eq!(
        i16::from(ErrorCode::InvalidSessionTimeout),
        JoinGroupResponse::try_from(body)?.error_code
    );
    assert_eq!(group, joined);
    Ok(())
}

#[test]
fn join_with_a_session_timeout_the_config_refuses_leaves_the_group_unchanged() -> Result<()> {
    assert_join_refused(Wrapper::Forming(Inner::new()))
}

#[test]
fn join_of_a_stable_group_with_a_session_timeout_the_config_refuses_leaves_it_unchanged()
-> Result<()> {
    assert_join_refused(Wrapper::Formed(formed("leader", &[("leader", 0)], None)))
}
