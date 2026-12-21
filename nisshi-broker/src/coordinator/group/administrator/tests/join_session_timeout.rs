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

use super::super::*;

#[test]
fn join_with_a_session_timeout_the_config_refuses_leaves_the_group_unchanged() -> Result<()> {
    let group = Wrapper::Forming(Inner::new());
    let protocols = [JoinGroupRequestProtocol::default()
        .name("range".into())
        .metadata(Bytes::from_static(b"m"))];

    let request = JoinRequest {
        api_version: 9,
        client_id: Some("client"),
        client_host: None,
        group_id: "group",
        session_timeout_ms: 0,
        rebalance_timeout_ms: 300_000,
        member_id: "",
        group_instance_id: None,
        protocol_type: "consumer",
        protocols: Some(&protocols),
        reason: None,
    };

    let (joined, reply) = group.clone().join(
        SystemTime::now(),
        &request,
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
