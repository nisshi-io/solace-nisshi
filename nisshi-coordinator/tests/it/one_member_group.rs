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

//! A group of one member, taken through the crate's public steps on a clock that the test sets,
//! as a coordinator outside Nisshi's broker runs them.

use std::time::{Duration, SystemTime};

use bytes::Bytes;
use nisshi_coordinator::{
    Group, GroupCoordinatorConfig, Inner, JoinRequest, Reply, SessionTimeout, SyncRequest, Wrapper,
};
use nisshi_sans_io::{
    Body, ErrorCode, heartbeat_response::HeartbeatResponse,
    join_group_request::JoinGroupRequestProtocol, join_group_response::JoinGroupResponse,
    sync_group_request::SyncGroupRequestAssignment, sync_group_response::SyncGroupResponse,
};
use pretty_assertions::assert_eq;

const GROUP: &str = "group";

/// Returns the time `millis` after the start of the test.
fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

fn join_request<'a>(
    member_id: &'a str,
    protocols: &'a [JoinGroupRequestProtocol],
) -> JoinRequest<'a> {
    JoinRequest {
        api_version: 9,
        client_id: Some("client"),
        client_host: None,
        group_id: GROUP,
        session_timeout: SessionTimeout::new(45_000, &GroupCoordinatorConfig::DEFAULT)
            .expect("valid session timeout"),
        rebalance_timeout_ms: 60_000,
        member_id,
        group_instance_id: None,
        protocol_type: "consumer",
        protocols: Some(protocols),
        reason: None,
    }
}

#[track_caller]
fn ready(reply: Reply) -> Body {
    match reply {
        Reply::Ready(body) => body,
        Reply::Held { member_id } => panic!("the request of {member_id} is held"),
    }
}

#[test]
fn one_member_joins_syncs_heartbeats_and_expires() -> Result<(), nisshi_sans_io::Error> {
    let config = GroupCoordinatorConfig::default();
    let protocols = [JoinGroupRequestProtocol::default()
        .name("range".into())
        .metadata(Bytes::from_static(b"m"))];
    let group = Wrapper::Forming(Inner::new_at(at(0)));
    assert_eq!(None, group.next_deadline());

    // A new member gets its member id first, and its join with the id is held for the initial
    // delay, which is the group's next deadline.
    let (group, reply) = group.join(
        at(0),
        &join_request("", &protocols),
        config.initial_rebalance_delay,
    );
    let member_id = JoinGroupResponse::try_from(ready(reply))?.member_id;

    let (group, reply) = group.join(
        at(0),
        &join_request(&member_id, &protocols),
        config.initial_rebalance_delay,
    );
    assert_eq!(
        Reply::Held {
            member_id: member_id.clone()
        },
        reply
    );
    let deadline = group.next_deadline().expect("the end of the initial delay");
    assert_eq!(at(0) + config.initial_rebalance_delay, deadline);

    // At the deadline the join phase ends, and the held join, run again, gets generation 1.
    let group = group.settle(GROUP, deadline);
    let (group, reply) = group.join(
        deadline,
        &join_request(&member_id, &protocols),
        config.initial_rebalance_delay,
    );
    let joined = JoinGroupResponse::try_from(ready(reply))?;
    assert_eq!(
        (i16::from(ErrorCode::None), 1, member_id.as_str()),
        (
            joined.error_code,
            joined.generation_id,
            joined.leader.as_str()
        )
    );

    let assignments = [SyncGroupRequestAssignment::default()
        .member_id(member_id.clone())
        .assignment(Bytes::from_static(b"assigned"))];
    let sync = SyncRequest {
        group_id: GROUP,
        generation_id: 1,
        member_id: &member_id,
        group_instance_id: None,
        protocol_type: Some("consumer"),
        protocol_name: Some("range"),
        assignments: Some(&assignments),
    };
    let sync_at = deadline + Duration::from_secs(1);
    let (group, reply) = group.sync(sync_at, &sync);
    assert_eq!(Some(sync_at), group.last_contact(&member_id));
    let synced = SyncGroupResponse::try_from(ready(reply))?;
    assert_eq!(Bytes::from_static(b"assigned"), synced.assignment);

    let heartbeat_at = sync_at + Duration::from_secs(3);
    let (group, body) = group.heartbeat(heartbeat_at, GROUP, 1, &member_id, None);
    assert_eq!(Some(heartbeat_at), group.last_contact(&member_id));
    assert_eq!(
        i16::from(ErrorCode::None),
        HeartbeatResponse::try_from(body)?.error_code
    );

    let session_deadline = group.next_change().expect("session deadline");
    assert_eq!(heartbeat_at + Duration::from_secs(45), session_deadline);
    let group = group.settle_with_sessions(GROUP, session_deadline);
    assert_eq!(vec![member_id], group.member_ids());

    let repeated = group.next_change().expect("session still active");
    assert_eq!(session_deadline, repeated);
    let next_tick = repeated + Duration::from_millis(1);
    let group = group.settle_with_sessions(GROUP, next_tick);
    assert!(group.member_ids().is_empty());
    assert_eq!(None, group.next_change());
    Ok(())
}
