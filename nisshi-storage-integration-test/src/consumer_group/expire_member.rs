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

//! The coordinator removes expired members before it answers a group request.

use std::time::{Duration, SystemTime};

use crate::{
    group::{self, CLIENT_ID, PROTOCOL_TYPE, RANGE},
    random,
};
use bytes::Bytes;
use nisshi_broker::{Error, Result, coordinator::group::administrator::Controller};
use nisshi_sans_io::{
    ErrorCode, join_group_request::JoinGroupRequestProtocol,
    join_group_response::JoinGroupResponseMember, leave_group_response::MemberResponse,
};
use nisshi_storage::{GroupDetail, GroupMember, GroupState, Storage};

const LEADER: &str = "leader";
const FOLLOWER: &str = "follower";
const GENERATION: i32 = 1;
const SESSION_TIMEOUT_MS: i32 = 45_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;

async fn group_with_expired_member<G: Storage + Clone>(
    storage: &G,
    expired_member: &str,
) -> Result<(String, Controller<G>)> {
    let group_id = random::alphanumeric_string(15);
    let now = SystemTime::now();
    let members = [LEADER, FOLLOWER].map(|member_id| {
        (
            member_id.to_owned(),
            GroupMember {
                join_response: JoinGroupResponseMember::default()
                    .member_id(member_id.into())
                    .metadata(Bytes::from_static(b"m")),
                last_contact: Some(now),
                ..GroupMember::default()
            },
        )
    });
    let detail = GroupDetail {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members.into(),
        generation_id: GENERATION,
        state: GroupState::Formed {
            protocol_type: PROTOCOL_TYPE.into(),
            protocol_name: RANGE.into(),
            leader: LEADER.into(),
            assignments: [LEADER, FOLLOWER]
                .map(|id| (id.to_owned(), Bytes::new()))
                .into(),
        },
        ..GroupDetail::default()
    };

    _ = storage
        .update_group(&group_id, detail, None)
        .await
        .map_err(|error| Error::Message(format!("update_group: {error:?}")))?;

    let mut controller = Controller::with_storage(storage.clone())?;
    let live_member = if expired_member == LEADER {
        FOLLOWER
    } else {
        LEADER
    };
    let session_timeout = Duration::from_millis(u64::try_from(SESSION_TIMEOUT_MS)?);
    let interval = session_timeout / 2 + Duration::from_millis(1);
    for member_id in [expired_member, live_member] {
        let response =
            group::heartbeat(&mut controller, &group_id, GENERATION, member_id, None).await?;
        assert_eq!(i16::from(ErrorCode::None), response.error_code);
        group::advance_clock(interval).await;
    }
    Ok((group_id, controller))
}

async fn assert_only_member(storage: &impl Storage, group_id: &str, member_id: &str) -> Result<()> {
    let (stored, _) = storage
        .group_with_version(group_id)
        .await?
        .expect("the group must still exist");

    assert_eq!(
        vec![member_id.to_owned()],
        stored.members.into_keys().collect::<Vec<_>>()
    );
    Ok(())
}

pub async fn join_removes_an_expired_member(storage: impl Storage + Clone) -> Result<()> {
    let (group_id, mut controller) = group_with_expired_member(&storage, FOLLOWER).await?;
    let protocols = [JoinGroupRequestProtocol::default()
        .name(RANGE.into())
        .metadata(Bytes::from_static(b"m"))];

    let response = group::join_group(
        &mut controller,
        Some(CLIENT_ID),
        &group_id,
        SESSION_TIMEOUT_MS,
        Some(REBALANCE_TIMEOUT_MS),
        "",
        None,
        PROTOCOL_TYPE,
        Some(&protocols),
        None,
    )
    .await?;

    assert_eq!(i16::from(ErrorCode::MemberIdRequired), response.error_code);
    assert_only_member(&storage, &group_id, LEADER).await
}

async fn assert_sync_response(
    storage: impl Storage + Clone,
    expired_member: &str,
    expected_error: ErrorCode,
    remaining_member: &str,
) -> Result<()> {
    let (group_id, mut controller) = group_with_expired_member(&storage, expired_member).await?;

    let response = group::sync_group(
        &mut controller,
        &group_id,
        GENERATION,
        FOLLOWER,
        None,
        PROTOCOL_TYPE,
        RANGE,
        &[],
    )
    .await?;

    assert_eq!(i16::from(expected_error), response.error_code);
    assert_only_member(&storage, &group_id, remaining_member).await
}

pub async fn sync_rejects_and_removes_an_expired_member(
    storage: impl Storage + Clone,
) -> Result<()> {
    assert_sync_response(storage, FOLLOWER, ErrorCode::UnknownMemberId, LEADER).await
}

pub async fn sync_tells_a_live_follower_to_rejoin_after_the_leader_expires(
    storage: impl Storage + Clone,
) -> Result<()> {
    assert_sync_response(storage, LEADER, ErrorCode::RebalanceInProgress, FOLLOWER).await
}

pub async fn leave_reports_an_expired_member_as_unknown_and_removes_it(
    storage: impl Storage + Clone,
) -> Result<()> {
    let (group_id, mut controller) = group_with_expired_member(&storage, FOLLOWER).await?;

    let response = group::leave(&mut controller, &group_id, FOLLOWER, None).await?;

    assert_eq!(i16::from(ErrorCode::None), response.error_code);
    assert_eq!(
        Some(vec![
            MemberResponse::default()
                .member_id(FOLLOWER.into())
                .error_code(ErrorCode::UnknownMemberId.into())
        ]),
        response.members
    );
    assert_only_member(&storage, &group_id, LEADER).await
}
