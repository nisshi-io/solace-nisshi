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

use super::super::*;
use bytes::Bytes;
use nisshi_sans_io::join_group_response::JoinGroupResponseMember;
use nisshi_storage::{GroupMember, GroupRebalance, GroupState, JoinPhase, PendingSync};

pub(super) const SESSION_TIMEOUT_MS: i32 = 10_000;
pub(super) const REBALANCE_TIMEOUT_MS: i32 = 60_000;

/// Returns the time `millis` after the start of a test.
pub(super) fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

#[derive(Default)]
pub(super) struct StoredMember<'a> {
    pub(super) member_id: &'a str,
    pub(super) last_contact_ms: u64,
    pub(super) session_timeout_ms: Option<i32>,
}

pub(super) fn members<'a>(
    last_contacts: &'a [(&str, u64)],
) -> impl Iterator<Item = StoredMember<'a>> {
    last_contacts
        .iter()
        .map(|&(member_id, last_contact_ms)| StoredMember {
            member_id,
            last_contact_ms,
            session_timeout_ms: None,
        })
}

pub(super) fn detail<'a>(
    state: GroupState,
    session_timeout_ms: i32,
    members: impl IntoIterator<Item = StoredMember<'a>>,
    rebalance: GroupRebalance,
) -> GroupDetail {
    GroupDetail {
        session_timeout_ms,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members
            .into_iter()
            .map(|member| {
                (
                    member.member_id.to_owned(),
                    GroupMember {
                        join_response: JoinGroupResponseMember::default()
                            .member_id(member.member_id.to_owned())
                            .metadata(Bytes::from_static(b"m")),
                        last_contact: Some(at(member.last_contact_ms)),
                        session_timeout_ms: member.session_timeout_ms,
                        ..GroupMember::default()
                    },
                )
            })
            .collect(),
        generation_id: 1,
        skip_assignment: Some(false),
        inception: at(0),
        state,
        rebalance: Box::new(rebalance),
    }
}

/// Returns a forming group at generation 1, led by `leader`.
pub(super) fn forming(
    leader: &str,
    last_contacts: &[(&str, u64)],
    join_phase: Option<JoinPhase>,
    pending_sync: Option<PendingSync>,
) -> Wrapper {
    Wrapper::from_group_detail(detail(
        GroupState::Forming {
            protocol_type: Some("consumer".to_owned()),
            protocol_name: Some("range".to_owned()),
            leader: Some(leader.to_owned()),
        },
        SESSION_TIMEOUT_MS,
        members(last_contacts),
        GroupRebalance {
            join_phase,
            pending_sync,
            pending_members: BTreeMap::new(),
        },
    ))
}

/// Returns a stable group at generation 1, led by `leader`.
pub(super) fn formed(leader: &str, last_contacts: &[(&str, u64)]) -> Wrapper {
    formed_with_sessions(leader, SESSION_TIMEOUT_MS, members(last_contacts))
}

pub(super) fn formed_with_sessions<'a>(
    leader: &str,
    group_session_timeout_ms: i32,
    members: impl IntoIterator<Item = StoredMember<'a>>,
) -> Wrapper {
    Wrapper::from_group_detail(detail(
        GroupState::Formed {
            protocol_type: "consumer".to_owned(),
            protocol_name: "range".to_owned(),
            leader: leader.to_owned(),
            assignments: BTreeMap::new(),
        },
        group_session_timeout_ms,
        members,
        GroupRebalance::default(),
    ))
}

pub(super) fn join_phase(deadline: SystemTime, joined: &[&str]) -> Option<JoinPhase> {
    Some(JoinPhase {
        deadline,
        joined: joined
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
        initial_delay: None,
    })
}

pub(super) fn pending_sync(deadline: SystemTime, members: &[&str]) -> Option<PendingSync> {
    Some(PendingSync {
        deadline,
        members: members
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
    })
}
