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

const SESSION_TIMEOUT_MS: i32 = 10_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;

/// Returns the time `millis` after the start of a test.
pub(super) fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

/// Returns members with the given ids, each last in contact at the given time.
fn members(last_contacts: &[(&str, u64)]) -> BTreeMap<String, Member> {
    last_contacts
        .iter()
        .map(|(member_id, millis)| {
            (
                (*member_id).to_owned(),
                Member {
                    join_response: JoinGroupResponseMember::default()
                        .member_id((*member_id).to_owned())
                        .metadata(Bytes::from_static(b"m")),
                    last_contact: Some(at(*millis)),
                    ..Member::default()
                },
            )
        })
        .collect()
}

/// Returns a forming group at generation 1, led by `leader`, with the session timeout below the
/// rebalance timeout, as with clients' defaults.
pub(super) fn forming(
    leader: &str,
    last_contacts: &[(&str, u64)],
    join_phase: Option<JoinPhase>,
    pending_sync: Option<PendingSync>,
) -> Inner<Forming> {
    Inner {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members(last_contacts),
        generation_id: 1,
        state: Forming {
            protocol: Some(Protocol {
                protocol_type: "consumer".to_owned(),
                protocol_name: "range".to_owned(),
                leader: Some(leader.to_owned()),
            }),
            join_phase,
        },
        skip_assignment: Some(false),
        inception: at(0),
        pending_members: BTreeMap::new(),
        pending_sync,
    }
}

/// Returns a stable group at generation 1, led by `leader`.
pub(super) fn formed(
    leader: &str,
    last_contacts: &[(&str, u64)],
    pending_sync: Option<PendingSync>,
) -> Inner<Formed> {
    Inner {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members(last_contacts),
        generation_id: 1,
        state: Formed {
            protocol_type: "consumer".to_owned(),
            protocol_name: "range".to_owned(),
            leader: leader.to_owned(),
            assignments: BTreeMap::new(),
        },
        skip_assignment: Some(false),
        inception: at(0),
        pending_members: BTreeMap::new(),
        pending_sync,
    }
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
