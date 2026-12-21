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

//! Tests of how `Controller` expires the members whose sessions have lapsed, by their stored last
//! contact. Each group is built from the document that storage holds, as `Controller` builds it.

use pretty_assertions::assert_eq;

use super::super::*;

const GROUP: &str = "group";
const SESSION_TIMEOUT_MS: i32 = 10_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;

/// Returns the time `millis` after the start of a test.
fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

/// Returns members with the given ids, each last in contact at the given time.
fn members(last_contacts: &[(&str, u64)]) -> BTreeMap<String, GroupMember> {
    last_contacts
        .iter()
        .map(|(member_id, millis)| {
            (
                (*member_id).to_owned(),
                GroupMember {
                    join_response: JoinGroupResponseMember::default()
                        .member_id((*member_id).to_owned())
                        .metadata(Bytes::from_static(b"m")),
                    last_contact: Some(at(*millis)),
                    ..GroupMember::default()
                },
            )
        })
        .collect()
}

/// Returns a group at generation 1, led by `leader`, with the session timeout below the
/// rebalance timeout, as with clients' defaults.
fn group(state: GroupState, last_contacts: &[(&str, u64)], rebalance: GroupRebalance) -> Wrapper {
    Wrapper::from_group_detail(GroupDetail {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members(last_contacts),
        generation_id: 1,
        skip_assignment: Some(false),
        inception: at(0),
        state,
        rebalance: Box::new(rebalance),
    })
}

/// Returns a forming group at generation 1, led by `leader`.
fn forming(
    leader: &str,
    last_contacts: &[(&str, u64)],
    join_phase: Option<JoinPhase>,
    pending_sync: Option<PendingSync>,
) -> Wrapper {
    group(
        GroupState::Forming {
            protocol_type: Some("consumer".to_owned()),
            protocol_name: Some("range".to_owned()),
            leader: Some(leader.to_owned()),
        },
        last_contacts,
        GroupRebalance {
            join_phase,
            pending_sync,
            pending_members: BTreeMap::new(),
        },
    )
}

/// Returns a stable group at generation 1, led by `leader`.
fn formed(leader: &str, last_contacts: &[(&str, u64)]) -> Wrapper {
    group(
        GroupState::Formed {
            protocol_type: "consumer".to_owned(),
            protocol_name: "range".to_owned(),
            leader: leader.to_owned(),
            assignments: BTreeMap::new(),
        },
        last_contacts,
        GroupRebalance::default(),
    )
}

fn join_phase(deadline: SystemTime, joined: &[&str]) -> Option<JoinPhase> {
    Some(JoinPhase {
        deadline,
        joined: joined
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
        initial_delay: None,
    })
}

fn pending_sync(deadline: SystemTime, members: &[&str]) -> Option<PendingSync> {
    Some(PendingSync {
        deadline,
        members: members
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
    })
}

#[test]
fn settle_leaves_sessions_to_the_expire_member_step() {
    let group = formed("leader", &[("leader", 0), ("follower", 0)]);

    let settled = group.clone().settle(GROUP, at(20_000));
    assert_eq!(group, settled);

    let settled = group.settle_with_sessions(GROUP, at(20_000));
    assert!(settled.member_ids().is_empty());
}

#[test]
fn expiry_that_ends_the_join_phase_keeps_the_members_that_joined() {
    // Both sessions have lapsed. "joined" is parked until "absent" goes, and the join phase that
    // then ends restarts its session.
    let group = forming(
        "joined",
        &[("absent", 0), ("joined", 0)],
        join_phase(at(60_000), &["joined"]),
        None,
    );

    let settled = group.settle_with_sessions(GROUP, at(20_000));

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(None, settled.join_phase());
}

#[test]
fn expiry_that_starts_a_rebalance_keeps_the_members_that_synced() {
    // Both sessions have lapsed. "synced" is parked until "late" goes, and the rebalance that then
    // starts restarts its session.
    let group = forming(
        "late",
        &[("late", 0), ("synced", 0)],
        None,
        pending_sync(at(60_000), &["late"]),
    );

    let settled = group.settle_with_sessions(GROUP, at(20_000));

    assert_eq!(vec!["synced".to_owned()], settled.member_ids());
    assert_eq!(Some("synced"), settled.leader());
    assert_eq!(
        Some(at(20_000) + Duration::from_millis(60_000)),
        settled.join_phase().map(|join_phase| join_phase.deadline)
    );
}

#[test]
fn an_expired_static_member_leaves_before_the_join_deadline_restarts_sessions() {
    let mut forming = GroupDetail::from(&forming(
        "joined",
        &[("joined", 0), ("absent", 0)],
        join_phase(at(60_000), &["joined"]),
        None,
    ));
    forming
        .members
        .get_mut("absent")
        .expect("static member")
        .join_response
        .group_instance_id = Some("instance".into());

    let settled = Wrapper::from_group_detail(forming).settle_with_sessions(GROUP, at(61_000));

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(Some(at(61_000)), settled.last_contact("joined"));
}

#[test]
fn a_member_without_a_last_contact_expires_at_once() {
    let mut formed = GroupDetail::from(&formed("leader", &[("absent", 0), ("leader", 0)]));
    formed
        .members
        .get_mut("absent")
        .expect("member")
        .last_contact = None;
    let group = Wrapper::from_group_detail(formed);

    assert_eq!(Some(at(10_000)), group.next_change());
    let settled = group.settle_with_sessions(GROUP, at(0));
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

#[tokio::test]
async fn join_through_the_controller_removes_a_member_whose_session_has_lapsed() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;

    let now = SystemTime::now();
    let mut group = GroupDetail::from(&formed("leader", &[("leader", 0), ("lapsed", 0)]));
    for (member_id, last_contact) in [("leader", now), ("lapsed", now - Duration::from_secs(60))] {
        if let Some(member) = group.members.get_mut(member_id) {
            member.last_contact = Some(last_contact);
        }
    }

    _ = storage
        .update_group(GROUP, group, None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;

    // A new member gets MEMBER_ID_REQUIRED at once, after the coordinator has settled the group.
    let protocols = [JoinGroupRequestProtocol::default()
        .name("range".into())
        .metadata(Bytes::from_static(b"m"))];

    _ = controller
        .join(
            9,
            Some("client"),
            None,
            GROUP,
            SESSION_TIMEOUT_MS,
            Some(REBALANCE_TIMEOUT_MS),
            "",
            None,
            "consumer",
            Some(&protocols),
            None,
        )
        .await?;

    let (stored, _) = storage
        .group_with_version(GROUP)
        .await?
        .ok_or_else(|| Error::Message(String::from("the group isn't stored")))?;

    assert_eq!(
        vec!["leader".to_owned()],
        Wrapper::from_group_detail(stored).member_ids()
    );
    Ok(())
}
