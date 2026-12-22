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

//! The expire-member step of the group state machine, and the coordinator's expiry of members
//! whose stored last contact is older than the session timeout.

use nisshi_storage::ArcDynStorage;
use pretty_assertions::assert_eq;

use super::super::*;

const GROUP: &str = "group";
pub(super) const SESSION_TIMEOUT_MS: i32 = 10_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;

/// Returns the time `millis` after the start of a test.
pub(super) fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

/// Returns members with the given ids, each last in contact at the given time.
pub(super) fn members(last_contacts: &[(&str, u64)]) -> BTreeMap<String, Member> {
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
fn forming(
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

fn removed(member_ids: &[&str]) -> Expiry {
    Expiry::Removed {
        removed: member_ids
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
    }
}

#[test]
fn member_whose_join_is_parked_is_not_expired() {
    let group = Wrapper::Forming(forming(
        "joined",
        &[("joined", 0), ("absent", 0)],
        join_phase(at(60_000), &["joined"]),
        None,
    ));

    assert!(group.is_parked("joined"));
    let (expired, expiry) = group.clone().expire_member(at(20_000), "joined");

    assert_eq!(Expiry::Parked, expiry);
    assert_eq!(group, expired);
}

#[test]
fn member_whose_sync_is_parked_is_not_expired() {
    // The leader hasn't sent its assignment, and "synced" waits for it.
    let group = Wrapper::Forming(forming(
        "leader",
        &[("leader", 0), ("synced", 0)],
        None,
        pending_sync(at(60_000), &["leader"]),
    ));

    assert!(group.is_parked("synced"));
    let (expired, expiry) = group.clone().expire_member(at(20_000), "synced");

    assert_eq!(Expiry::Parked, expiry);
    assert_eq!(group, expired);
}

#[test]
fn pending_member_id_is_not_parked_before_the_join_phase() {
    let mut group = Inner::new();
    _ = group
        .pending_members
        .insert("pending".to_owned(), at(10_000));
    let group = Wrapper::Forming(group);

    assert!(!group.is_parked("pending"));
    let (_, expiry) = group.expire_member(at(0), "pending");
    assert_eq!(Expiry::NotAMember, expiry);
}

#[test]
fn unknown_member_is_not_parked_while_the_group_waits_for_the_leader() {
    let group = Wrapper::Forming(forming(
        "leader",
        &[("leader", 0)],
        None,
        pending_sync(at(60_000), &["leader"]),
    ));

    assert!(!group.is_parked("unknown"));
    let (_, expiry) = group.expire_member(at(0), "unknown");
    assert_eq!(Expiry::NotAMember, expiry);
}

#[test]
fn unknown_member_is_not_expired() {
    let group = Wrapper::Formed(formed("leader", &[("leader", 0)], None));

    let (expired, expiry) = group.clone().expire_member(at(20_000), "unknown");

    assert_eq!(Expiry::NotAMember, expiry);
    assert_eq!(group, expired);
}

#[test]
fn expiring_a_member_of_a_stable_group_starts_a_rebalance() {
    let group = Wrapper::Formed(formed("leader", &[("leader", 0), ("follower", 0)], None));

    let (expired, expiry) = group.expire_member(at(20_000), "follower");

    assert_eq!(removed(&["follower"]), expiry);
    assert_eq!(vec!["leader".to_owned()], expired.member_ids());
    assert_eq!(
        Some(at(20_000) + Duration::from_millis(60_000)),
        expired.join_phase().map(|join_phase| join_phase.deadline)
    );
}

#[test]
fn expiring_a_member_of_a_stable_group_also_removes_those_past_the_sync_deadline() {
    let group = Wrapper::Formed(formed(
        "leader",
        &[("leader", 15_000), ("expired", 0), ("unsynced", 15_000)],
        pending_sync(at(19_000), &["unsynced"]),
    ));

    let (expired, expiry) = group.expire_member(at(20_000), "expired");

    assert_eq!(removed(&["expired", "unsynced"]), expiry);
    assert_eq!(vec!["leader".to_owned()], expired.member_ids());
}

#[test]
fn expiring_the_leader_reports_its_id_and_keeps_the_join_open_for_a_pending_id() {
    let mut group = forming(
        "absent",
        &[("absent", 0), ("joined", 0)],
        join_phase(at(60_000), &["joined"]),
        None,
    );
    _ = group
        .pending_members
        .insert("pending".to_owned(), at(30_000));

    let (group, expiry) = Wrapper::Forming(group).expire_member(at(20_000), "absent");

    assert_eq!(removed(&["absent"]), expiry);
    assert_eq!(Some("joined"), group.leader());
    assert_eq!(
        Some(at(60_000)),
        group.join_phase().map(|phase| phase.deadline)
    );
    assert_eq!(1, group.generation_id());
}

#[test]
fn expiry_while_waiting_for_the_leader_keeps_other_members_past_the_sync_deadline() {
    let group = Wrapper::Forming(forming(
        "leader",
        &[("leader", 0), ("synced", 0), ("unsynced", 15_000)],
        None,
        pending_sync(at(19_000), &["leader", "unsynced"]),
    ));

    let (group, expiry) = group.expire_member(at(20_000), "leader");

    assert_eq!(removed(&["leader"]), expiry);
    assert_eq!(Some(at(20_000)), group.last_contact("synced"));
    assert_eq!(Some(at(15_000)), group.last_contact("unsynced"));
    assert!(group.join_phase().is_some());
}

#[test]
fn settle_leaves_sessions_to_the_expire_member_step() {
    let group = Wrapper::Formed(formed("leader", &[("leader", 0), ("follower", 0)], None));

    let settled = group.clone().settle(GROUP, at(20_000));
    assert_eq!(group, settled);

    let settled = group.settle_with_sessions(GROUP, at(20_000));
    assert!(settled.member_ids().is_empty());
}

#[test]
fn expiry_that_ends_the_join_phase_keeps_the_members_that_joined() {
    // "joined" comes after "absent" so the session check sees the new generation.
    let group = Wrapper::Forming(forming(
        "joined",
        &[("absent", 0), ("joined", 0)],
        join_phase(at(60_000), &["joined"]),
        None,
    ));

    let settled = group.settle_with_sessions(GROUP, at(20_000));

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(None, settled.join_phase());
}

#[test]
fn expiry_that_starts_a_rebalance_keeps_the_members_that_synced() {
    // "synced" comes after "late" so the session check sees the new join phase.
    let group = Wrapper::Forming(forming(
        "late",
        &[("late", 0), ("synced", 0)],
        None,
        pending_sync(at(60_000), &["late"]),
    ));

    let settled = group.settle_with_sessions(GROUP, at(20_000));

    assert_eq!(vec!["synced".to_owned()], settled.member_ids());
    assert_eq!(
        Some(at(20_000) + Duration::from_millis(60_000)),
        settled.join_phase().map(|join_phase| join_phase.deadline)
    );
}

async fn controller_with_expired_member() -> Result<Controller<ArcDynStorage>> {
    let storage = super::storage("cluster", 111).await?;

    let now = SystemTime::now();
    let mut group = formed("leader", &[("leader", 0), ("expired", 0)], None);
    for (member_id, last_contact) in [("leader", now), ("expired", now - Duration::from_secs(60))] {
        if let Some(member) = group.members.get_mut(member_id) {
            member.last_contact = Some(last_contact);
        }
    }

    _ = storage
        .update_group(GROUP, GroupDetail::from(&Wrapper::Formed(group)), None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;

    Controller::with_storage(storage)
}

#[tokio::test]
async fn join_through_the_controller_removes_a_member_whose_session_has_expired() -> Result<()> {
    let controller = controller_with_expired_member().await?;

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

    let (stored, _) = controller.stored_group(GROUP).await?;
    assert_eq!(vec!["leader".to_owned()], stored.member_ids());
    Ok(())
}

#[tokio::test]
async fn sync_rejects_and_removes_an_expired_member() -> Result<()> {
    let controller = controller_with_expired_member().await?;

    let body = controller
        .sync(GROUP, 1, "expired", None, None, None, None)
        .await?;

    let response = SyncGroupResponse::try_from(body).expect("a sync response");
    assert_eq!(i16::from(ErrorCode::UnknownMemberId), response.error_code);
    let (stored, _) = controller.stored_group(GROUP).await?;
    assert_eq!(vec!["leader".to_owned()], stored.member_ids());
    Ok(())
}

#[tokio::test]
async fn leave_reports_an_expired_member_as_unknown_and_removes_it() -> Result<()> {
    let controller = controller_with_expired_member().await?;
    let members = [MemberIdentity::default().member_id("expired".into())];

    let body = controller.leave(GROUP, None, Some(&members)).await?;

    let response = LeaveGroupResponse::try_from(body).expect("a leave response");
    assert_eq!(i16::from(ErrorCode::None), response.error_code);
    assert_eq!(
        Some(vec![
            MemberResponse::default()
                .member_id("expired".into())
                .error_code(ErrorCode::UnknownMemberId.into())
        ]),
        response.members
    );
    let (stored, _) = controller.stored_group(GROUP).await?;
    assert_eq!(vec!["leader".to_owned()], stored.member_ids());
    Ok(())
}
