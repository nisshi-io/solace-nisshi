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

//! The expire-member step of the group state machine.

use pretty_assertions::assert_eq;

use super::{super::*, group};

const GROUP: &str = "group";

#[test]
fn member_whose_join_is_parked_is_not_expired() {
    let group = Wrapper::Forming(group::forming(
        "joined",
        &[("joined", 0), ("absent", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    ));

    assert!(group.is_parked("joined"));
    let (expired, expiry) =
        group
            .clone()
            .expire_member(group::at(20_000), "joined", &PassedDeadlines::default());

    assert_eq!(ExpireOutcome::Parked, expiry);
    assert_eq!(group, expired);
}

#[test]
fn member_whose_sync_is_parked_is_not_expired() {
    // The leader hasn't sent its assignment, and "synced" waits for it.
    let group = Wrapper::Forming(group::forming(
        "leader",
        &[("leader", 0), ("synced", 0)],
        None,
        group::pending_sync(group::at(60_000), &["leader"]),
    ));

    assert!(group.is_parked("synced"));
    let (expired, expiry) =
        group
            .clone()
            .expire_member(group::at(20_000), "synced", &PassedDeadlines::default());

    assert_eq!(ExpireOutcome::Parked, expiry);
    assert_eq!(group, expired);
}

#[test]
fn pending_member_id_is_not_parked_before_the_join_phase() {
    let mut group = Inner::new();
    _ = group
        .pending_members
        .insert("pending".to_owned(), group::at(10_000));
    let group = Wrapper::Forming(group);

    assert!(!group.is_parked("pending"));
    let (unchanged, expiry) =
        group
            .clone()
            .expire_member(group::at(0), "pending", &PassedDeadlines::default());
    assert_eq!(ExpireOutcome::NotAMember, expiry);
    assert_eq!(group, unchanged);
}

#[test]
fn unknown_member_is_not_parked_while_the_group_waits_for_the_leader() {
    let group = Wrapper::Forming(group::forming(
        "leader",
        &[("leader", 0)],
        None,
        group::pending_sync(group::at(60_000), &["leader"]),
    ));

    assert!(!group.is_parked("unknown"));
    let (unchanged, expiry) =
        group
            .clone()
            .expire_member(group::at(0), "unknown", &PassedDeadlines::default());
    assert_eq!(ExpireOutcome::NotAMember, expiry);
    assert_eq!(group, unchanged);
}

#[test]
fn unknown_member_is_not_expired() {
    let group = Wrapper::Formed(group::formed("leader", &[("leader", 0)], None));

    let (expired, expiry) =
        group
            .clone()
            .expire_member(group::at(20_000), "unknown", &PassedDeadlines::default());

    assert_eq!(ExpireOutcome::NotAMember, expiry);
    assert_eq!(group, expired);
}

#[test]
fn expiring_a_member_of_a_stable_group_starts_a_rebalance() {
    let group = Wrapper::Formed(group::formed(
        "leader",
        &[("leader", 0), ("follower", 0)],
        None,
    ));

    let (expired, expiry) =
        group.expire_member(group::at(20_000), "follower", &PassedDeadlines::default());

    assert_eq!(ExpireOutcome::Removed, expiry);
    assert_eq!(vec!["leader".to_owned()], expired.member_ids());
    assert_eq!(
        Some(group::at(20_000) + Duration::from_millis(60_000)),
        expired.join_phase().map(|join_phase| join_phase.deadline)
    );
}

#[test]
fn expiring_a_member_of_a_stable_group_also_removes_those_past_the_sync_deadline() {
    let group = Wrapper::Formed(group::formed(
        "leader",
        &[("leader", 15_000), ("expired", 0), ("unsynced", 15_000)],
        group::pending_sync(group::at(19_000), &["expired", "unsynced"]),
    ));
    let passed = PassedDeadlines::from_iter([(Deadline::Sync, group::at(19_000))]);

    let (expired, expiry) = group.expire_member(group::at(20_000), "expired", &passed);

    assert_eq!(ExpireOutcome::Removed, expiry);
    assert_eq!(vec!["leader".to_owned()], expired.member_ids());
}

/// The caller times the sync wait, so the wall clock passing the stored deadline removes no one.
#[test]
fn expiring_a_member_of_a_stable_group_keeps_those_whose_sync_wait_has_not_passed() {
    let group = Wrapper::Formed(group::formed(
        "leader",
        &[("leader", 15_000), ("expired", 0), ("unsynced", 15_000)],
        group::pending_sync(group::at(19_000), &["expired", "unsynced"]),
    ));

    let (expired, expiry) =
        group.expire_member(group::at(20_000), "expired", &PassedDeadlines::default());

    assert_eq!(ExpireOutcome::Removed, expiry);
    assert_eq!(
        vec!["leader".to_owned(), "unsynced".to_owned()],
        expired.member_ids()
    );
}

/// An entry for an earlier sync wait, with another stored deadline, ends nothing.
#[test]
fn expiring_a_member_ignores_a_passed_sync_wait_that_the_group_no_longer_has() {
    let group = Wrapper::Formed(group::formed(
        "leader",
        &[("leader", 15_000), ("expired", 0), ("unsynced", 15_000)],
        group::pending_sync(group::at(19_000), &["expired", "unsynced"]),
    ));
    let passed = PassedDeadlines::from_iter([(Deadline::Sync, group::at(18_000))]);

    let (expired, expiry) = group.expire_member(group::at(20_000), "expired", &passed);

    assert_eq!(ExpireOutcome::Removed, expiry);
    assert_eq!(2, expired.member_ids().len());
}

#[test]
fn expiring_the_leader_keeps_the_join_open_for_a_pending_id() {
    let mut group = group::forming(
        "absent",
        &[("absent", 0), ("joined", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    );
    _ = group
        .pending_members
        .insert("pending".to_owned(), group::at(30_000));

    let (group, expiry) = Wrapper::Forming(group).expire_member(
        group::at(20_000),
        "absent",
        &PassedDeadlines::default(),
    );

    assert_eq!(ExpireOutcome::Removed, expiry);
    assert_eq!(Some("joined"), group.leader());
    assert_eq!(
        Some(group::at(60_000)),
        group.join_phase().map(|phase| phase.deadline)
    );
    assert_eq!(1, group.generation_id());
}

#[test]
fn expiry_while_waiting_for_the_leader_keeps_other_members_past_the_sync_deadline() {
    let group = Wrapper::Forming(group::forming(
        "leader",
        &[("leader", 0), ("synced", 0), ("unsynced", 15_000)],
        None,
        group::pending_sync(group::at(19_000), &["leader", "unsynced"]),
    ));

    let passed = PassedDeadlines::from_iter([(Deadline::Sync, group::at(19_000))]);
    let (group, expiry) = group.expire_member(group::at(20_000), "leader", &passed);

    assert_eq!(ExpireOutcome::Removed, expiry);
    assert_eq!(Some(group::at(20_000)), group.last_contact("synced"));
    assert_eq!(Some(group::at(15_000)), group.last_contact("unsynced"));
    assert!(group.join_phase().is_some());
}

#[test]
fn settle_leaves_sessions_to_the_expire_member_step() {
    let group = Wrapper::Formed(group::formed(
        "leader",
        &[("leader", 0), ("follower", 0)],
        None,
    ));

    let settled = group
        .clone()
        .settle(GROUP, group::at(20_000), &PassedDeadlines::default());
    assert_eq!(group, settled);

    let settled = group.settle_with_sessions(GROUP, group::at(20_000));
    assert!(settled.member_ids().is_empty());
}

#[test]
fn expiry_that_ends_the_join_phase_keeps_the_members_that_joined() {
    let group = Wrapper::Forming(group::forming(
        "joined",
        &[("absent", 0), ("joined", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    ));

    let settled = group.settle_with_sessions(GROUP, group::at(20_000));

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(None, settled.join_phase());
}

#[test]
fn expiry_that_starts_a_rebalance_keeps_the_members_that_synced() {
    let group = Wrapper::Forming(group::forming(
        "late",
        &[("late", 0), ("synced", 0)],
        None,
        group::pending_sync(group::at(60_000), &["late"]),
    ));

    let settled = group.settle_with_sessions(GROUP, group::at(20_000));

    assert_eq!(vec!["synced".to_owned()], settled.member_ids());
    assert_eq!(Some("synced"), settled.leader());
    assert_eq!(
        Some(group::at(20_000) + Duration::from_millis(60_000)),
        settled.join_phase().map(|join_phase| join_phase.deadline)
    );
}

#[test]
fn an_expired_static_member_leaves_before_the_join_deadline_restarts_sessions() {
    let mut forming = group::forming(
        "joined",
        &[("joined", 0), ("absent", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    );
    forming
        .members
        .get_mut("absent")
        .expect("static member")
        .join_response
        .group_instance_id = Some("instance".into());

    let settled = Wrapper::Forming(forming).settle_with_sessions(GROUP, group::at(61_000));

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(Some(group::at(61_000)), settled.last_contact("joined"));
}

#[test]
fn the_earliest_member_deadline_expires_only_the_short_session() {
    let mut formed = group::formed("leader", &[("short", 0), ("leader", 0)], None);
    formed
        .members
        .get_mut("short")
        .expect("member")
        .session_timeout_ms = Some(6_000);
    let group = Wrapper::Formed(formed);

    assert_eq!(Some(group::at(6_000)), group.next_change());
    let before = group.clone().settle_with_sessions(GROUP, group::at(5_999));
    assert_eq!(group, before);
    let settled = group.settle_with_sessions(GROUP, group::at(6_000));
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

#[test]
fn a_member_without_a_last_contact_expires_at_once() {
    let mut formed = group::formed("leader", &[("absent", 0), ("leader", 0)], None);
    formed
        .members
        .get_mut("absent")
        .expect("member")
        .last_contact = None;
    let group = Wrapper::Formed(formed);

    assert_eq!(Some(group::at(10_000)), group.next_change());
    let settled = group.settle_with_sessions(GROUP, group::at(0));
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

#[test]
fn expiring_five_thousand_absent_members_replaces_the_leader_and_completes_one_join() {
    let ids: Vec<_> = (0..10_000)
        .map(|index| format!("member-{index:04}"))
        .collect();
    let contacts: Vec<_> = ids.iter().map(|id| (id.as_str(), 0)).collect();
    let joined: Vec<_> = ids[..5_000].iter().map(String::as_str).collect();
    let group = Wrapper::Forming(group::forming(
        &ids[5_000],
        &contacts,
        group::join_phase(group::at(60_000), &joined),
        None,
    ));

    let settled = group.settle_with_sessions(GROUP, group::at(20_000));

    assert_eq!(joined, settled.member_ids());
    assert_eq!(Some(joined[0]), settled.leader());
    assert_eq!(2, settled.generation_id());
    assert_eq!(None, settled.join_phase());
    assert_eq!(Some(group::at(20_000)), settled.last_contact(joined[0]));
}
