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

fn removed(member_ids: &[&str]) -> ExpireOutcome {
    ExpireOutcome::Removed {
        member_ids: member_ids
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
    }
}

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

    assert_eq!(removed(&["follower"]), expiry);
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

    assert_eq!(removed(&["expired", "unsynced"]), expiry);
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

    assert_eq!(removed(&["expired"]), expiry);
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

    assert_eq!(removed(&["expired"]), expiry);
    assert_eq!(2, expired.member_ids().len());
}

#[test]
fn expiring_the_leader_reports_its_id_and_keeps_the_join_open_for_a_pending_id() {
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

    assert_eq!(removed(&["absent"]), expiry);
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

    let (group, expiry) =
        group.expire_member(group::at(20_000), "leader", &PassedDeadlines::default());

    assert_eq!(removed(&["leader"]), expiry);
    assert_eq!(Some(group::at(20_000)), group.last_contact("synced"));
    assert_eq!(Some(group::at(15_000)), group.last_contact("unsynced"));
    assert!(group.join_phase().is_some());
}
