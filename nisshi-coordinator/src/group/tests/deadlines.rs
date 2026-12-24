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

//! The waits that a group stores, and how `settle` takes the caller's word for which have passed.

use pretty_assertions::assert_eq;

use super::{
    super::*,
    group::{at, formed, forming, join_phase, pending_sync},
};

const REBALANCE_TIMEOUT: Duration = Duration::from_millis(60_000);

fn stored(deadline: Deadline, at: SystemTime, length: Duration) -> StoredDeadline {
    StoredDeadline {
        deadline,
        at,
        length,
    }
}

fn pending_member(member_id: &str) -> Deadline {
    Deadline::PendingMember(member_id.to_owned())
}

#[test]
fn deadlines_lists_each_wait_with_its_length() {
    let mut group = forming(
        "leader",
        &[("leader", 0)],
        join_phase(at(60_000), &["leader"]),
        None,
    );
    group.pending_members = BTreeMap::from([
        ("ahead".to_owned(), at(5_000)),
        ("past".to_owned(), at(0) - Duration::from_secs(1)),
        ("capped".to_owned(), at(0) + Duration::from_secs(7_200)),
    ]);

    assert_eq!(
        vec![
            stored(Deadline::Join, at(60_000), REBALANCE_TIMEOUT),
            stored(pending_member("ahead"), at(5_000), Duration::from_secs(5)),
            stored(
                pending_member("capped"),
                at(0) + Duration::from_secs(7_200),
                Duration::from_secs(60)
            ),
            stored(
                pending_member("past"),
                at(0) - Duration::from_secs(1),
                Duration::ZERO
            ),
        ],
        Wrapper::Forming(group).deadlines(
            at(0),
            &GroupCoordinatorConfig {
                max_session_timeout: Duration::from_secs(60),
                ..GroupCoordinatorConfig::default()
            }
        )
    );
}

#[test]
fn deadlines_gives_the_initial_delay_its_own_length() {
    let mut group = forming("leader", &[("leader", 0)], None, None);
    group.state.join_phase = Some(JoinPhase {
        deadline: at(3_000),
        joined: BTreeSet::from(["leader".to_owned()]),
        initial_delay: Some(InitialDelay {
            delay_ms: 3_000,
            remaining_ms: 57_000,
            new_member_added: false,
        }),
    });

    assert_eq!(
        vec![stored(Deadline::Join, at(3_000), Duration::from_secs(3))],
        Wrapper::Forming(group).deadlines(at(0), &GroupCoordinatorConfig::default())
    );
}

#[test]
fn deadlines_gives_the_sync_wait_the_rebalance_timeout() {
    let group = formed(
        "leader",
        &[("leader", 0), ("unsynced", 0)],
        pending_sync(at(60_000), &["unsynced"]),
    );

    assert_eq!(
        vec![stored(Deadline::Sync, at(60_000), REBALANCE_TIMEOUT)],
        Wrapper::Formed(group).deadlines(at(0), &GroupCoordinatorConfig::default())
    );
}

/// The caller times each wait, so a `now` long past every stored deadline changes nothing.
#[test]
fn settle_with_no_passed_wait_changes_nothing() {
    let mut group = forming(
        "leader",
        &[("leader", 0), ("absent", 0)],
        join_phase(at(60_000), &["leader"]),
        None,
    );
    group.pending_members = BTreeMap::from([("pending".to_owned(), at(10_000))]);
    let group = Wrapper::Forming(group);

    let settled = group.clone().settle(
        "group",
        at(0) + Duration::from_secs(3_600),
        &PassedDeadlines::default(),
    );

    assert_eq!(group, settled);
}

/// An entry with another stored value is about an earlier wait of the same kind.
#[test]
fn settle_ignores_a_passed_wait_with_another_stored_value() {
    let mut group = forming(
        "leader",
        &[("leader", 0), ("absent", 0)],
        join_phase(at(60_000), &["leader"]),
        None,
    );
    group.pending_members = BTreeMap::from([("pending".to_owned(), at(10_000))]);
    let group = Wrapper::Forming(group);

    let passed = PassedDeadlines::from_iter([
        (Deadline::Join, at(59_000)),
        (pending_member("pending"), at(9_000)),
        (Deadline::Sync, at(60_000)),
    ]);
    let settled = group.clone().settle("group", at(60_000), &passed);

    assert_eq!(group, settled);
}

#[test]
fn settle_ends_each_passed_wait() {
    let mut group = forming(
        "leader",
        &[("leader", 0), ("absent", 0)],
        join_phase(at(60_000), &["leader"]),
        None,
    );
    group.pending_members = BTreeMap::from([("pending".to_owned(), at(10_000))]);
    let group = Wrapper::Forming(group);

    let passed = PassedDeadlines::from_iter([
        (Deadline::Join, at(60_000)),
        (pending_member("pending"), at(10_000)),
    ]);
    let settled = group.settle("group", at(1_000), &passed);

    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
    assert_eq!(None, settled.join_phase());
    assert_eq!(
        vec![stored(Deadline::Sync, at(61_000), REBALANCE_TIMEOUT)],
        settled.deadlines(at(1_000), &GroupCoordinatorConfig::default())
    );
}

fn extending_initial_delay() -> Wrapper {
    let mut group = forming("leader", &[("leader", 0), ("late", 0)], None, None);
    group.generation_id = 0;
    group.state.join_phase = Some(JoinPhase {
        deadline: at(3_000),
        joined: BTreeSet::from(["leader".to_owned(), "late".to_owned()]),
        initial_delay: Some(InitialDelay {
            delay_ms: 3_000,
            remaining_ms: 57_000,
            new_member_added: true,
        }),
    });
    Wrapper::Forming(group)
}

#[test]
fn wall_clock_settlement_catches_up_after_both_initial_delays() {
    let group = extending_initial_delay();
    let waiting = group.clone().settle_with_sessions("group", at(5_999));
    assert_eq!(Some(at(6_000)), waiting.next_change());

    for now in [at(6_000), at(7_000)] {
        let settled = group.clone().settle_with_sessions("group", now);
        assert_eq!(None, settled.join_phase());
        assert_eq!(1, settled.generation_id());
        assert_eq!(Some(now + Duration::from_secs(10)), settled.next_change());
    }
}

/// The next delay of an empty group's join phase has a new deadline, which the caller has not
/// timed, so one call extends the phase once and doesn't also end it.
#[test]
fn a_passed_initial_delay_with_a_new_member_extends_the_phase_once() {
    let group = extending_initial_delay();
    let passed = PassedDeadlines::from_iter([(Deadline::Join, at(3_000))]);
    let settled = group.settle("group", at(10_000), &passed);

    assert_eq!(
        vec![stored(Deadline::Join, at(6_000), Duration::from_secs(3))],
        settled.deadlines(at(10_000), &GroupCoordinatorConfig::default())
    );
}

#[test]
fn a_static_member_gets_a_new_wait_when_wall_time_returns_to_the_start() {
    let mut group = forming(
        "leader",
        &[("leader", 0)],
        join_phase(at(60_000), &[]),
        None,
    );
    group
        .members
        .get_mut("leader")
        .unwrap()
        .join_response
        .group_instance_id = Some("instance".to_owned());
    let passed = PassedDeadlines::from_iter([(Deadline::Join, at(60_000))]);
    let settled = Wrapper::Forming(group).settle("group", at(0), &passed);
    let waits = settled.deadlines(at(0), &GroupCoordinatorConfig::default());
    assert_eq!(1, waits.len());
    assert_eq!(Deadline::Join, waits[0].deadline);
    assert_ne!(at(60_000), waits[0].at);
    assert_eq!(REBALANCE_TIMEOUT, waits[0].length);
}
