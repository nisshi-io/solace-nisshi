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

//! Tests of session expiry on the monotonic clock. A session starts when the coordinator
//! first reads a stored contact.

use nisshi_coordinator::PassedDeadlines;
use pretty_assertions::assert_eq;

use super::{
    super::*,
    group::{self, REBALANCE_TIMEOUT_MS, SESSION_TIMEOUT_MS},
    join_group::{self, GROUP},
};

pub(super) const SESSION_TIMEOUT: Duration = Duration::from_millis(10_000);

/// Returns the instant `millis` after the start of a test, on the monotonic clock.
pub(super) fn monotonic_at(start: tokio::time::Instant, millis: u64) -> tokio::time::Instant {
    start + Duration::from_millis(millis)
}

/// Returns what the coordinator reads of `group` at the start of a test.
pub(super) fn read_at(group: &Wrapper, start: tokio::time::Instant) -> FirstReads {
    let mut reads = FirstReads::new(GroupCoordinatorConfig::default());
    super::observe(&mut reads, group, group::at(0), start);
    reads
}

/// Settles `group` at `millis` after the start of a test, on both clocks.
pub(super) fn settle_at(
    group: Wrapper,
    first_reads: &FirstReads,
    start: tokio::time::Instant,
    millis: u64,
) -> Wrapper {
    settle_with_sessions(
        group,
        GROUP,
        group::at(millis),
        first_reads,
        monotonic_at(start, millis),
    )
    .0
}

/// The join phase lasts its rebalance timeout, 60 s, from the coordinator's first read. Its stored
/// deadline, 2 s ahead of the wall clock, only identifies it, so the next change is the end of
/// "absent"'s session at 10 s.
#[test]
fn next_change_times_the_join_phase_from_its_first_read() {
    let group = group::forming(
        "joined",
        &[("joined", 0), ("absent", 0)],
        group::join_phase(group::at(6_000), &["joined"]),
        None,
    );
    let start = tokio::time::Instant::now();
    let first_reads = read_at(&group, start);
    let monotonic_now = monotonic_at(start, 1_000);

    assert_eq!(
        Some(start + SESSION_TIMEOUT),
        next_change(&group, GROUP, &first_reads, group::at(4_000), monotonic_now)
    );
}

#[test]
fn settle_leaves_sessions_to_the_expire_member_step() {
    let start = tokio::time::Instant::now();
    let group = group::formed("leader", &[("leader", 0), ("follower", 0)]);
    let first_reads = read_at(&group, start);

    let settled = group
        .clone()
        .settle(GROUP, group::at(20_000), &PassedDeadlines::default());
    assert_eq!(group, settled);

    let settled = settle_at(group, &first_reads, start, 20_000);
    assert!(settled.member_ids().is_empty());
}

#[test]
fn session_lapses_when_the_whole_timeout_has_passed() {
    let start = tokio::time::Instant::now();
    let mut first_reads = read_at(
        &group::formed("leader", &[("leader", 0), ("follower", 0)]),
        start,
    );

    let group = group::formed("leader", &[("leader", 9_000), ("follower", 0)]);
    super::observe(
        &mut first_reads,
        &group,
        group::at(9_000),
        monotonic_at(start, 9_000),
    );

    let settled = settle_at(group.clone(), &first_reads, start, 9_999);
    assert_eq!(group, settled);

    let settled = settle_at(group, &first_reads, start, 10_000);
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

#[test]
fn expiry_that_ends_the_join_phase_keeps_the_members_that_joined() {
    // Both sessions have lapsed. "joined" is parked until "absent" goes, and the join phase that
    // then ends restarts its session.
    let group = group::forming(
        "joined",
        &[("absent", 0), ("joined", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    );
    let start = tokio::time::Instant::now();
    let first_reads = read_at(&group, start);

    let settled = settle_at(group, &first_reads, start, 20_000);

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(None, settled.join_phase());
}

#[test]
fn expiry_that_starts_a_rebalance_keeps_the_members_that_synced() {
    // Both sessions have lapsed. "synced" is parked until "late" goes, and the rebalance that then
    // starts restarts its session.
    let group = group::forming(
        "late",
        &[("late", 0), ("synced", 0)],
        None,
        group::pending_sync(group::at(60_000), &["late"]),
    );
    let start = tokio::time::Instant::now();
    let first_reads = read_at(&group, start);

    let settled = settle_at(group, &first_reads, start, 20_000);

    assert_eq!(vec!["synced".to_owned()], settled.member_ids());
    assert_eq!(Some("synced"), settled.leader());
    assert_eq!(
        Some(group::at(20_000) + Duration::from_millis(60_000)),
        settled.join_phase().map(|join_phase| join_phase.deadline)
    );
}

#[test]
fn an_expired_static_member_leaves_before_the_join_deadline_restarts_sessions() {
    let mut forming = GroupDetail::from(&group::forming(
        "joined",
        &[("joined", 0), ("absent", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    ));
    forming
        .members
        .get_mut("absent")
        .expect("static member")
        .join_response
        .group_instance_id = Some("instance".into());

    let group = Wrapper::from_group_detail(forming);
    let start = tokio::time::Instant::now();
    let first_reads = read_at(&group, start);
    let settled = settle_at(group, &first_reads, start, 61_000);

    assert_eq!(vec!["joined".to_owned()], settled.member_ids());
    assert_eq!(2, settled.generation_id());
    assert_eq!(Some(group::at(61_000)), settled.last_contact("joined"));
}

#[test]
fn a_member_without_a_last_contact_expires_at_once() {
    let mut formed = GroupDetail::from(&group::formed("leader", &[("absent", 0), ("leader", 0)]));
    formed
        .members
        .get_mut("absent")
        .expect("member")
        .last_contact = None;
    let group = Wrapper::from_group_detail(formed);

    let start = tokio::time::Instant::now();
    let first_reads = read_at(&group, start);
    assert_eq!(
        Some(start),
        next_change(&group, GROUP, &first_reads, group::at(0), start)
    );
    let settled = settle_at(group, &first_reads, start, 0);
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

/// The coordinator gives the lapsed member a whole session from its first read of the group,
/// because it can't know how long the member was silent before. Once the session has passed on
/// the monotonic clock, a join removes the member, and keeps the leader, which sent a heartbeat.
#[tokio::test(start_paused = true)]
async fn join_through_the_controller_removes_a_member_whose_session_has_lapsed() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;

    let now = SystemTime::now();
    let mut group = GroupDetail::from(&group::formed("leader", &[("leader", 0), ("lapsed", 0)]));
    for (member_id, last_contact) in [("leader", now), ("lapsed", now - Duration::from_secs(60))] {
        if let Some(member) = group.members.get_mut(member_id) {
            member.last_contact = Some(last_contact);
        }
    }

    _ = storage
        .update_group(GROUP, group, None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;

    let described = describe(&controller).await?;
    assert_eq!(vec!["lapsed".to_owned(), "leader".to_owned()], described);

    tokio::time::advance(SESSION_TIMEOUT - Duration::from_millis(1)).await;

    let Body::HeartbeatResponse(heartbeat) = controller.heartbeat(GROUP, 1, "leader", None).await?
    else {
        return Err(Error::Message(String::from("not a Heartbeat response")));
    };
    assert_eq!(i16::from(ErrorCode::None), heartbeat.error_code);

    tokio::time::advance(Duration::from_millis(2)).await;

    // A new member gets MEMBER_ID_REQUIRED at once, after the coordinator has settled the group.
    let protocols = join_group::protocols(b"m");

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

/// Returns the ids of the members that `controller` describes in the group, in order.
pub(super) async fn describe<O>(controller: &Controller<O>) -> Result<Vec<String>>
where
    O: Storage + Clone,
{
    let Body::DescribeGroupsResponse(response) = controller
        .describe_groups(Some(&[GROUP.to_owned()]), false)
        .await?
    else {
        return Err(Error::Message(String::from(
            "not a DescribeGroups response",
        )));
    };

    let mut member_ids = response
        .groups
        .unwrap_or_default()
        .into_iter()
        .flat_map(|group| group.members.unwrap_or_default())
        .map(|member| member.member_id)
        .collect::<Vec<_>>();

    member_ids.sort();
    Ok(member_ids)
}
