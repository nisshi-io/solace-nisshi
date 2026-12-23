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

//! Tests of the clock on which `Controller` times a group's deadlines: the monotonic clock, from
//! the moment the coordinator first reads each stored deadline. The wall clock only stamps
//! deadlines, and gives a pending member id the time it has left at the first read.

use bytes::Bytes;
use nisshi_sans_io::join_group_response::JoinGroupResponseMember;
use nisshi_storage::{
    GroupMember, GroupRebalance, GroupState, InitialDelay, JoinPhase, PendingSync,
};
use pretty_assertions::assert_eq;

use super::{
    super::*,
    group::{at, join_phase, pending_sync},
    join_group::GROUP,
    session_expiry::monotonic_at,
};

/// Longer than any wait in these tests, so that only the deadline under test ends a wait.
const LONG_SESSION_TIMEOUT_MS: i32 = 120_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;
const REBALANCE_TIMEOUT: Duration = Duration::from_millis(60_000);

fn forming_state(leader: &str) -> GroupState {
    GroupState::Forming {
        protocol_type: Some("consumer".to_owned()),
        protocol_name: Some("range".to_owned()),
        leader: Some(leader.to_owned()),
    }
}

fn formed_state(leader: &str) -> GroupState {
    GroupState::Formed {
        protocol_type: "consumer".to_owned(),
        protocol_name: "range".to_owned(),
        leader: leader.to_owned(),
        assignments: BTreeMap::new(),
    }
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

/// Returns a group at generation 1, each member last in contact at the given time, with a
/// session timeout longer than the rebalance timeout.
fn detail(
    state: GroupState,
    last_contacts: &[(&str, u64)],
    rebalance: GroupRebalance,
) -> GroupDetail {
    GroupDetail {
        session_timeout_ms: LONG_SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: members(last_contacts),
        generation_id: 1,
        skip_assignment: Some(false),
        inception: at(0),
        state,
        rebalance: Box::new(rebalance),
    }
}

/// Returns `group` with the session timeout of `member_id` set to `session_timeout_ms`.
fn with_session_timeout(
    mut group: GroupDetail,
    member_id: &str,
    session_timeout_ms: i32,
) -> GroupDetail {
    if let Some(member) = group.members.get_mut(member_id) {
        member.session_timeout_ms = Some(session_timeout_ms);
    }
    group
}

/// Returns a group in a join phase that ends at `deadline`, which "leader" has joined and
/// "absent" has not.
fn joining(deadline: SystemTime) -> Wrapper {
    Wrapper::from_group_detail(detail(
        forming_state("leader"),
        &[("leader", 0), ("absent", 0)],
        GroupRebalance {
            join_phase: join_phase(deadline, &["leader"]),
            ..GroupRebalance::default()
        },
    ))
}

/// Returns a stable group led by "leader" with one pending member id that expires at `expires`.
fn with_pending_member(expires: SystemTime) -> Wrapper {
    Wrapper::from_group_detail(detail(
        formed_state("leader"),
        &[("leader", 0)],
        GroupRebalance {
            pending_members: BTreeMap::from([("pending".to_owned(), expires)]),
            ..GroupRebalance::default()
        },
    ))
}

/// Returns what this coordinator has read of `group`, as first read at `wall` and `monotonic`.
fn first_read(group: &Wrapper, wall: SystemTime, monotonic: tokio::time::Instant) -> FirstReads {
    let mut reads = FirstReads::new(GroupCoordinatorConfig::default());
    reads.observe(GROUP, group, wall, monotonic);
    reads
}

fn settle(
    group: &Wrapper,
    reads: &FirstReads,
    wall: SystemTime,
    monotonic: tokio::time::Instant,
) -> Wrapper {
    settle_with_sessions(group.clone(), GROUP, wall, reads, monotonic).0
}

fn pending_member_ids(group: &Wrapper) -> Vec<String> {
    GroupDetail::from(group)
        .rebalance
        .pending_members
        .into_keys()
        .collect()
}

fn ids(member_ids: &[&str]) -> Vec<String> {
    member_ids
        .iter()
        .map(|member_id| (*member_id).to_owned())
        .collect()
}

#[test]
fn a_forward_wall_clock_jump_does_not_end_the_join_phase() {
    let start = tokio::time::Instant::now();
    let group = joining(at(60_000));
    let reads = first_read(&group, at(0), start);

    // The wall clock moves 130 s, past the deadline, while the monotonic clock moves 1 s.
    let jumped = at(130_000);
    assert_eq!(
        group,
        settle(&group, &reads, jumped, monotonic_at(start, 1_000))
    );
    assert_eq!(
        group,
        settle(&group, &reads, jumped, monotonic_at(start, 59_999))
    );

    let ended = settle(&group, &reads, jumped, monotonic_at(start, 60_000));
    assert_eq!(None, ended.join_phase());
    assert_eq!(ids(&["leader"]), ended.member_ids());
    assert_eq!(2, ended.generation_id());
}

#[test]
fn a_backward_wall_clock_jump_still_ends_the_join_phase() {
    let start = tokio::time::Instant::now();
    let group = joining(at(60_000));
    let reads = first_read(&group, at(0), start);

    let jumped = at(0) - Duration::from_secs(60);
    assert_eq!(
        group,
        settle(&group, &reads, jumped, monotonic_at(start, 59_999))
    );

    let ended = settle(&group, &reads, jumped, monotonic_at(start, 60_000));
    assert_eq!(None, ended.join_phase());
    assert_eq!(ids(&["leader"]), ended.member_ids());
}

#[test]
fn a_forward_wall_clock_jump_removes_no_member_pending_sync() {
    let start = tokio::time::Instant::now();
    let group = Wrapper::from_group_detail(detail(
        forming_state("leader"),
        &[("leader", 0), ("unsynced", 0)],
        GroupRebalance {
            pending_sync: pending_sync(at(60_000), &["unsynced"]),
            ..GroupRebalance::default()
        },
    ));
    let reads = first_read(&group, at(0), start);

    let jumped = at(130_000);
    assert_eq!(
        group,
        settle(&group, &reads, jumped, monotonic_at(start, 1_000))
    );
    assert_eq!(
        group,
        settle(&group, &reads, jumped, monotonic_at(start, 59_999))
    );

    let ended = settle(&group, &reads, jumped, monotonic_at(start, 60_000));
    assert_eq!(ids(&["leader"]), ended.member_ids());
}

#[test]
fn a_forward_wall_clock_jump_keeps_a_pending_member_id() {
    let start = tokio::time::Instant::now();
    let group = with_pending_member(at(10_000));
    let reads = first_read(&group, at(0), start);

    let jumped = at(3_600_000);
    for millis in [1_000, 9_999] {
        let settled = settle(&group, &reads, jumped, monotonic_at(start, millis));
        assert_eq!(
            ids(&["pending"]),
            pending_member_ids(&settled),
            "at {millis} ms"
        );
    }

    let settled = settle(&group, &reads, jumped, monotonic_at(start, 10_000));
    assert!(pending_member_ids(&settled).is_empty());
}

/// A broker that did not give out the id reads its expiry on its own wall clock, here 2 s ahead
/// of the broker that did. It counts that skew once, at its first read, and never again.
#[test]
fn a_broker_that_did_not_give_out_a_pending_id_counts_skew_once() {
    let start = tokio::time::Instant::now();
    let group = with_pending_member(at(10_000));
    let reads = first_read(&group, at(2_000), start);

    let settled = settle(&group, &reads, at(3_602_000), monotonic_at(start, 7_999));
    assert_eq!(ids(&["pending"]), pending_member_ids(&settled));

    let settled = settle(
        &group,
        &reads,
        at(0) - Duration::from_secs(3_600),
        monotonic_at(start, 8_000),
    );
    assert!(pending_member_ids(&settled).is_empty());
}

/// "lapsed" has a session timeout of its own, 10 s, so its session ends 10 s into the 60 s sync
/// wait. The rebalance that its removal starts ends the wait for "unsynced", which then has to
/// rejoin, as in Kafka.
#[test]
fn a_forward_wall_clock_jump_keeps_a_member_pending_sync_when_another_expires() {
    let start = tokio::time::Instant::now();
    let group = Wrapper::from_group_detail(with_session_timeout(
        detail(
            formed_state("leader"),
            &[("lapsed", 0), ("leader", 0), ("unsynced", 0)],
            GroupRebalance {
                pending_sync: pending_sync(at(60_000), &["unsynced"]),
                ..GroupRebalance::default()
            },
        ),
        "lapsed",
        10_000,
    ));
    let reads = first_read(&group, at(0), start);

    let settled = settle(&group, &reads, at(130_000), monotonic_at(start, 10_000));

    assert_eq!(ids(&["leader", "unsynced"]), settled.member_ids());
    assert!(settled.join_phase().is_some(), "{settled}");
}

/// The sync wait ends at 60 s on the monotonic clock while the wall clock has moved back. Then
/// "lapsed", whose last contact the coordinator read at 55 s, ends its 10 s session. "unsynced"
/// still heartbeats, so only the sync wait can remove it.
#[test]
fn a_backward_wall_clock_jump_removes_a_member_past_the_sync_wait_when_another_expires() {
    let start = tokio::time::Instant::now();
    let stored = |lapsed_contact| {
        Wrapper::from_group_detail(with_session_timeout(
            detail(
                formed_state("leader"),
                &[("lapsed", lapsed_contact), ("leader", 0), ("unsynced", 0)],
                GroupRebalance {
                    pending_sync: pending_sync(at(60_000), &["unsynced"]),
                    ..GroupRebalance::default()
                },
            ),
            "lapsed",
            10_000,
        ))
    };

    let mut reads = first_read(&stored(0), at(0), start);
    let group = stored(55_000);
    reads.observe(GROUP, &group, at(55_000), monotonic_at(start, 55_000));

    let settled = settle(
        &group,
        &reads,
        at(0) - Duration::from_secs(60),
        monotonic_at(start, 65_000),
    );

    assert_eq!(ids(&["leader"]), settled.member_ids());
}

/// A JoinGroup v0 member has no rebalance timeout, so the coordinator stores its session timeout
/// as the group's (`version_0_join_uses_the_session_timeout_as_the_rebalance_timeout`). Its join
/// phase lasts that long on the monotonic clock. "v0" heartbeats through the phase but doesn't
/// rejoin.
#[test]
fn a_version_0_member_gets_its_session_timeout_as_the_join_phase() {
    let start = tokio::time::Instant::now();
    let stored = |v0_contact| {
        Wrapper::from_group_detail(GroupDetail {
            session_timeout_ms: 10_000,
            rebalance_timeout_ms: Some(10_000),
            ..detail(
                forming_state("new"),
                &[("new", 0), ("v0", v0_contact)],
                GroupRebalance {
                    join_phase: join_phase(at(10_000), &["new"]),
                    ..GroupRebalance::default()
                },
            )
        })
    };

    let group = stored(0);
    let mut reads = first_read(&group, at(0), start);
    assert_eq!(
        group,
        settle(&group, &reads, at(80_000), monotonic_at(start, 1_000))
    );

    let group = stored(9_000);
    reads.observe(GROUP, &group, at(9_000), monotonic_at(start, 9_000));
    assert_eq!(
        group,
        settle(&group, &reads, at(9_999), monotonic_at(start, 9_999))
    );

    let ended = settle(&group, &reads, at(10_000), monotonic_at(start, 10_000));
    assert_eq!(None, ended.join_phase());
    assert_eq!(ids(&["new"]), ended.member_ids());
}

#[test]
fn next_change_is_the_earliest_deadline_on_the_monotonic_clock() {
    let start = tokio::time::Instant::now();
    let group = joining(at(60_000));
    let reads = first_read(&group, at(0), start);

    // The wall clock reads an hour on, which the end of the join phase does not follow.
    assert_eq!(
        Some(start + REBALANCE_TIMEOUT),
        next_change(
            &group,
            GROUP,
            &reads,
            at(3_600_000),
            monotonic_at(start, 5_000)
        )
    );
}

/// Stores `group`, with each member's last contact at `last_contact`.
async fn store(
    storage: &impl Storage,
    mut group: GroupDetail,
    last_contact: SystemTime,
) -> Result<()> {
    for member in group.members.values_mut() {
        member.last_contact = Some(last_contact);
    }

    storage
        .update_group(GROUP, group, None)
        .await
        .map(|_| ())
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))
}

/// Returns the state of the group that `controller` describes, and its members' ids in order.
async fn described<O>(controller: &Controller<O>) -> Result<(String, Vec<String>)>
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

    let group = response
        .groups
        .unwrap_or_default()
        .into_iter()
        .next()
        .ok_or_else(|| Error::Message(String::from("no group described")))?;

    let mut member_ids = group
        .members
        .unwrap_or_default()
        .into_iter()
        .map(|member| member.member_id)
        .collect::<Vec<_>>();
    member_ids.sort();

    Ok((group.group_state, member_ids))
}

fn state(group_state: &str, member_ids: &[&str]) -> (String, Vec<String>) {
    (group_state.to_owned(), ids(member_ids))
}

/// A coordinator that has not read the group before, as after a restart, gives the join phase a
/// whole rebalance timeout from its first read, as a Kafka coordinator that loads a group starts
/// any rebalance afresh.
#[tokio::test(start_paused = true)]
async fn a_restarted_coordinator_gives_the_join_phase_a_whole_rebalance_timeout() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let now = SystemTime::now();
    let an_hour_ago = now - Duration::from_secs(3_600);

    store(
        &storage,
        detail(
            forming_state("leader"),
            &[("leader", 0), ("absent", 0)],
            GroupRebalance {
                join_phase: join_phase(an_hour_ago, &["leader"]),
                ..GroupRebalance::default()
            },
        ),
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    let preparing = state("PreparingRebalance", &["absent", "leader"]);
    assert_eq!(preparing, described(&controller).await?);

    tokio::time::advance(REBALANCE_TIMEOUT - Duration::from_millis(1)).await;
    assert_eq!(preparing, described(&controller).await?);

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        state("CompletingRebalance", &["leader"]),
        described(&controller).await?
    );

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_restarted_coordinator_gives_the_initial_delay_its_whole_length() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let now = SystemTime::now();

    store(
        &storage,
        GroupDetail {
            generation_id: 0,
            ..detail(
                forming_state("leader"),
                &[("leader", 0)],
                GroupRebalance {
                    join_phase: Some(JoinPhase {
                        deadline: now - Duration::from_secs(3_600),
                        joined: BTreeSet::from(["leader".to_owned()]),
                        initial_delay: Some(InitialDelay {
                            delay_ms: 3_000,
                            remaining_ms: 0,
                            new_member_added: false,
                        }),
                    }),
                    ..GroupRebalance::default()
                },
            )
        },
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    let preparing = state("PreparingRebalance", &["leader"]);
    assert_eq!(preparing, described(&controller).await?);

    tokio::time::advance(Duration::from_millis(2_999)).await;
    assert_eq!(preparing, described(&controller).await?);

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(
        state("CompletingRebalance", &["leader"]),
        described(&controller).await?
    );

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_restarted_coordinator_gives_the_sync_wait_a_whole_rebalance_timeout() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let now = SystemTime::now();

    store(
        &storage,
        detail(
            forming_state("leader"),
            &[("leader", 0), ("unsynced", 0)],
            GroupRebalance {
                pending_sync: Some(PendingSync {
                    deadline: now - Duration::from_secs(3_600),
                    members: BTreeSet::from(["unsynced".to_owned()]),
                }),
                ..GroupRebalance::default()
            },
        ),
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    let completing = state("CompletingRebalance", &["leader", "unsynced"]);
    assert_eq!(completing, described(&controller).await?);

    tokio::time::advance(REBALANCE_TIMEOUT - Duration::from_millis(1)).await;
    assert_eq!(completing, described(&controller).await?);

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(&ids(&["leader"]), &described(&controller).await?.1);

    Ok(())
}

/// A group stored without its rebalance state gets a join phase whose deadline comes from the
/// stored group. A restarted coordinator gives it a whole rebalance timeout from its first read.
#[tokio::test(start_paused = true)]
async fn a_group_stored_without_rebalance_state_gets_a_whole_rebalance_timeout() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let an_hour_ago = SystemTime::now() - Duration::from_secs(3_600);

    store(
        &storage,
        detail(
            forming_state("leader"),
            &[("leader", 0), ("follower", 0)],
            GroupRebalance::default(),
        ),
        an_hour_ago,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    let preparing = state("PreparingRebalance", &["follower", "leader"]);
    assert_eq!(preparing, described(&controller).await?);

    tokio::time::advance(REBALANCE_TIMEOUT - Duration::from_millis(1)).await;
    assert_eq!(preparing, described(&controller).await?);

    // No member rejoined, so the join phase removes every dynamic member.
    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(state("Empty", &[]), described(&controller).await?);

    Ok(())
}

/// Sends a heartbeat for `member_id` at generation 1, and returns its error code.
async fn heartbeat<O>(controller: &Controller<O>, member_id: &str) -> Result<ErrorCode>
where
    O: Storage + Clone,
{
    let Body::HeartbeatResponse(heartbeat) =
        controller.heartbeat(GROUP, 1, member_id, None).await?
    else {
        return Err(Error::Message(String::from("not a Heartbeat response")));
    };

    ErrorCode::try_from(heartbeat.error_code).map_err(Into::into)
}

/// Returns the pending member ids that storage holds for the group.
async fn stored_pending_member_ids(storage: &impl Storage) -> Result<Vec<String>> {
    let (detail, _) = storage
        .group_with_version(GROUP)
        .await?
        .ok_or_else(|| Error::Message(String::from("the group isn't stored")))?;

    Ok(detail.rebalance.pending_members.into_keys().collect())
}

/// A restarted coordinator gives a pending member id the time that its expiry has left by the wall
/// clock at the first read: none for an expiry already past, and at most the longest session
/// timeout that a JoinGroup can ask for. Each heartbeat stores the group as the coordinator
/// settled it, so storage shows which ids it kept.
#[tokio::test(start_paused = true)]
async fn a_restarted_coordinator_times_a_pending_member_id_by_the_time_left() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let now = SystemTime::now();

    store(
        &storage,
        GroupDetail {
            session_timeout_ms: 1_800_000,
            ..detail(
                formed_state("leader"),
                &[("leader", 0)],
                GroupRebalance {
                    pending_members: BTreeMap::from([
                        ("past".to_owned(), now - Duration::from_secs(3_600)),
                        ("capped".to_owned(), now + Duration::from_secs(7_200)),
                    ]),
                    ..GroupRebalance::default()
                },
            )
        },
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage.clone())?;
    assert_eq!(ErrorCode::None, heartbeat(&controller, "leader").await?);
    assert_eq!(ids(&["capped"]), stored_pending_member_ids(&storage).await?);

    tokio::time::advance(Duration::from_secs(1_800) - Duration::from_millis(1)).await;
    assert_eq!(ErrorCode::None, heartbeat(&controller, "leader").await?);
    assert_eq!(ids(&["capped"]), stored_pending_member_ids(&storage).await?);

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(ErrorCode::None, heartbeat(&controller, "leader").await?);
    assert!(stored_pending_member_ids(&storage).await?.is_empty());

    Ok(())
}

/// Two coordinators share one storage, and each times the join phase from its own first read. A
/// coordinator that first reads a phase late can hold it up to a whole rebalance timeout longer.
#[tokio::test(start_paused = true)]
async fn two_coordinators_each_time_the_join_phase_from_their_own_first_read() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let now = SystemTime::now();

    store(
        &storage,
        detail(
            forming_state("leader"),
            &[("leader", 0), ("absent", 0)],
            GroupRebalance {
                join_phase: join_phase(now + REBALANCE_TIMEOUT, &["leader"]),
                ..GroupRebalance::default()
            },
        ),
        now,
    )
    .await?;

    let a = Controller::with_storage(storage.clone())?;
    let b = Controller::with_storage(storage)?;
    let preparing = state("PreparingRebalance", &["absent", "leader"]);

    assert_eq!(preparing, described(&a).await?);

    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(preparing, described(&b).await?);

    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(
        state("CompletingRebalance", &["leader"]),
        described(&a).await?
    );
    assert_eq!(preparing, described(&b).await?);

    tokio::time::advance(Duration::from_secs(30)).await;
    assert_eq!(
        state("CompletingRebalance", &["leader"]),
        described(&b).await?
    );

    Ok(())
}
