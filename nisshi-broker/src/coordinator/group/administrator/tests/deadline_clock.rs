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

use futures::FutureExt as _;
use nisshi_storage::{
    GroupRebalance, GroupState, OutcomeSender, Request, RequestChannelService, RequestReceiver,
    RequestStorageService, Response,
};
use pretty_assertions::assert_eq;
use rama::Service as _;

use super::{
    super::*,
    group::{self, StoredMember, at, join_phase, pending_sync},
    join_group::{self, GROUP},
    session_expiry::monotonic_at,
};

/// Longer than any wait in these tests, so that only the deadline under test ends a wait.
const LONG_SESSION_TIMEOUT_MS: i32 = 120_000;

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

fn detail(
    state: GroupState,
    last_contacts: &[(&str, u64)],
    rebalance: GroupRebalance,
) -> GroupDetail {
    group::detail(
        state,
        LONG_SESSION_TIMEOUT_MS,
        group::members(last_contacts),
        rebalance,
    )
}

fn stable_with_lapsed_session(last_contact_ms: u64) -> Wrapper {
    Wrapper::from_group_detail(group::detail(
        formed_state("leader"),
        LONG_SESSION_TIMEOUT_MS,
        [
            StoredMember {
                member_id: "lapsed",
                last_contact_ms,
                session_timeout_ms: Some(10_000),
            },
            StoredMember {
                member_id: "leader",
                ..StoredMember::default()
            },
            StoredMember {
                member_id: "unsynced",
                ..StoredMember::default()
            },
        ],
        GroupRebalance {
            pending_sync: pending_sync(at(60_000), &["unsynced"]),
            ..GroupRebalance::default()
        },
    ))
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
    super::observe(&mut reads, group, wall, monotonic);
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
        Some(Duration::from_secs(59)),
        reads
            .deadlines
            .join_remaining(GROUP, Some(at(60_000)), monotonic_at(start, 1_000))
    );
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
        &[("leader", 0), ("follower", 0)],
        GroupRebalance {
            pending_sync: pending_sync(at(60_000), &["leader"]),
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
    assert_eq!(ids(&["follower"]), ended.member_ids());
    assert!(ended.join_phase().is_some());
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
    let group = stable_with_lapsed_session(0);
    let reads = first_read(&group, at(0), start);

    let settled = settle(&group, &reads, at(130_000), monotonic_at(start, 10_000));

    assert_eq!(ids(&["leader", "unsynced"]), settled.member_ids());
    assert!(settled.join_phase().is_some(), "{settled}");
}

/// The sync wait ends at 60 s on the monotonic clock while the wall clock has moved back.
/// The coordinator reads the last contact of `lapsed` at 55 s, so its session ends at 65 s.
/// At 65 s, `unsynced` still has time left on its 120 s session. Only the sync timeout can
/// remove it.
#[test]
fn a_backward_wall_clock_jump_removes_a_member_past_the_sync_wait_when_another_expires() {
    let start = tokio::time::Instant::now();
    let mut reads = first_read(&stable_with_lapsed_session(0), at(0), start);
    let group = stable_with_lapsed_session(55_000);
    super::observe(&mut reads, &group, at(55_000), monotonic_at(start, 55_000));

    let settled = settle(
        &group,
        &reads,
        at(0) - Duration::from_secs(60),
        monotonic_at(start, 65_000),
    );

    assert_eq!(ids(&["leader"]), settled.member_ids());
}

fn version_zero(v0_contact: u64) -> Wrapper {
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
}

/// A JoinGroup v0 member has no rebalance timeout, so the coordinator stores its session timeout
/// as the group's (`version_0_join_uses_the_session_timeout_as_the_rebalance_timeout`). Its join
/// phase lasts that long on the monotonic clock. "v0" heartbeats through the phase but doesn't
/// rejoin.
#[test]
fn a_version_0_member_gets_its_session_timeout_as_the_join_phase() {
    let start = tokio::time::Instant::now();
    let group = version_zero(0);
    let mut reads = first_read(&group, at(0), start);
    assert_eq!(
        group,
        settle(&group, &reads, at(80_000), monotonic_at(start, 1_000))
    );

    let group = version_zero(9_000);
    super::observe(&mut reads, &group, at(9_000), monotonic_at(start, 9_000));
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
    let mut detail = GroupDetail::from(&joining(at(60_000)));
    _ = detail
        .rebalance
        .pending_members
        .insert("pending".to_owned(), at(10_000));
    let group = Wrapper::from_group_detail(detail);
    let reads = first_read(&group, at(0), start);

    // The wall clock reads an hour on, which the end of the join phase does not follow.
    assert_eq!(
        Some(monotonic_at(start, 10_000)),
        next_change(
            &group,
            GROUP,
            &reads,
            at(3_600_000),
            monotonic_at(start, 5_000)
        )
    );
}

#[tokio::test(start_paused = true)]
async fn a_clock_step_during_the_write_keeps_the_issued_session() -> Result<()> {
    for wall in [
        SystemTime::now() - Duration::from_secs(60),
        SystemTime::now() + Duration::from_secs(60),
    ] {
        let storage = join_group::null_storage().await?;
        let delayed =
            nisshi_storage::LatencyIntroducingStorage::new(storage).with_latency(1_000..1_001);
        let controller = Controller::with_storage(delayed)?;
        let start = tokio::time::Instant::now();
        let expires = wall + Duration::from_secs(10);
        let group = with_pending_member(expires);
        let issued = Issued {
            member_id: "pending".into(),
            expires,
            start,
            timeout: Duration::from_secs(10),
        };
        assert!(
            controller
                .store_with_pending_id(GROUP, &group, None, "join", Some(issued), Vec::new())
                .await?
        );
        let reads = controller.first_reads.lock()?;
        let wall = SystemTime::now();
        assert_eq!(
            ids(&["pending"]),
            pending_member_ids(&settle(&group, &reads, wall, monotonic_at(start, 9_999)))
        );
        assert!(
            pending_member_ids(&settle(&group, &reads, wall, monotonic_at(start, 10_000)))
                .is_empty()
        );
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_late_description_or_listing_keeps_the_newer_timer() -> Result<()> {
    let controller = Controller::with_storage(join_group::null_storage().await?)?;
    let before = controller.first_reads.lock()?.revision;
    let start = tokio::time::Instant::now();
    let group = with_pending_member(at(10_000));
    assert!(
        controller
            .first_reads
            .lock()?
            .observe_since(GROUP, &group, at(0), start, before)
    );
    let old = GroupDetail::from(&joining(at(60_000)));
    _ = controller.settle_stored(GROUP, old, at(1_000), before)?;
    let mut reads = controller.first_reads.lock()?;
    reads.retain_listed(&BTreeSet::new(), before);
    let settled = settle(&group, &reads, at(90_000), monotonic_at(start, 1_000));
    assert_eq!(ids(&["pending"]), pending_member_ids(&settled));
    Ok(())
}

#[test]
fn many_lapsed_sessions_preserve_pending_ids_until_their_own_expiry() {
    let start = tokio::time::Instant::now();
    let mut detail = GroupDetail::from(&stable_with_lapsed_session(0));
    for index in 0..512 {
        let id = format!("member-{index}");
        let mut member = detail.members["lapsed"].clone();
        member.join_response.member_id.clone_from(&id);
        _ = detail.members.insert(id.clone(), member);
        _ = detail
            .rebalance
            .pending_members
            .insert(format!("pending-{index}"), at(20_000));
    }
    let group = Wrapper::from_group_detail(detail);
    let reads = first_read(&group, at(0), start);
    let settled = settle(&group, &reads, at(90_000), monotonic_at(start, 10_000));
    assert_eq!(ids(&["leader", "unsynced"]), settled.member_ids());
    assert_eq!(512, pending_member_ids(&settled).len());
}

fn issued_session() -> (Wrapper, Issued) {
    // The stored expiry is already in the past on the reader's wall clock.
    let expires = SystemTime::now() - Duration::from_secs(50);
    let mut detail = GroupDetail::default();
    _ = detail
        .rebalance
        .pending_members
        .insert("pending".into(), expires);
    (
        Wrapper::from_group_detail(detail),
        Issued {
            member_id: "pending".into(),
            expires,
            start: tokio::time::Instant::now(),
            timeout: Duration::from_secs(10),
        },
    )
}

#[tokio::test(start_paused = true)]
async fn another_join_keeps_the_committed_id_before_the_issuer_gets_its_reply() -> Result<()> {
    let storage = join_group::null_storage().await?;
    let service = RequestStorageService::new(storage.clone());
    let (controller, mut requests) = delayed_storage();
    let (group, issued) = issued_session();
    let write =
        controller.store_with_pending_id(GROUP, &group, None, "join", Some(issued), Vec::new());
    tokio::pin!(write);
    assert!(futures::poll!(&mut write).is_pending());
    let request = requests.recv().await.expect("first join");
    _ = request.started.send(());
    let committed = service.serve(request.request).await?;
    std::assert_matches!(committed, Response::UpdateGroup(Ok(_)));

    let serve = async move {
        while let Some(request) = requests.recv().await {
            _ = request.started.send(());
            request
                .response
                .send(service.serve(request.request).await)
                .expect("storage reply");
        }
    };
    let joins = async {
        tokio::time::advance(Duration::from_secs(1)).await;
        let other =
            join_group::join_with_metadata(&controller, 5, 10_000, 60_000, "", None, b"").await?;
        assert_eq!(i16::from(ErrorCode::MemberIdRequired), other.error_code);
        let (stored, _) = storage
            .group_with_version(GROUP)
            .await?
            .expect("stored group");
        assert!(stored.rebalance.pending_members.contains_key("pending"));
        request
            .response
            .send(Ok(committed))
            .expect("first join reply");
        assert!(write.await?);
        let retry =
            join_group::join_with_metadata(&controller, 5, 10_000, 60_000, "pending", None, b"")
                .await?;
        assert_eq!(i16::from(ErrorCode::None), retry.error_code);
        Ok::<_, Error>(())
    };
    tokio::select! {
        outcome = joins => outcome?,
        _ = serve => panic!("storage channel closed during the join"),
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn failed_and_cancelled_writes_release_the_issued_timer() -> Result<()> {
    for cancel in [false, true] {
        let (sender, mut requests) = nisshi_storage::bounded_channel(1);
        let controller = Controller::with_storage(RequestChannelService::new(sender))?;
        let (group, issued) = issued_session();
        let mut write = Box::pin(controller.store_with_pending_id(
            GROUP,
            &group,
            None,
            "join",
            Some(issued),
            Vec::new(),
        ));
        assert!(futures::poll!(&mut write).is_pending());
        let request = requests.recv().await.expect("pending write");
        let (settled, _) = controller.settled(group.clone(), GROUP, SystemTime::now())?;
        assert_eq!(ids(&["pending"]), pending_member_ids(&settled));
        if cancel {
            drop(write);
        } else {
            request
                .response
                .send(Ok(Response::UpdateGroup(Err(UpdateError::MissingEtag))))
                .expect("failure");
            assert!(write.await.is_err());
        }
        let (settled, _) = controller.settled(group, GROUP, SystemTime::now())?;
        assert!(pending_member_ids(&settled).is_empty());
    }
    Ok(())
}

fn delayed_storage() -> (Controller<RequestChannelService>, RequestReceiver) {
    let (sender, requests) = nisshi_storage::bounded_channel(1);
    let controller = Controller::new(
        RequestChannelService::new(sender),
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::ZERO,
            ..GroupCoordinatorConfig::default()
        },
    );
    (controller, requests)
}

/// Returns the group the request will store and holds back the reply to its write.
async fn pending_write(
    mut operation: std::pin::Pin<&mut impl Future>,
    requests: &mut RequestReceiver,
    predecessor: &GroupDetail,
) -> (GroupDetail, OutcomeSender) {
    assert!(futures::poll!(&mut operation).is_pending());
    let read = requests.try_recv().expect("group read");
    std::assert_matches!(read.request, Request::GroupWithVersion(_));
    _ = read.started.send(());
    let stored = (predecessor.clone(), Version::default());
    read.response
        .send(Ok(Response::GroupWithVersion(Ok(Some(stored)))))
        .expect("read reply");

    assert!(futures::poll!(&mut operation).is_pending());
    let write = requests.try_recv().expect("group write");
    _ = write.started.send(());
    let Request::UpdateGroup { detail, .. } = write.request else {
        panic!("expected a group update");
    };
    (detail, write.response)
}

fn acknowledge(reply: OutcomeSender) {
    reply
        .send(Ok(Response::UpdateGroup(Ok(Version::default()))))
        .expect("write reply");
}

#[tokio::test(start_paused = true)]
async fn the_sync_wait_survives_an_overlapping_description() -> Result<()> {
    for describe_first in [true, false] {
        let (controller, mut requests) = delayed_storage();
        let stable = GroupDetail::from(&group::formed("leader", &[("leader", 0)]));
        let join = join_group::join_with_metadata(
            &controller,
            3,
            LONG_SESSION_TIMEOUT_MS,
            60_000,
            "leader",
            None,
            b"",
        );
        tokio::pin!(join);
        let (written, reply) = pending_write(join.as_mut(), &mut requests, &stable).await;
        let before = controller.first_reads.lock()?.revision;
        if describe_first {
            _ = controller.settle_stored(GROUP, stable.clone(), at(0), before)?;
        }
        acknowledge(reply);
        let joined = join.now_or_never().expect("the leader rejoined")?;
        assert_eq!(i16::from(ErrorCode::None), joined.error_code);
        if !describe_first {
            _ = controller.settle_stored(GROUP, stable, at(0), before)?;
        }

        reject_late_sync(&controller, &mut requests, &written, &joined.member_id).await?;
    }
    Ok(())
}

async fn reject_late_sync(
    controller: &Controller<RequestChannelService>,
    requests: &mut RequestReceiver,
    written: &GroupDetail,
    member_id: &str,
) -> Result<()> {
    // The member has a 120 s session. Only the missed sync can remove it at 61 s.
    tokio::time::advance(Duration::from_secs(61)).await;
    let sync = controller.sync(
        GROUP,
        written.generation_id,
        member_id,
        None,
        None,
        None,
        None,
    );
    tokio::pin!(sync);
    let (settled, reply) = pending_write(sync.as_mut(), requests, written).await;
    acknowledge(reply);
    let Body::SyncGroupResponse(response) = sync.now_or_never().expect("leader sync")? else {
        panic!("expected a sync response");
    };
    assert_eq!(i16::from(ErrorCode::UnknownMemberId), response.error_code);
    assert!(settled.members.is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_description_during_a_heartbeat_keeps_the_new_session_start() -> Result<()> {
    let (controller, mut requests) = delayed_storage();
    let predecessor = GroupDetail::from(&group::formed("leader", &[("leader", 0)]));
    let heartbeat = controller.heartbeat(GROUP, 1, "leader", None);
    tokio::pin!(heartbeat);
    let (written, reply) = pending_write(heartbeat.as_mut(), &mut requests, &predecessor).await;
    let before = controller.first_reads.lock()?.revision;
    _ = controller.settle_stored(GROUP, predecessor, at(0), before)?;
    acknowledge(reply);
    std::assert_matches!(
        heartbeat.await?,
        Body::HeartbeatResponse(response) if response.error_code == i16::from(ErrorCode::None)
    );

    tokio::time::advance(Duration::from_secs(10)).await;
    let before = controller.first_reads.lock()?.revision;
    let settled = controller.settle_stored(GROUP, written, at(10_000), before)?;
    assert!(settled.member_ids().is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_version_five_join_counts_time_spent_waiting_for_the_write_reply() -> Result<()> {
    let (controller, mut requests) = delayed_storage();
    let join = join_group::join_with_metadata(&controller, 5, 10_000, 60_000, "", None, b"");
    tokio::pin!(join);
    let (written, reply) =
        pending_write(join.as_mut(), &mut requests, &GroupDetail::default()).await;
    tokio::time::advance(Duration::from_secs(6)).await;
    acknowledge(reply);
    let issued = join.await?;
    assert_eq!(i16::from(ErrorCode::MemberIdRequired), issued.error_code);

    let group = Wrapper::from_group_detail(written);
    tokio::time::advance(Duration::from_millis(3_999)).await;
    let (live, _) = controller.settled(group.clone(), GROUP, SystemTime::now())?;
    assert_eq!(vec![issued.member_id], pending_member_ids(&live));
    tokio::time::advance(Duration::from_millis(1)).await;
    let (expired, _) = controller.settled(group, GROUP, SystemTime::now())?;
    assert!(pending_member_ids(&expired).is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_late_write_reply_keeps_the_replacement_join_timer() -> Result<()> {
    let (controller, mut requests) = delayed_storage();
    let original = joining(at(60_000));
    let write = controller.store_group(GROUP, &original, None, "join", Vec::new());
    tokio::pin!(write);
    assert!(futures::poll!(&mut write).is_pending());
    let request = requests.try_recv().expect("group write");
    _ = request.started.send(());

    // A second broker replaces the wait before this broker gets the first write's reply.
    let replacement = GroupDetail::from(&joining(at(61_000)));
    let before = controller.first_reads.lock()?.revision;
    _ = controller.settle_stored(GROUP, replacement.clone(), at(1_000), before)?;
    tokio::time::advance(Duration::from_secs(1)).await;
    acknowledge(request.response);
    assert!(write.await?);

    tokio::time::advance(Duration::from_secs(59)).await;
    let before = controller.first_reads.lock()?.revision;
    let settled = controller.settle_stored(GROUP, replacement, at(61_000), before)?;
    assert_eq!(ids(&["leader"]), settled.member_ids());
    let reads = controller.first_reads.lock()?;
    assert_eq!(
        None,
        reads
            .deadlines
            .join_remaining(GROUP, Some(at(60_000)), tokio::time::Instant::now())
    );
    Ok(())
}

/// Queues the reply and leaves the caller to decide when the description receives it.
async fn queue_description(
    mut describe: std::pin::Pin<&mut impl Future>,
    requests: &mut RequestReceiver,
    detail: GroupDetail,
) {
    assert!(futures::poll!(&mut describe).is_pending());
    let read = requests.try_recv().expect("description");
    std::assert_matches!(read.request, Request::DescribeGroups { .. });
    _ = read.started.send(());
    let named = NamedGroupDetail::found(GROUP.into(), detail);
    read.response
        .send(Ok(Response::DescribeGroups(Ok(vec![named]))))
        .expect("description reply");
}

#[tokio::test(start_paused = true)]
async fn overlapping_descriptions_start_the_sync_wait_in_either_order() -> Result<()> {
    for stable_first in [true, false] {
        let (controller, mut requests) = delayed_storage();
        let stable = detail(
            formed_state("leader"),
            &[("leader", 0)],
            GroupRebalance::default(),
        );
        let mut joining = detail(
            forming_state("leader"),
            &[("leader", 1)],
            GroupRebalance {
                pending_sync: pending_sync(at(60_000), &["leader"]),
                ..GroupRebalance::default()
            },
        );
        joining.generation_id = stable.generation_id + 1;
        let groups = [GROUP.to_owned()];
        let earlier = controller.describe_groups(Some(&groups), false);
        let later = controller.describe_groups(Some(&groups), false);
        tokio::pin!(earlier, later);
        queue_description(earlier.as_mut(), &mut requests, stable).await;
        queue_description(later.as_mut(), &mut requests, joining.clone()).await;
        if stable_first {
            _ = earlier.await?;
            _ = later.await?;
        } else {
            _ = later.await?;
            _ = earlier.await?;
        }
        reject_late_sync(&controller, &mut requests, &joining, "leader").await?;
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_overlapping_read_or_outdated_write_starts_the_new_session() -> Result<()> {
    for outdated in [false, true] {
        let (controller, mut requests) = delayed_storage();
        let old = group::formed("leader", &[("leader", 0)]);
        let renewed = GroupDetail::from(&group::formed("leader", &[("leader", 1_000)]));
        let before = controller.first_reads.lock()?.revision;
        let read = controller.stored_group(GROUP);
        let write = controller.store_group(GROUP, &old, None, "heartbeat", Vec::new());
        tokio::pin!(read, write);
        if outdated {
            assert!(futures::poll!(&mut write).is_pending());
        } else {
            assert!(futures::poll!(&mut read).is_pending());
        }
        let request = requests.try_recv().expect("storage request");
        _ = request.started.send(());
        _ = controller.settle_stored(GROUP, GroupDetail::from(&old), at(0), before)?;
        if outdated {
            let conflict = UpdateError::Outdated {
                current: Box::new(renewed.clone()),
                version: Version::default(),
            };
            request
                .response
                .send(Ok(Response::UpdateGroup(Err(conflict))))
                .expect("outdated");
            assert!(!write.await?);
        } else {
            let stored = (renewed.clone(), Version::default());
            request
                .response
                .send(Ok(Response::GroupWithVersion(Ok(Some(stored)))))
                .expect("group");
            _ = read.await?;
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        let before = controller.first_reads.lock()?.revision;
        let settled = controller.settle_stored(GROUP, renewed, at(11_000), before)?;
        assert!(settled.member_ids().is_empty(), "outdated = {outdated}");
    }
    Ok(())
}

fn empty_during_delay(deadline: SystemTime) -> GroupDetail {
    // Both members left after the second join qualified this phase for one more delay.
    let mut empty = GroupDetail::default();
    empty.rebalance.join_phase = Some(nisshi_storage::JoinPhase {
        deadline,
        joined: BTreeSet::new(),
        initial_delay: Some(nisshi_storage::InitialDelay {
            delay_ms: 3_000,
            remaining_ms: 57_000,
            new_member_added: true,
        }),
    });
    empty
}

#[tokio::test(start_paused = true)]
async fn overlapping_descriptions_extend_the_same_initial_delay_only_once() -> Result<()> {
    for earlier_first in [true, false] {
        let (controller, mut requests) = delayed_storage();
        let empty = empty_during_delay(at(3_000));
        _ = controller.settle_stored(GROUP, empty.clone(), at(0), 0)?;
        let groups = [GROUP.to_owned()];
        let earlier = controller.describe_groups(Some(&groups), false);
        let later = controller.describe_groups(Some(&groups), false);
        tokio::pin!(earlier, later);
        queue_description(earlier.as_mut(), &mut requests, empty.clone()).await;
        queue_description(later.as_mut(), &mut requests, empty.clone()).await;
        tokio::time::advance(Duration::from_millis(2_900)).await;
        let (first, second) = if earlier_first {
            (earlier, later)
        } else {
            (later, earlier)
        };
        _ = first.await?;
        tokio::time::advance(Duration::from_millis(200)).await;
        _ = second.await?;
        tokio::time::advance(Duration::from_millis(2_999)).await;
        let before = controller.first_reads.lock()?.revision;
        let waiting = controller.settle_stored(GROUP, empty.clone(), at(6_099), before)?;
        assert_eq!(
            at(6_000),
            waiting.join_phase().expect("extended delay").deadline
        );
        tokio::time::advance(Duration::from_millis(101)).await;
        let before = controller.first_reads.lock()?.revision;
        let settled = controller.settle_stored(GROUP, empty, at(6_200), before)?;
        assert_eq!(None, settled.join_phase());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_older_delay_cannot_mask_the_extension_of_a_replacement_phase() -> Result<()> {
    let (controller, _) = delayed_storage();
    let old = empty_during_delay(at(3_000));
    let current = empty_during_delay(at(8_000));
    // Two pairs of descriptions started before either pair received a reply.
    let before = controller.first_reads.lock()?.revision;
    for phase in [&old, &current] {
        _ = controller.settle_stored(GROUP, phase.clone(), at(0), before)?;
    }
    tokio::time::advance(Duration::from_secs(3)).await;
    for phase in [&old, &current] {
        let waiting = controller.settle_stored(GROUP, phase.clone(), at(3_000), before)?;
        assert!(waiting.join_phase().is_some());
    }
    tokio::time::advance(Duration::from_secs(3)).await;
    let before = controller.first_reads.lock()?.revision;
    let settled = controller.settle_stored(GROUP, current, at(6_000), before)?;
    assert_eq!(None, settled.join_phase());
    Ok(())
}

#[test]
fn staggered_reads_forget_replaced_contacts_and_waits() {
    let mut reads = FirstReads::new(GroupCoordinatorConfig::default());
    let start = tokio::time::Instant::now();
    let mut before = reads.revision;
    for index in 0..32 {
        let next_read = reads.revision;
        let group = group::forming(
            "leader",
            &[("leader", index)],
            join_phase(at(60_000 + index), &["leader"]),
            None,
        );
        let now = monotonic_at(start, index);
        _ = reads.observe_since(GROUP, &group, at(index), now, before);
        before = next_read;

        for prior in 0..=index {
            let kept = prior + 1 >= index;
            assert_eq!(
                kept.then(|| monotonic_at(start, prior)),
                reads.contacts.first_read(GROUP, "leader", at(prior))
            );
            assert_eq!(
                kept.then(|| Duration::from_millis(60_000 + prior - index)),
                reads
                    .deadlines
                    .join_remaining(GROUP, Some(at(60_000 + prior)), now)
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn staggered_reads_forget_only_the_replaced_extension() -> Result<()> {
    let (controller, _) = delayed_storage();
    let old = empty_during_delay(at(3_000));
    let current = empty_during_delay(at(10_000));
    _ = controller.settle_stored(GROUP, old.clone(), at(0), 0)?;
    tokio::time::advance(Duration::from_secs(3)).await;

    let before_old = controller.first_reads.lock()?.revision;
    _ = controller.settle_stored(GROUP, old, at(3_000), before_old)?;
    let after_old = controller.first_reads.lock()?.revision;
    _ = controller.settle_stored(GROUP, current.clone(), at(3_000), before_old)?;
    tokio::time::advance(Duration::from_secs(3)).await;
    let waiting = controller.settle_stored(GROUP, current.clone(), at(6_000), after_old)?;
    assert_eq!(
        at(13_000),
        waiting.join_phase().expect("extended delay").deadline
    );

    let now = tokio::time::Instant::now();
    assert_eq!(
        None,
        controller
            .first_reads
            .lock()?
            .deadlines
            .passed_extension(GROUP, Some(at(3_000)), now)
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    let settled = controller.settle_stored(GROUP, current, at(9_000), after_old)?;
    assert_eq!(None, settled.join_phase());
    Ok(())
}
