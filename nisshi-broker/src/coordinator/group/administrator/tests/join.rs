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

//! Tests of `Controller::join` over storage: what the coordinator stores when a member joins.

use nisshi_coordinator::{Deadline, PassedDeadlines};
use nisshi_sans_io::join_group_response::JoinGroupResponse;
use nisshi_storage::{ArcDynStorage, LatencyIntroducingStorage};
use pretty_assertions::assert_eq;

use super::{
    super::*,
    join_group::{self, CLIENT_HOST, CLIENT_ID, GROUP, PROTOCOL_TYPE},
};

const SESSION_TIMEOUT_MS: i32 = 45_000;
const REBALANCE_TIMEOUT_MS: i32 = 20_000;
const LATEST_JOIN_GROUP_VERSION: i16 = 9;

#[track_caller]
fn error_code(code: i16) -> ErrorCode {
    ErrorCode::try_from(code).expect("an error code")
}

#[tokio::test]
async fn version_0_join_uses_the_session_timeout_as_the_rebalance_timeout() -> Result<()> {
    let storage = join_group::null_storage().await?;
    let controller = Controller::new(
        storage.clone(),
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(10),
            ..GroupCoordinatorConfig::default()
        },
    );

    let protocols = join_group::protocols(b"m");
    let body = controller
        .join(
            0,
            Some(CLIENT_ID),
            Some(CLIENT_HOST),
            GROUP,
            SESSION_TIMEOUT_MS,
            None,
            "",
            None,
            PROTOCOL_TYPE,
            Some(&protocols),
            None,
        )
        .await?;

    let response = JoinGroupResponse::try_from(body)?;
    assert_eq!(ErrorCode::None, error_code(response.error_code));
    assert_eq!(response.member_id, response.leader);

    let (detail, _) = storage
        .group_with_version(GROUP)
        .await?
        .expect("the stored group");
    assert_eq!(Some(SESSION_TIMEOUT_MS), detail.rebalance_timeout_ms);
    Ok(())
}

/// `DescribeGroups` reports each member's client id and host from the stored group, so the
/// coordinator must store them when the member joins.
#[tokio::test]
async fn join_stores_the_member_client_id_and_host() -> Result<()> {
    let storage = join_group::null_storage().await?;
    let controller = Controller::new(
        storage.clone(),
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(10),
            ..GroupCoordinatorConfig::default()
        },
    );

    let protocols = join_group::protocols(b"m");
    let body = controller
        .join(
            LATEST_JOIN_GROUP_VERSION,
            Some(CLIENT_ID),
            Some(CLIENT_HOST),
            GROUP,
            SESSION_TIMEOUT_MS,
            Some(REBALANCE_TIMEOUT_MS),
            "",
            Some("instance"),
            PROTOCOL_TYPE,
            Some(&protocols),
            None,
        )
        .await?;

    let response = JoinGroupResponse::try_from(body)?;
    assert_eq!(ErrorCode::None, error_code(response.error_code));

    let (detail, _) = storage
        .group_with_version(GROUP)
        .await?
        .expect("the stored group");
    let member = &detail.members[&response.member_id];
    assert_eq!(
        (CLIENT_ID, CLIENT_HOST),
        (member.client_id.as_str(), member.client_host.as_str())
    );
    Ok(())
}

async fn rejoin(
    controller: &Controller<impl Storage + Clone>,
    member_id: &str,
    session_timeout_ms: i32,
    metadata: &'static [u8],
) -> Result<JoinGroupResponse> {
    join_group::join_with_metadata(
        controller,
        LATEST_JOIN_GROUP_VERSION,
        session_timeout_ms,
        REBALANCE_TIMEOUT_MS,
        member_id,
        None,
        metadata,
    )
    .await
}

async fn two_member_group() -> Result<ArcDynStorage> {
    let storage = join_group::null_storage().await?;
    let group = super::group::formed("leader", &[("leader", 0), ("follower", 0)]);
    _ = storage
        .update_group(GROUP, GroupDetail::from(&group), None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;
    Ok(storage)
}

#[tokio::test(start_paused = true)]
async fn join_retries_the_original_request_after_a_lost_write() -> Result<()> {
    let storage = two_member_group().await?;
    // Both joins read the same version before either can write. Only the winner has
    // joined, so the other request must still record its metadata and timeout.
    let delayed = LatencyIntroducingStorage::new(storage.clone()).with_latency(5..6);
    let controller = Controller::with_storage(delayed)?;
    let (leader, follower) = tokio::try_join!(
        rejoin(&controller, "leader", 10_000, b"leader"),
        rejoin(&controller, "follower", 45_000, b"follower")
    )?;
    for joined in [leader, follower] {
        assert_eq!(ErrorCode::None, error_code(joined.error_code));
        assert_eq!(2, joined.generation_id);
    }

    let (stored, _) = storage
        .group_with_version(GROUP)
        .await?
        .expect("stored group");
    assert_eq!(Some(10_000), stored.members["leader"].session_timeout_ms);
    assert_eq!(Some(45_000), stored.members["follower"].session_timeout_ms);
    for (id, member) in stored.members {
        assert_eq!(id.as_bytes(), member.join_response.metadata.as_ref());
    }
    Ok(())
}

async fn check_older_held_join(new_metadata: &'static [u8]) -> Result<()> {
    let storage = two_member_group().await?;
    let controller = Controller::with_storage(storage.clone())?;

    // Null storage reads and writes without yielding. Each join can run until it waits
    // for the missing follower, and the test controls which waiter wakes next.
    let older = rejoin(&controller, "leader", 10_000, b"old");
    let newer = rejoin(&controller, "leader", 45_000, new_metadata);
    tokio::pin!(older, newer);
    assert!(futures::poll!(&mut older).is_pending());
    assert!(futures::poll!(&mut newer).is_pending());
    let accepted = storage
        .group_with_version(GROUP)
        .await?
        .expect("stored group");
    let leader = &accepted.0.members["leader"];
    assert_eq!(Some(45_000), leader.session_timeout_ms);
    assert_eq!(new_metadata, leader.join_response.metadata.as_ref());

    assert!(futures::poll!(&mut older).is_pending());
    assert_eq!(Some(accepted), storage.group_with_version(GROUP).await?);

    let follower = rejoin(&controller, "follower", 45_000, b"follower").await?;
    assert_eq!(ErrorCode::None, error_code(follower.error_code));
    let joined = newer.await?;
    assert_eq!(ErrorCode::None, error_code(joined.error_code));

    // The newer connection can finish the rebalance while the old request still waits.
    let sync = controller
        .sync(
            GROUP,
            joined.generation_id,
            "leader",
            None,
            Some(PROTOCOL_TYPE),
            Some("range"),
            Some(&[]),
        )
        .await?;
    let sync = nisshi_sans_io::sync_group_response::SyncGroupResponse::try_from(sync)?;
    assert_eq!(ErrorCode::None, error_code(sync.error_code));
    let stable = storage.group_with_version(GROUP).await?;
    let std::task::Poll::Ready(resumed) = futures::poll!(&mut older) else {
        panic!("the join phase has ended");
    };
    let resumed = resumed?;
    assert_eq!(joined.generation_id, resumed.generation_id);
    assert_eq!(ErrorCode::None, error_code(resumed.error_code));
    assert_eq!(stable, storage.group_with_version(GROUP).await?);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn older_held_join_preserves_new_timeout() -> Result<()> {
    check_older_held_join(b"old").await
}

#[tokio::test(start_paused = true)]
async fn older_held_join_preserves_new_metadata_and_timeout() -> Result<()> {
    check_older_held_join(b"new").await
}

#[tokio::test(start_paused = true)]
async fn held_join_ignores_a_late_cache_update_from_before_the_rebalance() -> Result<()> {
    let storage = two_member_group().await?;
    let controller = Controller::with_storage(storage)?;
    let (before, version) = controller.stored_group(GROUP).await?;

    let leader = rejoin(&controller, "leader", 10_000, b"leader");
    tokio::pin!(leader);
    assert!(futures::poll!(&mut leader).is_pending());

    // A heartbeat can finish caching the previous generation after the leader's join
    // has already started a rebalance.
    controller.cache(GROUP, before, version, u64::MAX, Observation::Read)?;
    controller.wake_waiters(GROUP)?;
    assert!(futures::poll!(&mut leader).is_pending());

    let follower = rejoin(&controller, "follower", 45_000, b"follower").await?;
    let leader = leader.await?;
    assert_eq!(ErrorCode::None, error_code(leader.error_code));
    assert_eq!(ErrorCode::None, error_code(follower.error_code));
    assert_eq!(2, leader.generation_id);
    assert_eq!(leader.generation_id, follower.generation_id);
    Ok(())
}

#[test]
fn held_join_requires_its_member_in_the_cached_join_phase() {
    let cached = super::group::forming(
        "leader",
        &[("leader", 0), ("second", 0), ("third", 0)],
        super::group::join_phase(super::group::at(20_000), &["leader"]),
        None,
    );
    let held = HeldJoin {
        member_id: "second".to_owned(),
        generation_id: cached.generation_id(),
        since: Instant::now(),
    };
    assert!(!held.can_resume_from(&cached));
    assert!(
        HeldJoin {
            member_id: "leader".to_owned(),
            ..held
        }
        .can_resume_from(&cached)
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_cache_update_for_a_deleted_group_cannot_fence_a_new_static_member() -> Result<()> {
    let previous = join_group::controller_without_delay().await?;
    let old =
        join_group::join_member(&previous, 5, SESSION_TIMEOUT_MS, "", Some("instance")).await?;
    assert_eq!(ErrorCode::None, error_code(old.error_code));
    let (deleted, version) = previous.stored_group(GROUP).await?;

    // Fresh storage represents the same group id after deletion.
    let controller = Controller::with_storage(join_group::null_storage().await?)?;
    let join = join_group::join_member(&controller, 5, SESSION_TIMEOUT_MS, "", Some("instance"));
    tokio::pin!(join);
    assert!(futures::poll!(&mut join).is_pending());
    let (current, current_version) = controller.stored_group(GROUP).await?;
    let held = HeldJoin {
        member_id: current.leader().expect("new leader").to_owned(),
        generation_id: current.generation_id(),
        since: Instant::now(),
    };
    assert_ne!(old.member_id, held.member_id);
    assert!(deleted.generation_id() > held.generation_id);
    assert!(!held.can_resume_from(&deleted));

    controller.cache(GROUP, deleted, version, u64::MAX, Observation::Read)?;
    controller.wake_waiters(GROUP)?;
    assert!(futures::poll!(&mut join).is_pending());

    // Passing the initial delay as over avoids waiting for it.
    let deadline = current.join_phase().expect("initial delay").deadline;
    let completed = current.settle(
        GROUP,
        deadline,
        &PassedDeadlines::from_iter([(Deadline::Join, deadline)]),
    );
    assert!(held.can_resume_from(&completed));
    assert!(
        controller
            .store_group(GROUP, &completed, current_version, "join", Vec::new())
            .await?
    );
    let joined = join.await?;
    assert_eq!(ErrorCode::None, error_code(joined.error_code));
    assert_eq!(held.member_id, joined.member_id);
    Ok(())
}
