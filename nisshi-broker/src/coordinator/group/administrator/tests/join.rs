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
    let body = controller
        .join(
            LATEST_JOIN_GROUP_VERSION,
            Some(CLIENT_ID),
            Some(CLIENT_HOST),
            GROUP,
            session_timeout_ms,
            Some(REBALANCE_TIMEOUT_MS),
            member_id,
            None,
            PROTOCOL_TYPE,
            Some(&join_group::protocols(metadata)),
            None,
        )
        .await?;
    Ok(JoinGroupResponse::try_from(body)?)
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
    controller.cache(GROUP, before, version)?;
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
