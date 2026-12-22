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

use nisshi_sans_io::{HeartbeatResponse, JoinGroupResponse};
use nisshi_storage::ArcDynStorage;
use pretty_assertions::assert_eq;
use tokio::time::timeout;

use super::{
    super::*,
    group::{self, REBALANCE_TIMEOUT_MS, SESSION_TIMEOUT_MS},
    join_group::{self, GROUP},
};

#[test]
fn settle_leaves_sessions_to_the_expire_member_step() {
    let group = group::formed("leader", &[("leader", 0), ("follower", 0)]);

    let settled = group.clone().settle(GROUP, group::at(20_000));
    assert_eq!(group, settled);

    let settled = group.settle_with_sessions(GROUP, group::at(20_000));
    assert!(settled.member_ids().is_empty());
}

#[test]
fn session_lapses_only_after_the_whole_timeout() {
    // The follower's last contact is at 0 and the session timeout is 10 s. At exactly 10 s it is
    // still in time, and 1 ms later its session has lapsed.
    let group = group::formed("leader", &[("leader", 10_000), ("follower", 0)]);

    let settled = group.clone().settle_with_sessions(GROUP, group::at(10_000));
    assert_eq!(group, settled);

    let settled = group.settle_with_sessions(GROUP, group::at(10_001));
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

    let settled = group.settle_with_sessions(GROUP, group::at(20_000));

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

    let settled =
        Wrapper::from_group_detail(forming).settle_with_sessions(GROUP, group::at(61_000));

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

    assert_eq!(Some(group::at(10_000)), group.next_change());
    let settled = group.settle_with_sessions(GROUP, group::at(0));
    assert_eq!(vec!["leader".to_owned()], settled.member_ids());
}

#[tokio::test]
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

/// Returns the member id that a `JoinGroup` without one was given with `MEMBER_ID_REQUIRED`.
fn required_member_id(body: Body) -> Result<String> {
    let response = JoinGroupResponse::try_from(body)?;
    assert_eq!(
        ErrorCode::MemberIdRequired,
        ErrorCode::try_from(response.error_code)?
    );
    Ok(response.member_id)
}

/// Waits until storage holds a join phase that `member_id` has joined.
async fn wait_until_parked(storage: &ArcDynStorage, member_id: &str) -> Result<Wrapper> {
    timeout(Duration::from_secs(10), async {
        loop {
            if let Some((detail, _)) = storage.group_with_version(GROUP).await? {
                let group = Wrapper::from_group_detail(detail);

                if group.is_parked(member_id) {
                    return Ok(group);
                }
            }

            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| Error::Message(format!("{member_id} didn't park")))?
}

/// A third member joins a stable group of two, whose last contact was 3 s ago, well within their
/// session timeout. While the third member waits in the join phase, the two others stay members,
/// and their heartbeats get `REBALANCE_IN_PROGRESS`, which tells them to rejoin, as Kafka does. A
/// coordinator that removed them for their session would answer `UNKNOWN_MEMBER_ID`, and they would
/// lose their partitions without the commit of their rebalance listener.
#[tokio::test]
async fn live_members_stay_while_a_third_member_waits_to_join() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;

    let contact = SystemTime::now() - Duration::from_secs(3);
    let mut group = GroupDetail::from(&group::formed("m1", &[("m1", 0), ("m2", 0)]));
    for member in group.members.values_mut() {
        member.last_contact = Some(contact);
    }

    _ = storage
        .update_group(GROUP, group, None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;

    let protocols = join_group::protocols(b"m");

    let join = |member_id: String| {
        let controller = controller.clone();
        let protocols = protocols.clone();

        async move {
            controller
                .join(
                    9,
                    Some("client"),
                    None,
                    GROUP,
                    SESSION_TIMEOUT_MS,
                    Some(REBALANCE_TIMEOUT_MS),
                    &member_id,
                    None,
                    "consumer",
                    Some(&protocols),
                    None,
                )
                .await
        }
    };

    let m3 = required_member_id(join(String::new()).await?)?;

    // The join is held until the join phase ends, which needs m1 and m2 to rejoin.
    let held = tokio::spawn(join(m3.clone()));
    let parked = wait_until_parked(&storage, &m3).await?;
    assert_eq!(vec!["m1".to_owned(), "m2".to_owned()], parked.waiting_for());

    for member_id in ["m1", "m2"] {
        let body = controller
            .heartbeat(GROUP, parked.generation_id(), member_id, None)
            .await?;

        assert_eq!(
            ErrorCode::RebalanceInProgress,
            ErrorCode::try_from(HeartbeatResponse::try_from(body)?.error_code)?,
            "{member_id}"
        );
    }

    let (stored, _) = storage
        .group_with_version(GROUP)
        .await?
        .ok_or_else(|| Error::Message(String::from("the group isn't stored")))?;
    let stored = Wrapper::from_group_detail(stored);

    let mut members = vec!["m1".to_owned(), "m2".to_owned(), m3.clone()];
    members.sort();
    assert_eq!(members, stored.member_ids());
    assert!(stored.is_parked(&m3));
    assert!(!held.is_finished());

    held.abort();
    Ok(())
}
