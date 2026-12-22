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

//! Tests of the clock on which `Controller` times sessions: the monotonic clock, from the moment
//! the coordinator first reads each stored contact. The wall clock only stamps contacts.

use pretty_assertions::assert_eq;

use super::{
    super::*,
    group::{at, formed},
    join_group::GROUP,
    session_expiry::{SESSION_TIMEOUT, describe, monotonic_at, read_at},
};

/// Stores a stable group with the given members, each last in contact at the given wall time.
async fn store(storage: &impl Storage, last_contacts: &[(&str, SystemTime)]) -> Result<()> {
    let ids = last_contacts
        .iter()
        .map(|(member_id, _)| (*member_id, 0))
        .collect::<Vec<_>>();

    let mut group = GroupDetail::from(&formed(last_contacts[0].0, &ids));

    for (member_id, last_contact) in last_contacts {
        if let Some(member) = group.members.get_mut(*member_id) {
            member.last_contact = Some(*last_contact);
        }
    }

    storage
        .update_group(GROUP, group, None)
        .await
        .map(|_| ())
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))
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

fn ids(member_ids: &[&str]) -> Vec<String> {
    member_ids
        .iter()
        .map(|member_id| (*member_id).to_owned())
        .collect()
}

#[test]
fn a_forward_wall_clock_jump_removes_no_member() {
    let start = tokio::time::Instant::now();
    let group = formed("leader", &[("leader", 0), ("follower", 0)]);
    let contacts = read_at(&group, start);

    // The wall clock moves 60 s, six sessions, while the monotonic clock moves 1 s.
    let settled = settle_with_sessions(
        group.clone(),
        GROUP,
        at(60_000),
        &contacts,
        monotonic_at(start, 1_000),
    );

    assert_eq!(group, settled);
}

#[test]
fn a_backward_wall_clock_jump_still_removes_a_silent_member() {
    let start = tokio::time::Instant::now();
    let group = formed("leader", &[("leader", 0), ("follower", 0)]);
    let contacts = read_at(&group, start);

    // The wall clock moves back 60 s, while the monotonic clock moves 1 ms past the session.
    let settled = settle_with_sessions(
        group,
        GROUP,
        at(0) - Duration::from_secs(60),
        &contacts,
        monotonic_at(start, 10_001),
    );

    assert!(settled.member_ids().is_empty(), "{settled}");
}

#[test]
fn a_changed_contact_restarts_the_session() {
    let start = tokio::time::Instant::now();
    let mut contacts = read_at(&formed("leader", &[("leader", 0), ("follower", 0)]), start);

    // The wall clock stays at the start, give or take 1 ms. The leader's heartbeat, stored by
    // another broker, stamps a new contact that this coordinator reads 8 s in.
    let group = formed("leader", &[("leader", 1), ("follower", 0)]);
    contacts.observe(GROUP, &group, monotonic_at(start, 8_000));

    let settled = settle_with_sessions(group, GROUP, at(1), &contacts, monotonic_at(start, 11_000));

    assert_eq!(ids(&["leader"]), settled.member_ids());
}

#[test]
fn next_change_is_the_earliest_lapse_on_the_monotonic_clock() {
    let start = tokio::time::Instant::now();
    let mut contacts = read_at(&formed("leader", &[("leader", 0), ("follower", 0)]), start);

    let group = formed("leader", &[("leader", 4_000), ("follower", 0)]);
    contacts.observe(GROUP, &group, monotonic_at(start, 4_000));

    // The wall clock reads an hour on, which a lapse on the monotonic clock does not follow.
    assert_eq!(
        Some(start + SESSION_TIMEOUT),
        next_change(
            &group,
            GROUP,
            &contacts,
            at(3_600_000),
            monotonic_at(start, 5_000)
        )
    );
}

/// A coordinator that has not read the group before, as after a restart, gives each member a
/// whole session from its first read, as Kafka gives each member of a group that it loads.
#[tokio::test(start_paused = true)]
async fn a_restarted_coordinator_gives_each_member_a_full_session() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;

    let an_hour_ago = SystemTime::now() - Duration::from_secs(3_600);
    store(
        &storage,
        &[("leader", an_hour_ago), ("silent", an_hour_ago)],
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    assert_eq!(ids(&["leader", "silent"]), describe(&controller).await?);

    tokio::time::advance(SESSION_TIMEOUT - Duration::from_millis(1)).await;
    assert_eq!(ErrorCode::None, heartbeat(&controller, "leader").await?);
    assert_eq!(ids(&["leader", "silent"]), describe(&controller).await?);

    tokio::time::advance(Duration::from_millis(2)).await;
    assert_eq!(ids(&["leader"]), describe(&controller).await?);

    // A later read still finds the silent member's session over, though storage still holds the
    // member, because a describe stores nothing.
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(ids(&["leader"]), describe(&controller).await?);

    Ok(())
}

/// Two coordinators share one storage. One member sends heartbeats through each. Neither removes a
/// live member that sends its heartbeats through the other. Once a member stops, the other
/// coordinator removes it within a session of its first read of the member's last contact.
#[tokio::test(start_paused = true)]
async fn two_coordinators_over_one_storage_keep_a_live_member_and_remove_a_silent_one() -> Result<()>
{
    let storage = super::storage("cluster", 111).await?;

    let now = SystemTime::now();
    store(&storage, &[("through-a", now), ("through-b", now)]).await?;

    let a = Controller::with_storage(storage.clone())?;
    let b = Controller::with_storage(storage)?;

    // Three sessions, with a heartbeat from each member every 3 s.
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(ErrorCode::None, heartbeat(&a, "through-a").await?);
        assert_eq!(ErrorCode::None, heartbeat(&b, "through-b").await?);
    }

    assert_eq!(ids(&["through-a", "through-b"]), describe(&b).await?);

    // "through-a" stops. Coordinator b reads its last contact at its next heartbeat, 1 s later.
    for _ in 0..9 {
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(ErrorCode::None, heartbeat(&b, "through-b").await?);
    }

    // 9 s after its last contact, and 8 s after b read it, "through-a" is in time.
    assert_eq!(ids(&["through-a", "through-b"]), describe(&b).await?);

    // 12 s after its last contact, at least 11 s after b read it, "through-a" is gone.
    tokio::time::advance(Duration::from_secs(3)).await;
    assert_eq!(ids(&["through-b"]), describe(&b).await?);

    Ok(())
}
