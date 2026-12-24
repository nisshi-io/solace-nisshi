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

//! Session expiry uses the monotonic clock, starting at the first read of a stored contact.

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
fn contacts_forget_departed_members_and_removed_groups() {
    let start = tokio::time::Instant::now();
    let group = formed("leader", &[("leader", 0), ("follower", 0)]);
    let mut reads = read_at(&group, start);
    assert_eq!(
        Some(start),
        reads.contacts.first_read(GROUP, "follower", at(0))
    );

    super::observe(
        &mut reads,
        &formed("leader", &[("leader", 0)]),
        at(0),
        start,
    );
    assert_eq!(None, reads.contacts.first_read(GROUP, "follower", at(0)));
    assert_eq!(
        Some(start),
        reads.contacts.first_read(GROUP, "leader", at(0))
    );

    reads.retain_listed(&BTreeSet::new(), reads.revision);
    assert_eq!(None, reads.contacts.first_read(GROUP, "leader", at(0)));

    super::observe(&mut reads, &group, at(0), start);
    assert_eq!(
        Some(start),
        reads.contacts.first_read(GROUP, "leader", at(0))
    );
    reads.forget(GROUP);
    assert_eq!(None, reads.contacts.first_read(GROUP, "leader", at(0)));
}

#[test]
fn next_change_allows_a_full_session_for_an_unread_contact() {
    let group = formed("leader", &[("leader", 0)]);
    let monotonic_now = tokio::time::Instant::now();
    assert_eq!(
        Some(monotonic_now + SESSION_TIMEOUT),
        next_change(
            &group,
            GROUP,
            &FirstReads::new(GroupCoordinatorConfig::default()),
            at(60_000),
            monotonic_now
        )
    );
}

#[test]
fn a_member_without_a_contact_expires_immediately() {
    let mut detail = GroupDetail::from(&formed("leader", &[("leader", 0)]));
    for member in detail.members.values_mut() {
        member.last_contact = None;
    }
    let group = Wrapper::from_group_detail(detail);
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);
    assert_eq!(
        Some(start),
        next_change(&group, GROUP, &contacts, at(0), start)
    );
    let (settled, _) = settle_with_sessions(group, GROUP, at(0), &contacts, start);
    assert!(settled.member_ids().is_empty());
}

#[test]
fn a_forward_wall_clock_jump_removes_no_member() {
    let start = tokio::time::Instant::now();
    let group = formed("leader", &[("leader", 0), ("follower", 0)]);
    let contacts = read_at(&group, start);

    // The wall clock moves 60 s, six sessions, while the monotonic clock moves 1 s.
    let (settled, _) = settle_with_sessions(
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
    let (settled, _) = settle_with_sessions(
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
    super::observe(&mut contacts, &group, at(8_000), monotonic_at(start, 8_000));

    let (settled, _) =
        settle_with_sessions(group, GROUP, at(1), &contacts, monotonic_at(start, 11_000));

    assert_eq!(ids(&["leader"]), settled.member_ids());
}

#[test]
fn next_change_is_the_earliest_lapse_on_the_monotonic_clock() {
    let start = tokio::time::Instant::now();
    let mut contacts = read_at(&formed("leader", &[("leader", 0), ("follower", 0)]), start);

    let group = formed("leader", &[("leader", 4_000), ("follower", 0)]);
    super::observe(&mut contacts, &group, at(4_000), monotonic_at(start, 4_000));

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

async fn delete<O>(controller: &Controller<O>) -> Result<ErrorCode>
where
    O: Storage + Clone,
{
    let Body::DeleteGroupsResponse(response) = controller.delete_groups(&[GROUP.into()]).await?
    else {
        return Err(Error::Message(String::from("not a DeleteGroups response")));
    };
    let results = response.results.unwrap_or_default();
    assert_eq!(1, results.len());
    assert_eq!(GROUP, results[0].group_id);
    ErrorCode::try_from(results[0].error_code).map_err(Into::into)
}

#[tokio::test(start_paused = true)]
async fn delete_groups_counts_the_session_from_the_first_delete() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    store(&storage, &[("silent", at(0))]).await?;
    let controller = Controller::with_storage(storage.clone())?;

    assert_eq!(ErrorCode::NonEmptyGroup, delete(&controller).await?);
    tokio::time::advance(SESSION_TIMEOUT + Duration::from_millis(1)).await;
    assert_eq!(ErrorCode::None, delete(&controller).await?);
    assert!(storage.group_with_version(GROUP).await?.is_none());
    Ok(())
}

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

    tokio::time::advance(Duration::from_millis(1)).await;
    assert_eq!(ids(&["leader"]), describe(&controller).await?);

    // A later read still finds the silent member's session over, though storage still holds the
    // member, because a describe stores nothing.
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(ids(&["leader"]), describe(&controller).await?);

    Ok(())
}

/// Each coordinator times a session from its own first read, even if another coordinator
/// wrote the contact earlier.
#[tokio::test(start_paused = true)]
async fn two_coordinators_over_one_storage_keep_a_live_member_and_remove_a_silent_one() -> Result<()>
{
    let storage = super::storage("cluster", 111).await?;

    let now = SystemTime::now();
    store(&storage, &[("through-a", now), ("through-b", now)]).await?;

    let a = Controller::with_storage(storage.clone())?;
    let b = Controller::with_storage(storage)?;

    // Three sessions, with a heartbeat from each member every 3 s. Sending b's first keeps
    // b from reading a's last heartbeat until the next round.
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(3)).await;
        assert_eq!(ErrorCode::None, heartbeat(&b, "through-b").await?);
        assert_eq!(ErrorCode::None, heartbeat(&a, "through-a").await?);
    }

    assert_eq!(ids(&["through-a", "through-b"]), describe(&a).await?);

    // "through-a" stops. Coordinator b first reads the last contact 1 s later.
    for _ in 0..10 {
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(ErrorCode::None, heartbeat(&b, "through-b").await?);
    }

    // At 10.5 s since contact, only 9.5 s have passed since b read it.
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(ids(&["through-a", "through-b"]), describe(&b).await?);

    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(ids(&["through-b"]), describe(&b).await?);

    Ok(())
}
