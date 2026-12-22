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

//! Tests that `Controller` times each member on the session timeout of its own `JoinGroup`, as
//! Kafka times each member on its own `sessionTimeoutMs`, and not on the timeout of the member
//! that formed the group.

use bytes::Bytes;
use nisshi_sans_io::{
    join_group_response::{JoinGroupResponse, JoinGroupResponseMember},
    sync_group_request::SyncGroupRequestAssignment,
};
use nisshi_storage::{GroupMember, GroupState};
use pretty_assertions::assert_eq;

use super::{
    super::*,
    group::at,
    join_group::GROUP,
    session_expiry::{describe, monotonic_at, read_at, settle_at},
};

const SHORT_MS: i32 = 10_000;
const LONG_MS: i32 = 45_000;

/// A member of a stored group: its id, when it was last in contact, and the session timeout that
/// the group stores for it.
type Stored<'a> = (&'a str, u64, Option<i32>);

/// Returns a stable group at generation 1, led by the first of `members`, whose own session
/// timeout is `group_session_timeout_ms`.
fn stable(group_session_timeout_ms: i32, members: &[Stored<'_>]) -> Wrapper {
    Wrapper::from_group_detail(GroupDetail {
        session_timeout_ms: group_session_timeout_ms,
        rebalance_timeout_ms: Some(60_000),
        members: members
            .iter()
            .map(|(member_id, last_contact, session_timeout_ms)| {
                (
                    (*member_id).to_owned(),
                    GroupMember {
                        join_response: JoinGroupResponseMember::default()
                            .member_id((*member_id).to_owned())
                            .metadata(Bytes::from_static(b"m")),
                        last_contact: Some(at(*last_contact)),
                        session_timeout_ms: *session_timeout_ms,
                        ..GroupMember::default()
                    },
                )
            })
            .collect(),
        generation_id: 1,
        skip_assignment: Some(false),
        inception: at(0),
        state: GroupState::Formed {
            protocol_type: "consumer".to_owned(),
            protocol_name: "range".to_owned(),
            leader: members[0].0.to_owned(),
            assignments: BTreeMap::new(),
        },
        rebalance: Box::default(),
    })
}

fn ids(member_ids: &[&str]) -> Vec<String> {
    member_ids
        .iter()
        .map(|member_id| (*member_id).to_owned())
        .collect()
}

#[test]
fn a_member_that_asked_for_longer_outlasts_the_member_that_formed_the_group() {
    let group = stable(
        SHORT_MS,
        &[("short", 0, Some(SHORT_MS)), ("long", 0, Some(LONG_MS))],
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    assert_eq!(
        ids(&["long"]),
        settle_at(group.clone(), &contacts, start, 10_000).member_ids()
    );
    assert_eq!(
        ids(&["long"]),
        settle_at(group, &contacts, start, 30_000).member_ids()
    );
}

#[test]
fn a_member_that_asked_for_shorter_lapses_before_the_member_that_formed_the_group() {
    let group = stable(
        LONG_MS,
        &[("long", 0, Some(LONG_MS)), ("short", 0, Some(SHORT_MS))],
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    assert_eq!(
        ids(&["long", "short"]),
        settle_at(group.clone(), &contacts, start, 9_999).member_ids()
    );
    assert_eq!(
        ids(&["long"]),
        settle_at(group, &contacts, start, 10_000).member_ids()
    );
}

#[test]
fn a_member_lapses_at_its_own_session_timeout() {
    let start = tokio::time::Instant::now();
    let mut contacts = read_at(
        &stable(
            SHORT_MS,
            &[("leader", 0, Some(SHORT_MS)), ("long", 0, Some(LONG_MS))],
        ),
        start,
    );

    // The leader's heartbeat at 40 s stamps a contact that the coordinator reads then, so that
    // its own 10 s session runs past the 45 s member's.
    let group = stable(
        SHORT_MS,
        &[
            ("leader", 40_000, Some(SHORT_MS)),
            ("long", 0, Some(LONG_MS)),
        ],
    );
    contacts.observe(GROUP, &group, monotonic_at(start, 40_000));

    assert_eq!(
        ids(&["leader", "long"]),
        settle_at(group.clone(), &contacts, start, 44_999).member_ids()
    );
    assert_eq!(
        ids(&["leader"]),
        settle_at(group, &contacts, start, 45_000).member_ids()
    );
}

/// A member that an earlier version stored has no session timeout of its own, so the coordinator
/// times it on the group's.
#[test]
fn a_member_stored_without_a_session_timeout_lapses_on_the_group_s() {
    let group = stable(
        SHORT_MS,
        &[("leader", 0, Some(LONG_MS)), ("stored", 0, None)],
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    assert_eq!(
        ids(&["leader", "stored"]),
        settle_at(group.clone(), &contacts, start, 9_999).member_ids()
    );
    assert_eq!(
        ids(&["leader"]),
        settle_at(group, &contacts, start, 10_000).member_ids()
    );
}

#[test]
fn next_change_is_the_earliest_lapse_of_any_member_s_own_session() {
    let group = stable(
        LONG_MS,
        &[("long", 0, Some(LONG_MS)), ("short", 0, Some(SHORT_MS))],
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    assert_eq!(
        Some(monotonic_at(start, 10_000)),
        next_change(&group, GROUP, &contacts, at(0), start)
    );
}

/// Joins `instance` as a static member with `session_timeout_ms`, and returns the response.
async fn join<O>(
    controller: &Controller<O>,
    instance: &str,
    session_timeout_ms: i32,
) -> Result<JoinGroupResponse>
where
    O: Storage + Clone,
{
    let protocols = [JoinGroupRequestProtocol::default()
        .name("range".into())
        .metadata(Bytes::from_static(b"m"))];

    controller
        .join(
            9,
            Some("client"),
            None,
            GROUP,
            session_timeout_ms,
            Some(300_000),
            "",
            Some(instance),
            "consumer",
            Some(&protocols),
            None,
        )
        .await
        .and_then(|body| JoinGroupResponse::try_from(body).map_err(Into::into))
}

/// Sends `SyncGroup` for `joined`, with an assignment for each member when it leads.
async fn sync<O>(
    controller: &Controller<O>,
    joined: &JoinGroupResponse,
    instance: &str,
    member_ids: &[String],
) -> Result<()>
where
    O: Storage + Clone,
{
    let assignments = if joined.leader == joined.member_id {
        member_ids
            .iter()
            .map(|member_id| {
                SyncGroupRequestAssignment::default()
                    .member_id(member_id.clone())
                    .assignment(Bytes::from_static(b"a"))
            })
            .collect()
    } else {
        Vec::new()
    };

    _ = controller
        .sync(
            GROUP,
            joined.generation_id,
            &joined.member_id,
            Some(instance),
            Some("consumer"),
            Some("range"),
            Some(&assignments),
        )
        .await?;
    Ok(())
}

/// Two members join one group through `Controller`, one with a 10 s session timeout and one with
/// 45 s, and neither sends a heartbeat after its `SyncGroup`, which starts its session. 20 s on,
/// the 10 s member is gone and the 45 s member stays. The group's own timeout is either member's,
/// so on that timeout alone both would stay or both would go.
#[tokio::test(start_paused = true)]
async fn each_member_of_a_group_lapses_on_its_own_session_timeout() -> Result<()> {
    let storage = super::storage("cluster", 111).await?;
    let controller = Controller::new(
        storage,
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(10),
            ..GroupCoordinatorConfig::default()
        },
    );

    let (short, long) = tokio::try_join!(
        join(&controller, "short", SHORT_MS),
        join(&controller, "long", LONG_MS)
    )?;
    assert_eq!(
        (i16::from(ErrorCode::None), i16::from(ErrorCode::None)),
        (short.error_code, long.error_code)
    );

    let mut member_ids = vec![short.member_id.clone(), long.member_id.clone()];
    member_ids.sort();

    _ = tokio::try_join!(
        sync(&controller, &short, "short", &member_ids),
        sync(&controller, &long, "long", &member_ids)
    )?;
    assert_eq!(member_ids, describe(&controller).await?);

    tokio::time::advance(Duration::from_secs(20)).await;

    assert_eq!(vec![long.member_id], describe(&controller).await?);
    Ok(())
}
