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

use pretty_assertions::assert_eq;

use super::{
    super::*,
    group::{StoredMember, at, formed_with_sessions},
    join_group::GROUP,
    session_expiry::{monotonic_at, read_at, settle_at},
};

const SHORT_MS: i32 = 10_000;
const LONG_MS: i32 = 45_000;

fn member(member_id: &str, session_timeout_ms: i32) -> StoredMember<'_> {
    StoredMember {
        member_id,
        session_timeout_ms: Some(session_timeout_ms),
        ..StoredMember::default()
    }
}

fn ids(member_ids: &[&str]) -> Vec<String> {
    member_ids
        .iter()
        .map(|member_id| (*member_id).to_owned())
        .collect()
}

#[test]
fn a_member_that_asked_for_longer_outlasts_the_member_that_formed_the_group() {
    let group = formed_with_sessions(
        "short",
        SHORT_MS,
        [member("short", SHORT_MS), member("long", LONG_MS)],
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
    let group = formed_with_sessions(
        "long",
        LONG_MS,
        [member("long", LONG_MS), member("short", SHORT_MS)],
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
        &formed_with_sessions(
            "leader",
            SHORT_MS,
            [member("leader", SHORT_MS), member("long", LONG_MS)],
        ),
        start,
    );

    // The leader's heartbeat at 40 s stamps a contact that the coordinator reads then, so that
    // its own 10 s session runs past the 45 s member's.
    let group = formed_with_sessions(
        "leader",
        SHORT_MS,
        [
            StoredMember {
                last_contact_ms: 40_000,
                ..member("leader", SHORT_MS)
            },
            member("long", LONG_MS),
        ],
    );
    super::observe(
        &mut contacts,
        &group,
        at(40_000),
        monotonic_at(start, 40_000),
    );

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
fn a_member_without_a_stored_timeout_uses_the_group_timeout() {
    let group = formed_with_sessions(
        "leader",
        SHORT_MS,
        [
            member("leader", LONG_MS),
            StoredMember {
                member_id: "stored",
                ..StoredMember::default()
            },
        ],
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
fn next_change_uses_the_earliest_member_deadline() {
    let group = formed_with_sessions(
        "long",
        LONG_MS,
        [member("long", LONG_MS), member("short", SHORT_MS)],
    );
    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);

    assert_eq!(
        Some(monotonic_at(start, 10_000)),
        next_change(&group, GROUP, &contacts, at(0), start)
    );
}
