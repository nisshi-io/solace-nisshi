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

use pretty_assertions::assert_eq;

use super::{
    super::*,
    group,
    join_group::GROUP,
    session_expiry::{monotonic_at, read_at},
};

#[test]
fn a_parked_join_past_its_timeout_waits_for_the_absent_members_session() {
    let start = tokio::time::Instant::now();
    let mut contacts = read_at(&group::formed("joined", &[("joined", 0)]), start);
    let group = group::forming(
        "joined",
        &[("joined", 0), ("absent", 15_000)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    );

    super::observe(
        &mut contacts,
        &group,
        group::at(15_000),
        monotonic_at(start, 15_000),
    );
    let now = monotonic_at(start, 20_000);
    let (settled, _) = settle_with_sessions(group, GROUP, group::at(20_000), &contacts, now);

    assert_eq!(
        Some(monotonic_at(start, 25_000)),
        next_change(&settled, GROUP, &contacts, group::at(20_000), now)
    );
}

#[test]
fn a_group_with_every_join_parked_waits_for_the_join_deadline() {
    let group = group::forming(
        "joined",
        &[("joined", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    );

    let start = tokio::time::Instant::now();
    let contacts = read_at(&group, start);
    assert_eq!(
        Some(monotonic_at(start, 60_000)),
        next_change(&group, GROUP, &contacts, group::at(0), start)
    );
}

#[test]
fn a_stable_group_wakes_when_the_first_session_ends() {
    let group = group::formed("leader", &[("follower", 5_000), ("leader", 1_000)]);

    let start = tokio::time::Instant::now();
    let mut contacts = read_at(
        &group::formed("leader", &[("leader", 1_000)]),
        monotonic_at(start, 1_000),
    );
    let now = monotonic_at(start, 5_000);
    super::observe(&mut contacts, &group, group::at(5_000), now);
    assert_eq!(
        Some(monotonic_at(start, 11_000)),
        next_change(&group, GROUP, &contacts, group::at(5_000), now)
    );
}
