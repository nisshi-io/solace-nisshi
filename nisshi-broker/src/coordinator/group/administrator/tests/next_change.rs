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

use super::{super::*, group};

#[test]
fn a_parked_join_past_its_timeout_waits_for_the_absent_members_session() {
    let group = Wrapper::Forming(group::forming(
        "joined",
        &[("joined", 0), ("absent", 15_000)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    ));

    let settled = group.settle_with_sessions("group", group::at(20_000));

    assert_eq!(Some(group::at(25_000)), settled.next_change());
}

#[test]
fn a_group_with_every_join_parked_waits_for_the_join_deadline() {
    let group = Wrapper::Forming(group::forming(
        "joined",
        &[("joined", 0)],
        group::join_phase(group::at(60_000), &["joined"]),
        None,
    ));

    assert_eq!(Some(group::at(60_000)), group.next_change());
}

#[test]
fn a_stable_group_wakes_when_the_first_session_ends() {
    let group = Wrapper::Formed(group::formed(
        "leader",
        &[("follower", 5_000), ("leader", 1_000)],
        None,
    ));

    assert_eq!(Some(group::at(11_000)), group.next_change());
}
