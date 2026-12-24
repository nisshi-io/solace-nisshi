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

use super::*;

mod deadlines;
mod expire_member;
mod group;
mod rebalance;

type Result<T, E = nisshi_sans_io::Error> = std::result::Result<T, E>;

#[test]
fn forming_without_a_protocol_has_no_leader() {
    let forming = Forming::from_parts(None, None, Some("member".into()));
    assert_eq!(None, forming.leader());
    assert_eq!(None, forming.protocol_type());

    let forming = Forming::from_parts(Some("consumer".into()), None, Some("member".into()));
    assert_eq!(None, forming.leader());
}

#[test]
fn empty_group_is_created_at_the_given_time() {
    let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    assert_eq!(now, Wrapper::Forming(Inner::new_at(now)).inception());
}

#[test]
fn forming_keeps_the_leader_with_its_protocol() {
    let forming = Forming::from_parts(
        Some("consumer".into()),
        Some("range".into()),
        Some("member".into()),
    );

    assert_eq!(Some("consumer"), forming.protocol_type());
    assert_eq!(Some("range"), forming.protocol_name());
    assert_eq!(Some("member"), forming.leader());
}
