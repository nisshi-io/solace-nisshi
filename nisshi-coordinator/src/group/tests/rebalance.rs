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

//! The rebalance protocol of Kafka's classic group coordinator, driven through the group's state
//! transitions at an explicit time, so that each test is deterministic and never sleeps.

use std::assert_matches;

use nisshi_sans_io::{
    heartbeat_response::HeartbeatResponse, join_group_response::JoinGroupResponse,
    sync_group_request::SyncGroupRequestAssignment, sync_group_response::SyncGroupResponse,
};
use nisshi_storage::GroupMember;
use pretty_assertions::assert_eq;

use super::super::super::{GroupCoordinatorConfig, SessionTimeout};
use super::{super::*, Result};

const GROUP: &str = "group";
const PROTOCOL_TYPE: &str = "consumer";
const CLIENT_ID: &str = "client";
const CLIENT_HOST: &str = "/192.0.2.7";

const SESSION_TIMEOUT_MS: i32 = 45_000;
const REBALANCE_TIMEOUT_MS: i32 = 20_000;
const INITIAL_REBALANCE_DELAY: Duration = Duration::from_secs(3);
const LATEST_JOIN_GROUP_VERSION: i16 = 9;

/// Returns the time `millis` after the start of a test.
fn at(millis: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000) + Duration::from_millis(millis)
}

fn protocols(metadata: &'static [u8]) -> Vec<JoinGroupRequestProtocol> {
    vec![
        JoinGroupRequestProtocol::default()
            .name("range".into())
            .metadata(Bytes::from_static(metadata)),
    ]
}

#[track_caller]
fn join_response(reply: &Reply) -> JoinGroupResponse {
    match reply {
        Reply::Ready(body) => JoinGroupResponse::try_from(body.clone()).expect("a join response"),
        Reply::Held { member_id } => panic!("the join of {member_id} is held"),
    }
}

#[track_caller]
fn sync_response(reply: &Reply) -> SyncGroupResponse {
    match reply {
        Reply::Ready(body) => SyncGroupResponse::try_from(body.clone()).expect("a sync response"),
        Reply::Held { member_id } => panic!("the sync of {member_id} is held"),
    }
}

#[track_caller]
fn error_code(code: i16) -> ErrorCode {
    ErrorCode::try_from(code).expect("an error code")
}

fn removed(member_ids: &[&str]) -> ExpireOutcome {
    ExpireOutcome::Removed {
        member_ids: member_ids
            .iter()
            .map(|member_id| (*member_id).to_owned())
            .collect(),
    }
}

/// Returns each wait of `group` whose stored deadline is at or before `now`.
fn due(group: &Wrapper, now: SystemTime) -> PassedDeadlines {
    group
        .deadlines(now, &GroupCoordinatorConfig::default())
        .into_iter()
        .filter(|stored| stored.at <= now)
        .map(|stored| (stored.deadline, stored.at))
        .collect()
}

fn held(member_id: &str) -> Reply {
    Reply::Held {
        member_id: member_id.to_owned(),
    }
}

/// Settles the group before each request at the time the test supplies.
/// The test calls [`Harness::expire`] separately when a session lapses.
struct Harness {
    group: Option<Wrapper>,
    session_timeout_ms: i32,
    rebalance_timeout_ms: i32,
}

impl Harness {
    fn new() -> Self {
        Self {
            group: Some(Wrapper::Forming(Inner::new())),
            session_timeout_ms: SESSION_TIMEOUT_MS,
            rebalance_timeout_ms: REBALANCE_TIMEOUT_MS,
        }
    }

    fn group(&self) -> &Wrapper {
        self.group.as_ref().expect("a group")
    }

    /// Settles the group as a caller whose clock reads `now` does, when the wall clock and the
    /// monotonic clock run in step: each wait whose stored deadline is at or before `now` has
    /// passed. A change can start a wait whose deadline is also due, such as the next delay of
    /// an empty group's join phase, so this settles again until no wait is due.
    fn settled(&mut self, now: SystemTime) -> Wrapper {
        let mut group = self.group.take().expect("a group");

        loop {
            let passed = due(&group, now);
            if passed == PassedDeadlines::default() {
                return group;
            }

            let settled = group.clone().settle(GROUP, now, &passed);
            if settled == group {
                return settled;
            }
            group = settled;
        }
    }

    fn settle(&mut self, now: SystemTime) {
        self.group = Some(self.settled(now));
    }

    fn expire(&mut self, now: SystemTime, member_id: &str) -> ExpireOutcome {
        let passed = due(self.group(), now);
        let (group, expiry) = self
            .group
            .take()
            .expect("a group")
            .expire_member(now, member_id, &passed);
        self.group = Some(group);
        expiry
    }

    fn join_as(
        &mut self,
        now: SystemTime,
        api_version: i16,
        member_id: &str,
        group_instance_id: Option<&str>,
        metadata: &'static [u8],
    ) -> Reply {
        let protocols = protocols(metadata);
        let request = JoinRequest {
            api_version,
            client_id: Some(CLIENT_ID),
            client_host: Some(CLIENT_HOST),
            group_id: GROUP,
            session_timeout: SessionTimeout::new(
                self.session_timeout_ms,
                &GroupCoordinatorConfig::DEFAULT,
            )
            .expect("valid session timeout"),
            rebalance_timeout_ms: self.rebalance_timeout_ms,
            member_id,
            group_instance_id,
            protocol_type: PROTOCOL_TYPE,
            protocols: Some(&protocols),
            reason: None,
        };

        let (group, reply) = self
            .settled(now)
            .join(now, &request, INITIAL_REBALANCE_DELAY);
        self.group = Some(group);
        reply
    }

    fn join(&mut self, now: SystemTime, member_id: &str) -> Reply {
        self.join_as(now, LATEST_JOIN_GROUP_VERSION, member_id, None, b"m")
    }

    /// Returns the member id that `MEMBER_ID_REQUIRED` gives a new dynamic member.
    fn new_member_id(&mut self, now: SystemTime) -> String {
        let response = join_response(&self.join(now, ""));
        assert_eq!(ErrorCode::MemberIdRequired, error_code(response.error_code));
        response.member_id
    }

    /// Adds a dynamic member, and returns its id and the reply to its join.
    fn add_member(&mut self, now: SystemTime) -> (String, Reply) {
        let member_id = self.new_member_id(now);
        let reply = self.join(now, &member_id);
        (member_id, reply)
    }

    /// Adds a static member, and returns its id.
    fn add_static_member(&mut self, now: SystemTime, group_instance_id: &str) -> String {
        match self.join_as(
            now,
            LATEST_JOIN_GROUP_VERSION,
            "",
            Some(group_instance_id),
            b"m",
        ) {
            Reply::Held { member_id } => member_id,
            Reply::Ready(body) => panic!("the static member's join was answered: {body:?}"),
        }
    }

    fn sync(
        &mut self,
        now: SystemTime,
        member_id: &str,
        generation_id: i32,
        assignments: &[SyncGroupRequestAssignment],
    ) -> Reply {
        let request = SyncRequest {
            group_id: GROUP,
            generation_id,
            member_id,
            group_instance_id: None,
            protocol_type: Some(PROTOCOL_TYPE),
            protocol_name: Some("range"),
            assignments: Some(assignments),
        };

        let (group, reply) = self.settled(now).sync(now, &request);
        self.group = Some(group);
        reply
    }

    fn heartbeat_as(
        &mut self,
        now: SystemTime,
        member_id: &str,
        group_instance_id: Option<&str>,
        generation_id: i32,
    ) -> ErrorCode {
        let (group, body) =
            self.settled(now)
                .heartbeat(now, GROUP, generation_id, member_id, group_instance_id);
        self.group = Some(group);
        error_code(
            HeartbeatResponse::try_from(body)
                .expect("a heartbeat response")
                .error_code,
        )
    }

    fn heartbeat(&mut self, now: SystemTime, member_id: &str, generation_id: i32) -> ErrorCode {
        self.heartbeat_as(now, member_id, None, generation_id)
    }

    fn leave(&mut self, now: SystemTime, member_id: &str) {
        let (group, _) = self.settled(now).leave(now, GROUP, Some(member_id), None);
        self.group = Some(group);
    }

    /// Returns whether the group is in Kafka's `PreparingRebalance`.
    fn is_preparing_rebalance(&self) -> bool {
        self.group().join_phase().is_some()
    }

    fn is_stable(&self) -> bool {
        matches!(self.group(), Wrapper::Formed(_))
    }

    fn deadline(&self) -> Option<SystemTime> {
        self.group()
            .join_phase()
            .map(|join_phase| join_phase.deadline)
    }

    fn member_ids(&self) -> BTreeSet<String> {
        self.group().member_ids().into_iter().collect()
    }

    fn assignment(member_id: &str) -> Bytes {
        Bytes::from(format!("assigned to {member_id}"))
    }

    /// Syncs every member after a join phase, the leader first, and returns the members' ids with
    /// the leader first.
    fn sync_all(&mut self, now: SystemTime) -> Vec<String> {
        let leader = self.group().leader().expect("a leader").to_owned();
        let generation_id = self.group().generation_id();
        let member_ids = self.member_ids();

        let assignments = member_ids
            .iter()
            .map(|member_id| {
                SyncGroupRequestAssignment::default()
                    .member_id(member_id.clone())
                    .assignment(Self::assignment(member_id))
            })
            .collect::<Vec<_>>();

        let reply = self.sync(now, &leader, generation_id, &assignments);
        assert_eq!(
            ErrorCode::None,
            error_code(sync_response(&reply).error_code)
        );

        let mut ordered = vec![leader.clone()];

        for member_id in member_ids
            .into_iter()
            .filter(|member_id| *member_id != leader)
        {
            let reply = self.sync(now, &member_id, generation_id, &[]);
            assert_eq!(
                Self::assignment(&member_id),
                sync_response(&reply).assignment
            );
            ordered.push(member_id);
        }

        assert!(self.is_stable());
        ordered
    }

    /// Forms a stable group, at generation 1 and 6 s, of `dynamic` members and a static member for each
    /// of `group_instance_ids`, which all join at the start. Returns the members' ids, the leader
    /// first.
    fn stable_group(&mut self, dynamic: usize, group_instance_ids: &[&str]) -> Vec<String> {
        for _ in 0..dynamic {
            let (_, reply) = self.add_member(at(0));
            assert_matches!(reply, Reply::Held { .. });
        }

        for group_instance_id in group_instance_ids {
            _ = self.add_static_member(at(0), group_instance_id);
        }

        // The later members joined during the first delay, so the join phase gets a second.
        self.settle(at(6_000));
        assert_eq!(1, self.group().generation_id());
        self.sync_all(at(6_000))
    }
}

#[test]
fn initial_join_phase_is_extended_by_new_members_up_to_the_rebalance_timeout() -> Result<()> {
    let mut harness = Harness::new();
    harness.rebalance_timeout_ms = 7_000;

    let (first, reply) = harness.add_member(at(0));
    assert_eq!(held(&first), reply);
    assert_eq!(Some(at(3_000)), harness.deadline());

    _ = harness.add_member(at(1_000));

    harness.settle(at(2_999));
    assert_eq!(Some(at(3_000)), harness.deadline());

    // A member joined during the first delay, so the phase gets another delay.
    harness.settle(at(3_000));
    assert_eq!(Some(at(6_000)), harness.deadline());

    _ = harness.add_member(at(4_000));

    // Only 1 s of the rebalance timeout remains after the first two delays.
    harness.settle(at(6_000));
    assert_eq!(Some(at(7_000)), harness.deadline());

    _ = harness.add_member(at(6_500));

    harness.settle(at(7_000));
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(1, harness.group().generation_id());

    let response = join_response(&harness.join(at(7_000), &first));
    assert_eq!(ErrorCode::None, error_code(response.error_code));
    assert_eq!(first, response.leader);
    assert_eq!(4, response.members.unwrap_or_default().len());
    Ok(())
}

#[test]
fn initial_join_phase_ends_after_one_delay_without_new_members() -> Result<()> {
    let mut harness = Harness::new();

    let (member_id, _) = harness.add_member(at(0));
    assert_eq!(held(&member_id), harness.join(at(2_999), &member_id));

    let response = join_response(&harness.join(at(3_000), &member_id));
    assert_eq!(1, response.generation_id);
    assert_eq!(member_id, response.leader);
    Ok(())
}

#[test]
fn empty_group_at_a_later_generation_also_waits_for_the_initial_delay() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(1, &[]);

    harness.leave(at(5_000), &members[0]);
    assert!(harness.member_ids().is_empty());
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(2, harness.group().generation_id());

    let (member_id, reply) = harness.add_member(at(10_000));
    assert_eq!(held(&member_id), reply);
    assert_matches!(
        harness.group().join_phase(),
        Some(JoinPhase {
            initial_delay: Some(_),
            ..
        })
    );

    harness.settle(at(12_999));
    assert!(harness.is_preparing_rebalance());

    harness.settle(at(13_000));
    assert_eq!(3, harness.group().generation_id());
    Ok(())
}

#[test]
fn a_restored_extension_flag_cannot_delay_a_later_generation() {
    let mut harness = Harness::new();
    let members = harness.stable_group(1, &[]);
    harness.leave(at(7_000), &members[0]);
    _ = harness.add_member(at(10_000));
    _ = harness.add_member(at(11_000));

    let mut stored = GroupDetail::from(harness.group());
    let delay = stored
        .rebalance
        .join_phase
        .as_mut()
        .expect("join phase")
        .initial_delay
        .as_mut()
        .expect("initial delay");
    assert!(delay.remaining_ms >= delay.delay_ms);
    delay.new_member_added = true;
    let restored = Wrapper::from_group_detail(stored);
    assert_eq!(2, restored.generation_id());
    let passed = due(&restored, at(13_000));
    assert_eq!(
        3,
        restored.settle(GROUP, at(13_000), &passed).generation_id()
    );
}

/// Kafka 3.9.1's default coordinator extends the initial delay for new members only at
/// generation 0.
#[test]
fn initial_join_phase_at_a_later_generation_is_not_extended() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(1, &[]);

    harness.leave(at(7_000), &members[0]);
    assert_eq!(2, harness.group().generation_id());

    _ = harness.add_member(at(10_000));
    _ = harness.add_member(at(11_000));

    harness.settle(at(12_999));
    assert!(harness.is_preparing_rebalance());

    harness.settle(at(13_000));
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(3, harness.group().generation_id());
    assert_eq!(2, harness.member_ids().len());
    Ok(())
}

#[test]
fn join_records_each_member_s_own_session_timeout() -> Result<()> {
    let mut harness = Harness::new();

    harness.session_timeout_ms = 10_000;
    let (short, _) = harness.add_member(at(0));

    harness.session_timeout_ms = 45_000;
    let (long, _) = harness.add_member(at(1_000));

    assert_eq!(
        (Duration::from_secs(10), Duration::from_secs(45)),
        (
            harness.group().session_timeout(&short),
            harness.group().session_timeout(&long)
        )
    );
    Ok(())
}

#[test]
fn rejoin_that_starts_a_rebalance_takes_the_new_session_timeout() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);

    harness.session_timeout_ms = 20_000;
    assert_eq!(held(&members[0]), harness.join(at(7_000), &members[0]));

    assert!(harness.is_preparing_rebalance());
    assert_eq!(
        Duration::from_secs(20),
        harness.group().session_timeout(&members[0])
    );
    Ok(())
}

#[test]
fn rejoining_with_the_same_metadata_updates_the_timeout_without_refreshing_last_contact()
-> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);
    let leader = &members[0];

    assert_eq!(held(leader), harness.join(at(7_000), leader));
    let held_group = harness.group().clone();

    assert_eq!(held(leader), harness.join(at(8_000), leader));
    assert_eq!(&held_group, harness.group());

    harness.session_timeout_ms = 20_000;
    assert_eq!(held(leader), harness.join(at(9_000), leader));
    assert_eq!(
        Duration::from_secs(20),
        harness.group().session_timeout(leader)
    );
    assert_eq!(
        held_group.last_contact(leader),
        harness.group().last_contact(leader)
    );
    Ok(())
}

#[test]
fn resuming_a_join_rechecks_the_static_instance_and_member_id() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(0, &["leader", "follower"]);
    let old_id = &members[0];
    assert_eq!(
        held(old_id),
        harness.join_as(
            at(7_000),
            LATEST_JOIN_GROUP_VERSION,
            old_id,
            Some("leader"),
            b"m"
        )
    );
    let replacement = harness.add_static_member(at(8_000), "leader");
    assert_ne!(old_id, &replacement);

    let check_replacement = |group: &Wrapper| {
        let fenced = group.resume_join(old_id, Some("leader"));
        assert_eq!(
            ErrorCode::FencedInstanceId,
            error_code(join_response(&fenced).error_code)
        );
        let missing = group.resume_join(old_id, None);
        assert_eq!(
            ErrorCode::UnknownMemberId,
            error_code(join_response(&missing).error_code)
        );
    };
    check_replacement(harness.group());

    _ = harness.join_as(
        at(9_000),
        LATEST_JOIN_GROUP_VERSION,
        &members[1],
        Some("follower"),
        b"m",
    );
    assert!(harness.sync_all(at(10_000)).contains(&replacement));
    check_replacement(harness.group());
    Ok(())
}

#[test]
fn resuming_a_join_does_not_enroll_the_member_in_a_later_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);
    let (leader, follower) = (&members[0], &members[1]);
    assert_eq!(held(leader), harness.join(at(7_000), leader));
    _ = harness.join(at(8_000), follower);
    _ = harness.sync_all(at(9_000));
    assert_eq!(
        held(follower),
        harness.join_as(
            at(10_000),
            LATEST_JOIN_GROUP_VERSION,
            follower,
            None,
            b"new"
        )
    );

    let resumed = harness.group().resume_join(leader, None);
    assert_eq!(
        ErrorCode::RebalanceInProgress,
        error_code(join_response(&resumed).error_code)
    );
    Ok(())
}

#[test]
fn rebalance_ends_once_every_member_has_rejoined() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);
    let (leader, follower) = (&members[0], &members[1]);

    // The leader's rejoin starts a rebalance, even with the same metadata.
    assert_eq!(held(leader), harness.join(at(10_000), leader));
    assert!(harness.is_preparing_rebalance());
    assert_eq!(1, harness.group().generation_id());

    assert_eq!(
        ErrorCode::RebalanceInProgress,
        harness.heartbeat(at(10_100), follower, 1)
    );

    // The follower's rejoin ends the phase at once.
    let response = join_response(&harness.join(at(10_200), follower));
    assert_eq!(ErrorCode::None, error_code(response.error_code));
    assert_eq!(2, response.generation_id);
    assert_eq!(*leader, response.leader);

    let response = join_response(&harness.join(at(10_300), leader));
    assert_eq!(2, response.generation_id);
    assert_eq!(2, response.members.unwrap_or_default().len());
    Ok(())
}

#[test]
fn rebalance_waits_for_a_pending_member_id() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);

    let pending = harness.new_member_id(at(10_000));
    assert!(
        harness.is_stable(),
        "a pending member id doesn't start a rebalance"
    );

    _ = harness.join(at(10_100), &members[0]);
    assert_eq!(held(&members[1]), harness.join(at(10_200), &members[1]));

    let response = join_response(&harness.join(at(10_300), &pending));
    assert_eq!(2, response.generation_id);
    assert_eq!(3, harness.member_ids().len());
    Ok(())
}

#[test]
fn rebalance_timeout_removes_dynamic_members_that_did_not_rejoin_and_keeps_static_ones()
-> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &["instance"]);
    let leader = &members[0];

    let static_member = members
        .iter()
        .find(|member_id| member_id.starts_with("instance-"))
        .expect("the static member")
        .clone();
    let dynamic_follower = members
        .iter()
        .find(|member_id| *member_id != leader && **member_id != static_member)
        .expect("a dynamic follower")
        .clone();

    assert!(!leader.starts_with("instance-"), "the first member leads");

    assert_eq!(held(leader), harness.join(at(10_000), leader));
    assert_eq!(Some(at(30_000)), harness.deadline());

    harness.settle(at(29_999));
    assert!(harness.is_preparing_rebalance());

    harness.settle(at(30_000));
    assert_eq!(
        BTreeSet::from([leader.clone(), static_member.clone()]),
        harness.member_ids()
    );
    assert!(!harness.member_ids().contains(&dynamic_follower));
    assert_eq!(2, harness.group().generation_id());

    let response = join_response(&harness.join(at(30_000), leader));
    assert_eq!(2, response.members.unwrap_or_default().len());
    Ok(())
}

#[test]
fn member_whose_session_expires_during_a_rebalance_is_removed_and_the_rebalance_ends() -> Result<()>
{
    let mut harness = Harness::new();
    harness.rebalance_timeout_ms = 300_000;
    let members = harness.stable_group(2, &[]);
    let (leader, crashed) = (&members[0], &members[1]);

    assert_eq!(held(leader), harness.join(at(10_000), leader));

    // The crashed member's last contact was its sync at 6 s, and its session timeout is 45 s.
    harness.settle(at(51_000));
    assert!(harness.is_preparing_rebalance());

    assert_eq!(removed(&[crashed]), harness.expire(at(51_001), crashed));
    harness.settle(at(51_001));
    assert!(!harness.member_ids().contains(crashed));
    assert_eq!(2, harness.group().generation_id());
    Ok(())
}

#[test]
fn leave_during_a_rebalance_ends_it_when_every_remaining_member_has_rejoined() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(3, &[]);

    _ = harness.join(at(10_000), &members[0]);
    assert_eq!(held(&members[1]), harness.join(at(10_100), &members[1]));

    harness.leave(at(10_200), &members[2]);
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(2, harness.group().generation_id());
    Ok(())
}

#[test]
fn pending_member_that_leaves_lets_the_join_phase_end() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);

    let pending = harness.new_member_id(at(10_000));
    _ = harness.join(at(10_100), &members[0]);
    _ = harness.join(at(10_200), &members[1]);
    assert!(harness.is_preparing_rebalance());

    harness.leave(at(10_300), &pending);
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(2, harness.group().generation_id());
    Ok(())
}

#[test]
fn leave_from_a_stable_group_starts_a_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);

    harness.leave(at(10_000), &members[1]);
    assert!(harness.is_preparing_rebalance());
    assert_eq!(1, harness.group().generation_id());
    assert_eq!(
        ErrorCode::RebalanceInProgress,
        harness.heartbeat(at(10_100), &members[0], 1)
    );

    let response = join_response(&harness.join(at(10_200), &members[0]));
    assert_eq!(2, response.generation_id);
    Ok(())
}

#[test]
fn follower_rejoin_with_the_same_metadata_in_a_stable_group_is_answered_at_once() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);
    let before = harness.group().clone();

    let response = join_response(&harness.join(at(10_000), &members[1]));
    assert_eq!(ErrorCode::None, error_code(response.error_code));
    assert_eq!(1, response.generation_id);
    assert_eq!(members[0], response.leader);
    assert!(response.members.unwrap_or_default().is_empty());
    assert_eq!(&before, harness.group());
    Ok(())
}

#[test]
fn follower_rejoin_with_new_metadata_starts_a_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);

    assert_eq!(
        held(&members[1]),
        harness.join_as(
            at(10_000),
            LATEST_JOIN_GROUP_VERSION,
            &members[1],
            None,
            b"new"
        )
    );
    assert!(harness.is_preparing_rebalance());
    Ok(())
}

#[test]
fn rejoin_with_the_same_metadata_while_awaiting_the_assignment_is_answered_at_once() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));
    let before = harness.group().clone();

    for member_id in [&leader, &follower] {
        let response = join_response(&harness.join(at(7_000), member_id));
        assert_eq!(1, response.generation_id);
        assert_eq!(leader, response.leader);
    }

    assert_eq!(&before, harness.group());
    Ok(())
}

#[test]
fn static_member_restart_takes_its_place_without_a_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(1, &["instance"]);
    let (leader, old_member_id) = (&members[0], &members[1]);

    let response = join_response(&harness.join_as(
        at(10_000),
        LATEST_JOIN_GROUP_VERSION,
        "",
        Some("instance"),
        b"m",
    ));
    assert_eq!(ErrorCode::None, error_code(response.error_code));
    assert_ne!(*old_member_id, response.member_id);
    assert_eq!(1, response.generation_id);
    assert_eq!(*leader, response.leader);
    assert_eq!(Some(false), response.skip_assignment);
    assert!(harness.is_stable());

    let sync = sync_response(&harness.sync(at(10_100), &response.member_id, 1, &[]));
    assert_eq!(Harness::assignment(old_member_id), sync.assignment);

    assert_eq!(
        ErrorCode::FencedInstanceId,
        harness.heartbeat_as(at(10_200), old_member_id, Some("instance"), 1)
    );
    Ok(())
}

#[test]
fn restarted_static_leader_skips_the_assignment_from_version_9() -> Result<()> {
    for (api_version, skips_assignment) in [(9, true), (8, false)] {
        let mut harness = Harness::new();
        let members = harness.stable_group(0, &["leader", "follower"]);
        let old_leader = &members[0];
        assert!(old_leader.starts_with("leader-"));

        let response =
            join_response(&harness.join_as(at(10_000), api_version, "", Some("leader"), b"m"));
        assert!(harness.is_stable());

        if skips_assignment {
            assert_eq!(response.member_id, response.leader);
            assert_eq!(Some(true), response.skip_assignment);
            assert_eq!(2, response.members.unwrap_or_default().len());
        } else {
            assert_eq!(*old_leader, response.leader);
            assert_eq!(Some(false), response.skip_assignment);
            assert!(response.members.unwrap_or_default().is_empty());
        }
    }

    Ok(())
}

#[test]
fn follower_sync_is_answered_once_the_leader_assignment_is_stored() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));

    assert_eq!(held(&follower), harness.sync(at(6_100), &follower, 1, &[]));

    let assignments = [&leader, &follower].map(|member_id| {
        SyncGroupRequestAssignment::default()
            .member_id(member_id.clone())
            .assignment(Harness::assignment(member_id))
    });
    let reply = harness.sync(at(6_200), &leader, 1, &assignments);
    assert_eq!(
        Harness::assignment(&leader),
        sync_response(&reply).assignment
    );
    assert!(harness.is_stable());

    let reply = harness.sync(at(6_300), &follower, 1, &[]);
    assert_eq!(
        Harness::assignment(&follower),
        sync_response(&reply).assignment
    );
    Ok(())
}

#[test]
fn leader_assignment_gives_an_unassigned_member_an_empty_assignment() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));

    let reply = harness.sync(at(6_100), &leader, 1, &[]);
    assert_eq!(
        ErrorCode::None,
        error_code(sync_response(&reply).error_code)
    );

    let reply = harness.sync(at(6_200), &follower, 1, &[]);
    assert_eq!(
        ErrorCode::None,
        error_code(sync_response(&reply).error_code)
    );
    assert!(sync_response(&reply).assignment.is_empty());
    Ok(())
}

#[test]
fn member_that_never_syncs_is_removed_at_the_rebalance_timeout() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));

    let assignments = [SyncGroupRequestAssignment::default()
        .member_id(leader.clone())
        .assignment(Harness::assignment(&leader))];
    _ = harness.sync(at(6_000), &leader, 1, &assignments);
    assert!(harness.is_stable());

    // The follower keeps heartbeating, so only the missing sync removes it.
    assert_eq!(ErrorCode::None, harness.heartbeat(at(10_000), &follower, 1));
    assert_eq!(ErrorCode::None, harness.heartbeat(at(25_999), &follower, 1));
    assert!(harness.is_stable());

    harness.settle(at(26_000));
    assert!(!harness.member_ids().contains(&follower));
    assert!(harness.is_preparing_rebalance());
    assert_eq!(
        ErrorCode::RebalanceInProgress,
        harness.heartbeat(at(26_100), &leader, 1)
    );
    Ok(())
}

#[test]
fn forming_group_stored_without_a_rebalance_waits_for_every_member_to_rejoin() -> Result<()> {
    let member = |member_id: &str| {
        (
            member_id.to_owned(),
            GroupMember {
                join_response: JoinGroupResponseMember::default()
                    .member_id(member_id.to_owned())
                    .metadata(Bytes::from_static(b"m")),
                last_contact: Some(at(1_000)),
                ..GroupMember::default()
            },
        )
    };

    let detail = GroupDetail {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        members: BTreeMap::from([member("leader"), member("follower")]),
        generation_id: 3,
        state: GroupState::Forming {
            protocol_type: Some(PROTOCOL_TYPE.into()),
            protocol_name: Some("range".into()),
            leader: Some("leader".into()),
        },
        ..GroupDetail::default()
    };

    let mut harness = Harness {
        group: Some(Wrapper::from_group_detail(detail)),
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: REBALANCE_TIMEOUT_MS,
    };

    assert_eq!(Some(at(21_000)), harness.deadline());

    assert_eq!(held("leader"), harness.join(at(2_000), "leader"));
    let response = join_response(&harness.join(at(2_100), "follower"));
    assert_eq!(4, response.generation_id);
    Ok(())
}

#[test]
fn followers_waiting_for_a_slow_leader_keep_their_sessions() -> Result<()> {
    let mut harness = Harness::new();
    harness.rebalance_timeout_ms = 300_000;
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));

    assert_eq!(held(&follower), harness.sync(at(6_100), &follower, 1, &[]));

    // The leader heartbeats while it computes the assignment, and the follower can't, because
    // its sync is held.
    assert_eq!(ErrorCode::None, harness.heartbeat(at(40_000), &leader, 1));
    assert_eq!(ExpireOutcome::Parked, harness.expire(at(51_101), &follower));

    let assignments = [&leader, &follower].map(|member_id| {
        SyncGroupRequestAssignment::default()
            .member_id(member_id.clone())
            .assignment(Harness::assignment(member_id))
    });
    _ = harness.sync(at(56_000), &leader, 1, &assignments);
    assert!(harness.is_stable());
    assert_eq!(Some(at(56_000)), harness.group().last_contact(&follower));

    let reply = harness.sync(at(56_100), &follower, 1, &[]);
    assert_eq!(
        Harness::assignment(&follower),
        sync_response(&reply).assignment
    );
    Ok(())
}

#[test]
fn followers_waiting_for_a_leader_that_never_syncs_survive_the_next_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, followers) = followers_waiting_for_the_leader(&mut harness);

    // The leader never sends SyncGroup, so its session expires 45 s after the join phase ended,
    // and the group rebalances. The followers' syncs are still held, so they haven't heard of the
    // rebalance yet, and they can't heartbeat.
    assert_eq!(removed(&[&leader]), harness.expire(at(51_001), &leader));
    harness.settle(at(51_001));
    assert!(harness.is_preparing_rebalance());
    assert_eq!(followers, harness.member_ids());

    // A request just after the followers' last contact plus their session timeout must not remove
    // them: each still has a SyncGroup in progress, which Kafka answers at once with
    // REBALANCE_IN_PROGRESS. The rebalance restarted their sessions, so a caller that judges
    // them by their last contact doesn't expire them.
    for follower in &followers {
        assert_eq!(Some(at(51_001)), harness.group().last_contact(follower));
    }
    harness.settle(at(51_200));
    assert_eq!(followers, harness.member_ids());

    for follower in &followers {
        let reply = harness.sync(at(51_300), follower, 1, &[]);
        assert_eq!(
            ErrorCode::RebalanceInProgress,
            error_code(sync_response(&reply).error_code)
        );
    }

    for follower in &followers {
        _ = harness.join(at(51_400), follower);
    }
    assert_eq!(2, harness.group().generation_id());
    assert_eq!(followers, harness.member_ids());
    Ok(())
}

/// Forms a group of three dynamic members whose join phase ends at 6 s, and has each follower
/// send SyncGroup at 6.1 s, where it is held for the leader's assignment. Returns the leader and
/// the followers.
fn followers_waiting_for_the_leader(harness: &mut Harness) -> (String, BTreeSet<String>) {
    harness.rebalance_timeout_ms = 300_000;
    for _ in 0..3 {
        _ = harness.add_member(at(0));
    }
    harness.settle(at(6_000));

    let leader = harness.group().leader().expect("a leader").to_owned();
    let followers = harness
        .member_ids()
        .into_iter()
        .filter(|member_id| *member_id != leader)
        .collect::<BTreeSet<_>>();

    for follower in &followers {
        assert_eq!(held(follower), harness.sync(at(6_100), follower, 1, &[]));
    }

    (leader, followers)
}

#[test]
fn followers_waiting_for_a_leader_that_leaves_survive_the_next_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, followers) = followers_waiting_for_the_leader(&mut harness);

    // The leader keeps its session alive, then leaves without sending SyncGroup, as a Java
    // leader does when its poll interval expires while it computes the assignment.
    assert_eq!(ErrorCode::None, harness.heartbeat(at(40_000), &leader, 1));
    harness.leave(at(60_000), &leader);
    assert!(harness.is_preparing_rebalance());
    for follower in &followers {
        assert_eq!(Some(at(60_000)), harness.group().last_contact(follower));
    }

    harness.settle(at(60_100));
    assert_eq!(followers, harness.member_ids());
    Ok(())
}

#[test]
fn followers_waiting_for_a_leader_that_misses_the_sync_deadline_survive_the_next_rebalance()
-> Result<()> {
    let mut harness = Harness::new();
    let (leader, followers) = followers_waiting_for_the_leader(&mut harness);

    // The leader keeps its session alive but never sends SyncGroup, so the coordinator removes
    // it at the sync deadline, a rebalance timeout after the join phase ended.
    for heartbeat_at in (40_000..=280_000).step_by(40_000) {
        assert_eq!(
            ErrorCode::None,
            harness.heartbeat(at(heartbeat_at), &leader, 1)
        );
    }
    harness.settle(at(306_001));
    assert!(harness.is_preparing_rebalance());
    for follower in &followers {
        assert_eq!(Some(at(306_001)), harness.group().last_contact(follower));
    }
    assert_eq!(followers, harness.member_ids());

    harness.settle(at(306_100));
    assert_eq!(followers, harness.member_ids());
    Ok(())
}

#[test]
fn joined_member_outlasts_its_session_timeout_in_a_long_join_phase() -> Result<()> {
    let mut harness = Harness::new();
    harness.rebalance_timeout_ms = 300_000;
    let members = harness.stable_group(2, &[]);
    let (leader, follower) = (&members[0], &members[1]);

    assert_eq!(held(leader), harness.join(at(10_000), leader));
    assert_eq!(
        ErrorCode::RebalanceInProgress,
        harness.heartbeat(at(30_000), follower, 1)
    );

    // The leader's last contact was its join at 10 s, and its session timeout is 45 s, but it
    // waits in the join phase, so its session doesn't expire.
    assert_eq!(ExpireOutcome::Parked, harness.expire(at(56_000), leader));
    harness.settle(at(56_000));
    assert!(harness.member_ids().contains(leader));
    assert!(harness.is_preparing_rebalance());
    Ok(())
}

#[test]
fn leave_during_the_initial_delay_does_not_end_it() -> Result<()> {
    let mut harness = Harness::new();
    let (member_id, _) = harness.add_member(at(0));

    harness.leave(at(1_000), "unknown");
    assert!(harness.is_preparing_rebalance());

    let pending = harness.new_member_id(at(1_100));
    harness.leave(at(1_200), &pending);
    assert!(harness.is_preparing_rebalance());

    assert_eq!(held(&member_id), harness.join(at(2_999), &member_id));
    Ok(())
}

#[test]
fn group_whose_members_expire_while_awaiting_the_assignment_becomes_empty() -> Result<()> {
    let mut harness = Harness::new();
    harness.rebalance_timeout_ms = 300_000;
    _ = harness.add_member(at(0));
    _ = harness.add_member(at(0));
    harness.settle(at(6_000));
    assert_eq!(1, harness.group().generation_id());

    // Neither member syncs nor heartbeats, so both sessions expire 45 s after the join phase
    // ended.
    for member_id in harness.member_ids() {
        assert_eq!(
            removed(&[&member_id]),
            harness.expire(at(51_001), &member_id)
        );
    }
    harness.settle(at(51_001));
    assert!(harness.member_ids().is_empty());
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(2, harness.group().generation_id());
    assert_eq!(None, harness.group().protocol_name());
    Ok(())
}

#[test]
fn pending_member_id_that_expires_while_awaiting_the_assignment_does_not_rebalance() -> Result<()> {
    let mut harness = Harness::new();
    harness.rebalance_timeout_ms = 300_000;
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));

    _ = harness.new_member_id(at(7_000));

    for now in [at(30_000), at(50_000)] {
        for member_id in [&leader, &follower] {
            assert_eq!(ErrorCode::None, harness.heartbeat(now, member_id, 1));
            assert_eq!(Some(now), harness.group().last_contact(member_id));
        }
    }

    harness.settle(at(52_001));
    assert!(!harness.is_preparing_rebalance());
    assert_eq!(1, harness.group().generation_id());
    Ok(())
}

#[test]
fn follower_waiting_for_the_assignment_is_told_to_rejoin_when_the_leader_leaves() -> Result<()> {
    let mut harness = Harness::new();
    let (leader, _) = harness.add_member(at(0));
    let (follower, _) = harness.add_member(at(0));
    harness.settle(at(6_000));

    assert_eq!(held(&follower), harness.sync(at(6_100), &follower, 1, &[]));

    harness.leave(at(6_200), &leader);
    assert!(harness.is_preparing_rebalance());

    let reply = harness.sync(at(6_300), &follower, 1, &[]);
    assert_eq!(
        ErrorCode::RebalanceInProgress,
        error_code(sync_response(&reply).error_code)
    );
    Ok(())
}

#[test]
fn heartbeat_error_codes_follow_the_group_state() -> Result<()> {
    let mut harness = Harness::new();
    let (member_id, _) = harness.add_member(at(0));

    assert_eq!(
        ErrorCode::RebalanceInProgress,
        harness.heartbeat(at(1_000), &member_id, 0),
        "the join phase"
    );

    harness.settle(at(3_000));
    assert_eq!(
        ErrorCode::None,
        harness.heartbeat(at(3_100), &member_id, 1),
        "awaiting the assignment"
    );
    assert_eq!(
        ErrorCode::IllegalGeneration,
        harness.heartbeat(at(3_200), &member_id, 0)
    );
    assert_eq!(
        ErrorCode::UnknownMemberId,
        harness.heartbeat(at(3_300), "unknown", 1)
    );

    _ = harness.sync_all(at(3_400));
    assert_eq!(
        ErrorCode::None,
        harness.heartbeat(at(3_500), &member_id, 1),
        "stable"
    );
    Ok(())
}

#[test]
fn sync_error_codes_follow_the_group_state() -> Result<()> {
    let mut harness = Harness::new();
    let members = harness.stable_group(2, &[]);

    _ = harness.join(at(10_000), &members[0]);

    assert_eq!(
        ErrorCode::RebalanceInProgress,
        error_code(sync_response(&harness.sync(at(10_100), &members[1], 1, &[])).error_code)
    );
    assert_eq!(
        ErrorCode::IllegalGeneration,
        error_code(sync_response(&harness.sync(at(10_200), &members[1], 0, &[])).error_code)
    );
    assert_eq!(
        ErrorCode::UnknownMemberId,
        error_code(sync_response(&harness.sync(at(10_300), "unknown", 1, &[])).error_code)
    );
    Ok(())
}

fn offset_commit(generation_id: Option<i32>, member_id: Option<&str>) -> OffsetCommit<'_> {
    OffsetCommit {
        group_id: GROUP,
        generation_id_or_member_epoch: generation_id,
        member_id,
        group_instance_id: None,
        retention_time_ms: None,
        topics: None,
        is_transactional: false,
    }
}

fn offset_commit_fence(
    group: &Wrapper,
    generation_id: Option<i32>,
    member_id: Option<&str>,
) -> Option<ErrorCode> {
    let detail = offset_commit(generation_id, member_id);

    match group.clone() {
        Wrapper::Forming(mut inner) => {
            let is_completing_rebalance = inner.is_completing_rebalance();
            inner.offset_commit_fence(at(0), &detail, is_completing_rebalance)
        }

        Wrapper::Formed(mut inner) => inner.offset_commit_fence(at(0), &detail, false),
    }
}

#[test]
fn offset_commit_is_fenced_as_kafka_fences_it() -> Result<()> {
    let mut harness = Harness::new();
    assert_eq!(
        None,
        offset_commit_fence(harness.group(), None, None),
        "empty"
    );

    let members = harness.stable_group(2, &[]);
    let member = Some(members[1].as_str());

    assert_eq!(None, offset_commit_fence(harness.group(), Some(1), member));
    assert_eq!(
        Some(ErrorCode::IllegalGeneration),
        offset_commit_fence(harness.group(), Some(0), member)
    );
    assert_eq!(
        Some(ErrorCode::UnknownMemberId),
        offset_commit_fence(harness.group(), None, None)
    );

    // A member commits the offsets of its revoked partitions in the join phase, at the
    // generation that the join phase hasn't changed yet.
    _ = harness.join(at(10_000), &members[0]);
    assert_eq!(None, offset_commit_fence(harness.group(), Some(1), member));

    _ = harness.join(at(10_100), &members[1]);
    assert_eq!(
        Some(ErrorCode::RebalanceInProgress),
        offset_commit_fence(harness.group(), Some(2), member),
        "awaiting the assignment"
    );
    Ok(())
}

#[test]
fn dynamic_member_of_version_3_joins_without_member_id_required() -> Result<()> {
    let mut harness = Harness::new();

    let Reply::Held { member_id } = harness.join_as(at(0), 3, "", None, b"m") else {
        panic!("the join of a version 3 member was answered at once");
    };

    assert!(member_id.starts_with("client-"));
    assert_eq!(BTreeSet::from([member_id]), harness.member_ids());
    Ok(())
}
