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

use std::{
    assert_matches,
    collections::{BTreeMap, BTreeSet},
    slice,
    time::{Duration, SystemTime},
};

use crate::{group, random};
use bytes::Bytes;
use nisshi_broker::{
    Error, Result,
    coordinator::group::{Coordinator, administrator::Controller},
};
use nisshi_sans_io::{
    Body, DescribeGroupsRequest, DescribeGroupsResponse, ErrorCode, JoinGroupResponse,
    RequestInput,
    create_topics_request::CreatableTopic,
    describe_groups_response::{DescribedGroup, DescribedGroupMember},
    join_group_request::JoinGroupRequestProtocol,
    join_group_response::JoinGroupResponseMember,
    sync_group_request::SyncGroupRequestAssignment,
};
use nisshi_storage::{
    DescribeGroupsService, GroupDetail, GroupMember, GroupRebalance, GroupState, InitialDelay,
    JoinPhase, OffsetCommitRequest, PendingSync, Storage, Topition,
};
use rama::{Service, extensions::Extensions};
use rand::{RngExt as _, rng};

/// The authorized operations that Kafka 3.9.1 answers for a group when the broker has no
/// authorizer: the group's supported operations READ (3), DELETE (6) and DESCRIBE (8), as the
/// bitfield `1 << 3 | 1 << 6 | 1 << 8` ([`AuthHelper.authorizedOperations`],
/// [`AclEntry.supportedOperations`]).
///
/// [`AuthHelper.authorizedOperations`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/AuthHelper.scala#L62-L76
/// [`AclEntry.supportedOperations`]: https://github.com/apache/kafka/blob/3.9.1/server/src/main/java/org/apache/kafka/security/authorizer/AclEntry.java#L150-L167
const SUPPORTED_GROUP_OPERATIONS: i32 = 328;

async fn create_group(storage: &impl Storage, group_id: &str) -> Result<()> {
    _ = storage
        .update_group(group_id, GroupDetail::default(), None)
        .await
        .map_err(|err| Error::Message(format!("update_group: {err:?}")))?;
    Ok(())
}

/// Returns each group in `group_ids` as the group coordinator describes it.
async fn describe(
    storage: impl Storage + Clone,
    group_ids: &[String],
    include_authorized_operations: bool,
) -> Result<Vec<DescribedGroup>> {
    describe_with(
        &Controller::with_storage(storage)?,
        group_ids,
        include_authorized_operations,
    )
    .await
}

/// Returns each group in `group_ids` as `controller` describes it.
async fn describe_with<S>(
    controller: &Controller<S>,
    group_ids: &[String],
    include_authorized_operations: bool,
) -> Result<Vec<DescribedGroup>>
where
    S: Storage + Clone,
{
    let response: DescribeGroupsResponse = controller
        .describe_groups(Some(group_ids), include_authorized_operations)
        .await
        .and_then(|body| TryInto::try_into(body).map_err(Into::into))?;

    Ok(response.groups.unwrap_or_default())
}

pub async fn operations_omitted_unless_requested(storage: impl Storage + Clone) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    create_group(&storage, &group_id).await?;

    let groups = describe(storage, &[group_id], false).await?;
    assert_eq!(1, groups.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
    assert_eq!(Some(i32::MIN), groups[0].authorized_operations);

    Ok(())
}

pub async fn found_group_answers_supported_operations_when_asked(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    create_group(&storage, &group_id).await?;

    let groups = describe(storage, &[group_id], true).await?;
    assert_eq!(1, groups.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
    assert_eq!(
        Some(SUPPORTED_GROUP_OPERATIONS),
        groups[0].authorized_operations
    );

    Ok(())
}

/// `DescribeGroups` v0 to v5 describes a group that does not exist with the error NONE and the
/// state `Dead`, as Kafka does. A client reads the group as missing from that state, but fails on
/// `GROUP_ID_NOT_FOUND`.
pub async fn unknown_group_answers_dead(storage: impl Storage + Clone) -> Result<()> {
    for include_authorized_operations in [false, true] {
        let groups = describe(
            storage.clone(),
            &[random::alphanumeric_string(15)],
            include_authorized_operations,
        )
        .await?;
        assert_eq!(1, groups.len());
        assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
        assert_eq!("Dead", groups[0].group_state);
        assert!(groups[0].members.as_deref().unwrap_or_default().is_empty());

        let expected = if include_authorized_operations {
            SUPPORTED_GROUP_OPERATIONS
        } else {
            i32::MIN
        };
        assert_eq!(Some(expected), groups[0].authorized_operations);
    }

    Ok(())
}

/// A group that only committed offsets, and never joined, exists: the broker must answer it as
/// an empty group, not with `GROUP_ID_NOT_FOUND`.
pub async fn group_with_only_committed_offsets_is_empty(
    storage: impl Storage + Clone,
) -> Result<()> {
    let topic_name = random::alphanumeric_string(15);
    _ = storage
        .create_topic(
            CreatableTopic::default()
                .name(topic_name.clone())
                .num_partitions(1)
                .replication_factor(0)
                .assignments(Some([].into()))
                .configs(Some([].into())),
            false,
        )
        .await?;

    let group_id = random::alphanumeric_string(15);
    let topition = Topition::new(topic_name, 0);
    let committed = storage
        .offset_commit(
            &group_id,
            None,
            &[(
                topition.clone(),
                OffsetCommitRequest::default().offset(rng().random_range(0..i64::MAX)),
            )],
        )
        .await?;
    assert_eq!(vec![(topition, ErrorCode::None)], committed);

    let groups = describe(storage, slice::from_ref(&group_id), false).await?;
    assert_eq!(1, groups.len());
    assert_eq!(group_id, groups[0].group_id);
    assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
    assert_eq!("Empty", groups[0].group_state);

    Ok(())
}

/// A group whose consumers stopped without sending `LeaveGroup` must be described as `Empty` once
/// their sessions expire, as Kafka describes it, so that tools that need an empty group, such as
/// an offset reset, accept it. The broker must remove each member whose session has expired before
/// it describes the group, also when no member has sent a request since. The broker answers no
/// protocol for the group, as Kafka does: Kafka forgets the protocol when the group becomes
/// `Empty`, and answers a protocol only for a `Stable` group.
///
/// If the broker first reads the member's stored contact on this describe, the group stays
/// `Stable` for a full session from that read, even if the contact is old.
pub async fn group_whose_sessions_expired_is_described_as_empty(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let member_id = random::alphanumeric_string(15);

    let session_timeout =
        Duration::from_millis(u64::try_from(GroupDetail::default().session_timeout_ms)?);

    let detail = GroupDetail {
        members: [(
            member_id.clone(),
            GroupMember {
                join_response: JoinGroupResponseMember::default().member_id(member_id.clone()),
                last_contact: Some(SystemTime::now() - session_timeout - Duration::from_secs(1)),
                ..GroupMember::default()
            },
        )]
        .into(),
        generation_id: 1,
        state: GroupState::Formed {
            protocol_type: "consumer".into(),
            protocol_name: "range".into(),
            leader: member_id.clone(),
            assignments: [(member_id, Bytes::new())].into(),
        },
        ..GroupDetail::default()
    };

    _ = storage
        .update_group(&group_id, detail, None)
        .await
        .map_err(|err| Error::Message(format!("update_group: {err:?}")))?;

    let controller = Controller::with_storage(storage)?;
    let group_ids = [group_id];

    let groups = describe_with(&controller, &group_ids, false).await?;
    assert_eq!(1, groups.len());
    assert_eq!("Stable", groups[0].group_state);

    group::advance_past_session(session_timeout).await;

    for _ in 0..2 {
        let groups = describe_with(&controller, &group_ids, false).await?;
        assert_eq!(1, groups.len());
        assert_eq!("Empty", groups[0].group_state);
        assert_eq!("", groups[0].protocol_data);
        assert_eq!(Some(vec![]), groups[0].members);
    }

    Ok(())
}

/// A member of a test group, with the values that `DescribeGroups` reports for it.
struct TestMember {
    member_id: String,
    group_instance_id: Option<&'static str>,
    client_id: &'static str,
    client_host: &'static str,
    metadata: Bytes,
    assignment: Bytes,
}

impl TestMember {
    fn new(client_id: &'static str, client_host: &'static str) -> Self {
        Self {
            member_id: random::alphanumeric_string(15),
            group_instance_id: None,
            client_id,
            client_host,
            metadata: Bytes::from(format!("{client_id} subscription")),
            assignment: Bytes::from(format!("{client_id} assignment")),
        }
    }

    /// Returns the member as a static member, with the given group instance id.
    fn with_group_instance_id(self, group_instance_id: &'static str) -> Self {
        Self {
            group_instance_id: Some(group_instance_id),
            ..self
        }
    }

    /// Returns the stored member with the current wall-clock time as its last contact.
    fn stored(&self) -> (String, GroupMember) {
        (
            self.member_id.clone(),
            GroupMember {
                join_response: JoinGroupResponseMember::default()
                    .member_id(self.member_id.clone())
                    .group_instance_id(self.group_instance_id.map(Into::into))
                    .metadata(self.metadata.clone()),
                last_contact: Some(SystemTime::now()),
                client_id: self.client_id.into(),
                client_host: self.client_host.into(),
                session_timeout_ms: None,
            },
        )
    }

    async fn rejoin(
        &self,
        controller: &mut Controller<impl Storage + Clone>,
        group_id: &str,
        session_timeout_ms: i32,
    ) -> Result<JoinGroupResponse> {
        let protocols = [JoinGroupRequestProtocol::default()
            .name("range".into())
            .metadata(self.metadata.clone())];
        group::join_group(
            controller,
            Some(self.client_id),
            group_id,
            session_timeout_ms,
            Some(300_000),
            &self.member_id,
            self.group_instance_id,
            "consumer",
            Some(&protocols),
            None,
        )
        .await
    }

    /// Returns the member as `DescribeGroups` reports it in a `Stable` group.
    fn described(&self) -> DescribedGroupMember {
        DescribedGroupMember::default()
            .member_id(self.member_id.clone())
            .group_instance_id(self.group_instance_id.map(Into::into))
            .client_id(self.client_id.into())
            .client_host(self.client_host.into())
            .member_metadata(self.metadata.clone())
            .member_assignment(self.assignment.clone())
    }
}

pub async fn describe_groups_keeps_the_longer_session_when_the_shorter_one_expires(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let short = TestMember::new("short", "/192.0.2.1");
    let long = TestMember::new("long", "/192.0.2.2");
    // A regular rebalance waits for both known members even if storage takes longer
    // than the initial delay of an empty group.
    let detail = GroupDetail {
        members: [short.stored(), long.stored()].into(),
        generation_id: 1,
        rebalance_timeout_ms: Some(300_000),
        state: GroupState::Forming {
            protocol_type: Some("consumer".into()),
            protocol_name: Some("range".into()),
            leader: Some(short.member_id.clone()),
        },
        rebalance: Box::new(GroupRebalance {
            join_phase: Some(JoinPhase {
                deadline: SystemTime::now() + Duration::from_secs(300),
                joined: Default::default(),
                initial_delay: None,
            }),
            ..GroupRebalance::default()
        }),
        ..GroupDetail::default()
    };
    _ = storage
        .update_group(&group_id, detail, None)
        .await
        .map_err(|error| Error::Message(format!("update_group: {error:?}")))?;

    let mut controller = Controller::with_storage(storage.clone())?;
    let mut peer = controller.clone();
    let (leader, follower) = tokio::try_join!(
        short.rejoin(&mut controller, &group_id, 10_000),
        long.rejoin(&mut peer, &group_id, 45_000)
    )?;
    assert_eq!(ErrorCode::None, ErrorCode::try_from(leader.error_code)?);
    assert_eq!(ErrorCode::None, ErrorCode::try_from(follower.error_code)?);
    assert_eq!(2, leader.generation_id);
    assert_eq!(leader.generation_id, follower.generation_id);
    assert_eq!(short.member_id, leader.leader);

    let assignments = [&short, &long].map(|member| {
        SyncGroupRequestAssignment::default()
            .member_id(member.member_id.clone())
            .assignment(member.assignment.clone())
    });
    for (joined, assignments) in [(&leader, assignments.as_slice()), (&follower, &[][..])] {
        let sync = group::sync_group(
            &mut controller,
            &group_id,
            joined.generation_id,
            &joined.member_id,
            None,
            "consumer",
            "range",
            assignments,
        )
        .await?;
        assert_eq!(ErrorCode::None, ErrorCode::try_from(sync.error_code)?);
    }

    let (stored, _) = storage
        .group_with_version(&group_id)
        .await?
        .ok_or_else(|| Error::Message("the synced group is missing".into()))?;
    assert_eq!(
        Some(10_000),
        stored.members[&short.member_id].session_timeout_ms
    );
    assert_eq!(
        Some(45_000),
        stored.members[&long.member_id].session_timeout_ms
    );

    let group_ids = [group_id];
    let groups = describe_with(&controller, &group_ids, false).await?;
    assert_eq!(1, groups.len());
    assert_eq!("Stable", groups[0].group_state);
    assert_eq!(2, groups[0].members.as_deref().unwrap_or_default().len());

    group::advance_past_session(Duration::from_secs(10)).await;

    let groups = describe_with(&controller, &group_ids, false).await?;
    assert_eq!(1, groups.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
    let remaining = groups[0].members.as_deref().unwrap_or_default();
    assert_eq!(1, remaining.len());
    assert_eq!(long.member_id, remaining[0].member_id);
    Ok(())
}

/// The parts of a `DescribeGroups` answer that show who reads which partitions.
#[derive(Debug, PartialEq)]
struct GroupMembership {
    group_state: String,
    /// The protocol that the group selected. For a consumer group, the protocol is the partition
    /// assignor.
    protocol_data: String,
    members_by_id: BTreeMap<String, DescribedGroupMember>,
}

impl From<DescribedGroup> for GroupMembership {
    fn from(group: DescribedGroup) -> Self {
        Self {
            group_state: group.group_state,
            protocol_data: group.protocol_data,
            members_by_id: group
                .members
                .unwrap_or_default()
                .into_iter()
                .map(|member| (member.member_id.clone(), member))
                .collect(),
        }
    }
}

/// Stores `detail` as the group `group_id`, and returns the group's membership as the coordinator
/// describes it.
async fn store_and_describe(
    storage: impl Storage + Clone,
    group_id: &str,
    detail: GroupDetail,
) -> Result<GroupMembership> {
    _ = storage
        .update_group(group_id, detail, None)
        .await
        .map_err(|err| Error::Message(format!("update_group: {err:?}")))?;

    let mut groups = describe(storage, &[group_id.into()], false).await?;
    assert_eq!(1, groups.len());
    Ok(GroupMembership::from(groups.remove(0)))
}

/// Describing a running group must show who reads which partitions. The broker must answer
/// `DescribeGroups` for a `Stable` group with each member's group instance id, client id, host,
/// subscription and assignment, and the group's assignor.
pub async fn stable_group_reports_each_member_and_the_protocol(
    storage: impl Storage + Clone,
) -> Result<()> {
    let members = [
        TestMember::new("first-client", "/192.0.2.1"),
        TestMember::new("second-client", "/192.0.2.2").with_group_instance_id("second-instance"),
    ];

    let detail = GroupDetail {
        members: members.iter().map(TestMember::stored).collect(),
        generation_id: 1,
        state: GroupState::Formed {
            protocol_type: "consumer".into(),
            protocol_name: "range".into(),
            leader: members[0].member_id.clone(),
            assignments: members
                .iter()
                .map(|member| (member.member_id.clone(), member.assignment.clone()))
                .collect(),
        },
        ..GroupDetail::default()
    };

    assert_eq!(
        GroupMembership {
            group_state: "Stable".into(),
            protocol_data: "range".into(),
            members_by_id: members
                .iter()
                .map(|member| (member.member_id.clone(), member.described()))
                .collect(),
        },
        store_and_describe(storage, &random::alphanumeric_string(15), detail).await?
    );

    Ok(())
}

/// During a rebalance, a member's stored subscription can be for a protocol that the group has not
/// selected yet, and an admin client that decodes it with the wrong assignor shows a wrong
/// subscription. The broker must answer `DescribeGroups` for a rebalancing group with each
/// member's group instance id, client id and host, and with an empty subscription, assignment and
/// protocol, as Kafka does.
pub async fn rebalancing_group_reports_members_without_metadata(
    storage: impl Storage + Clone,
) -> Result<()> {
    let members = [
        TestMember::new("first-client", "/192.0.2.1"),
        TestMember::new("second-client", "/192.0.2.2").with_group_instance_id("second-instance"),
    ];

    let detail = GroupDetail {
        members: members.iter().map(TestMember::stored).collect(),
        generation_id: 1,
        state: GroupState::Forming {
            protocol_type: Some("consumer".into()),
            protocol_name: Some("range".into()),
            leader: Some(members[0].member_id.clone()),
        },
        rebalance: Box::new(GroupRebalance {
            pending_sync: Some(PendingSync {
                deadline: SystemTime::now() + Duration::from_secs(300),
                members: members
                    .iter()
                    .map(|member| member.member_id.clone())
                    .collect(),
            }),
            ..GroupRebalance::default()
        }),
        ..GroupDetail::default()
    };

    assert_eq!(
        GroupMembership {
            group_state: "CompletingRebalance".into(),
            protocol_data: "".into(),
            members_by_id: members
                .iter()
                .map(|member| {
                    let without_subscription_or_assignment = member
                        .described()
                        .member_metadata(Bytes::new())
                        .member_assignment(Bytes::new());
                    (member.member_id.clone(), without_subscription_or_assignment)
                })
                .collect(),
        },
        store_and_describe(storage, &random::alphanumeric_string(15), detail).await?
    );

    Ok(())
}

pub async fn simple(storage: impl Storage + Clone) -> Result<()> {
    let service = DescribeGroupsService {
        storage: storage.clone(),
    };

    let group_id = &random::alphanumeric_string(15)[..];

    let response = service
        .serve(RequestInput {
            request: DescribeGroupsRequest::default()
                .groups(Some([group_id.into()].into()))
                .include_authorized_operations(Some(false)),
            extensions: Extensions::default(),
        })
        .await?;

    let groups = response.groups.unwrap_or_default();
    assert_eq!(1, groups.len());

    assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
    assert_eq!(group_id, groups[0].group_id.as_str());
    assert_matches!(groups[0].group_state.as_str(), "Empty" | "Dead");

    Ok(())
}

const REBALANCE_TIMEOUT: Duration = Duration::from_secs(60);

fn forming_state(leader: &str) -> GroupState {
    GroupState::Forming {
        protocol_type: Some("consumer".into()),
        protocol_name: Some("range".into()),
        leader: Some(leader.into()),
    }
}

fn detail(state: GroupState, member_ids: &[&str], rebalance: GroupRebalance) -> GroupDetail {
    GroupDetail {
        session_timeout_ms: 120_000,
        rebalance_timeout_ms: Some(60_000),
        members: member_ids
            .iter()
            .map(|id| {
                let mut member = TestMember::new("client", "/192.0.2.1");
                member.member_id = (*id).to_owned();
                member.stored()
            })
            .collect(),
        generation_id: 1,
        state,
        rebalance: Box::new(rebalance),
        ..GroupDetail::default()
    }
}

fn join_phase(deadline: SystemTime) -> Option<JoinPhase> {
    Some(JoinPhase {
        deadline,
        joined: BTreeSet::from(["leader".to_owned()]),
        initial_delay: None,
    })
}

async fn store(
    storage: &impl Storage,
    group_id: &str,
    mut group: GroupDetail,
    last_contact: SystemTime,
) -> Result<()> {
    for member in group.members.values_mut() {
        member.last_contact = Some(last_contact);
    }
    _ = storage
        .update_group(group_id, group, None)
        .await
        .map_err(|err| Error::Message(format!("update_group: {err:?}")))?;
    Ok(())
}

async fn assert_membership(
    controller: &Controller<impl Storage + Clone>,
    group_id: &str,
    state: &str,
    member_ids: &[&str],
) -> Result<()> {
    let mut groups = describe_with(controller, &[group_id.to_owned()], false).await?;
    assert_eq!(1, groups.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(groups[0].error_code)?);
    let membership = GroupMembership::from(groups.remove(0));
    assert_eq!(state, membership.group_state);
    assert_eq!(
        member_ids,
        membership
            .members_by_id
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
    );
    Ok(())
}
/// A restarted broker gives the join phase a full rebalance timeout even if the stored
/// timestamp is already an hour in the past.
pub async fn a_restarted_coordinator_gives_the_join_phase_a_whole_rebalance_timeout(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let now = SystemTime::now();
    let an_hour_ago = now - Duration::from_secs(3_600);

    store(
        &storage,
        &group_id,
        detail(
            forming_state("leader"),
            &["leader", "absent"],
            GroupRebalance {
                join_phase: join_phase(an_hour_ago),
                ..GroupRebalance::default()
            },
        ),
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    assert_membership(
        &controller,
        &group_id,
        "PreparingRebalance",
        &["absent", "leader"],
    )
    .await?;

    group::advance_clock(Duration::from_secs(30)).await;
    assert_membership(
        &controller,
        &group_id,
        "PreparingRebalance",
        &["absent", "leader"],
    )
    .await?;

    group::advance_clock(Duration::from_secs(31)).await;
    assert_membership(&controller, &group_id, "CompletingRebalance", &["leader"]).await?;

    Ok(())
}

pub async fn a_restarted_coordinator_gives_the_initial_delay_its_whole_length(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let now = SystemTime::now();

    store(
        &storage,
        &group_id,
        GroupDetail {
            generation_id: 0,
            ..detail(
                forming_state("leader"),
                &["leader"],
                GroupRebalance {
                    join_phase: Some(JoinPhase {
                        deadline: now - Duration::from_secs(3_600),
                        joined: BTreeSet::from(["leader".to_owned()]),
                        initial_delay: Some(InitialDelay {
                            delay_ms: 3_000,
                            remaining_ms: 0,
                            new_member_added: false,
                        }),
                    }),
                    ..GroupRebalance::default()
                },
            )
        },
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    assert_membership(&controller, &group_id, "PreparingRebalance", &["leader"]).await?;

    group::advance_clock(Duration::from_secs(1)).await;
    assert_membership(&controller, &group_id, "PreparingRebalance", &["leader"]).await?;

    group::advance_clock(Duration::from_secs(3)).await;
    assert_membership(&controller, &group_id, "CompletingRebalance", &["leader"]).await?;

    Ok(())
}

pub async fn a_restarted_coordinator_gives_the_sync_wait_a_whole_rebalance_timeout(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let now = SystemTime::now();

    store(
        &storage,
        &group_id,
        detail(
            forming_state("leader"),
            &["leader", "follower"],
            GroupRebalance {
                pending_sync: Some(PendingSync {
                    deadline: now - Duration::from_secs(3_600),
                    members: BTreeSet::from(["leader".to_owned()]),
                }),
                ..GroupRebalance::default()
            },
        ),
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    assert_membership(
        &controller,
        &group_id,
        "CompletingRebalance",
        &["follower", "leader"],
    )
    .await?;

    group::advance_clock(Duration::from_secs(30)).await;
    assert_membership(
        &controller,
        &group_id,
        "CompletingRebalance",
        &["follower", "leader"],
    )
    .await?;

    group::advance_clock(Duration::from_secs(31)).await;
    assert_membership(&controller, &group_id, "PreparingRebalance", &["follower"]).await?;

    Ok(())
}

/// A restarted coordinator gives a legacy group a full join timeout from the first read,
/// even when it derives the phase timestamp from an old contact.
pub async fn a_group_stored_without_rebalance_state_gets_a_whole_rebalance_timeout(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let an_hour_ago = SystemTime::now() - Duration::from_secs(3_600);

    store(
        &storage,
        &group_id,
        detail(
            forming_state("leader"),
            &["leader", "follower"],
            GroupRebalance::default(),
        ),
        an_hour_ago,
    )
    .await?;

    let controller = Controller::with_storage(storage)?;
    assert_membership(
        &controller,
        &group_id,
        "PreparingRebalance",
        &["follower", "leader"],
    )
    .await?;

    group::advance_clock(Duration::from_secs(30)).await;
    assert_membership(
        &controller,
        &group_id,
        "PreparingRebalance",
        &["follower", "leader"],
    )
    .await?;

    // Both members missed the join phase, so the group loses both dynamic members.
    group::advance_clock(Duration::from_secs(31)).await;
    assert_membership(&controller, &group_id, "Empty", &[]).await?;

    Ok(())
}

/// Sends a heartbeat for `member_id` at generation 1, and returns its error code.
async fn heartbeat<O>(
    controller: &Controller<O>,
    group_id: &str,
    member_id: &str,
) -> Result<ErrorCode>
where
    O: Storage + Clone,
{
    let Body::HeartbeatResponse(heartbeat) =
        controller.heartbeat(group_id, 1, member_id, None).await?
    else {
        return Err(Error::Message(String::from("not a Heartbeat response")));
    };

    ErrorCode::try_from(heartbeat.error_code).map_err(Into::into)
}

/// Returns the pending member ids that storage holds for the group.
async fn stored_pending_member_ids(storage: &impl Storage, group_id: &str) -> Result<Vec<String>> {
    let (detail, _) = storage
        .group_with_version(group_id)
        .await?
        .ok_or_else(|| Error::Message(String::from("the group isn't stored")))?;

    Ok(detail.rebalance.pending_members.into_keys().collect())
}

/// A restarted coordinator drops the expired id and caps the other wait at its maximum
/// session timeout. Each heartbeat stores the remaining ids.
pub async fn a_restarted_coordinator_times_a_pending_member_id_by_the_time_left(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let now = SystemTime::now();

    store(
        &storage,
        &group_id,
        GroupDetail {
            session_timeout_ms: 1_800_000,
            ..detail(
                GroupState::Formed {
                    protocol_type: "consumer".into(),
                    protocol_name: "range".into(),
                    leader: "leader".into(),
                    assignments: BTreeMap::new(),
                },
                &["leader"],
                GroupRebalance {
                    pending_members: BTreeMap::from([
                        ("past".to_owned(), now - Duration::from_secs(3_600)),
                        ("capped".to_owned(), now + Duration::from_secs(7_200)),
                    ]),
                    ..GroupRebalance::default()
                },
            )
        },
        now,
    )
    .await?;

    let controller = Controller::with_storage(storage.clone())?;
    assert_eq!(
        ErrorCode::None,
        heartbeat(&controller, &group_id, "leader").await?
    );
    assert_eq!(
        vec!["capped".to_owned()],
        stored_pending_member_ids(&storage, &group_id).await?
    );

    group::advance_clock(Duration::from_secs(900)).await;
    assert_eq!(
        ErrorCode::None,
        heartbeat(&controller, &group_id, "leader").await?
    );
    assert_eq!(
        vec!["capped".to_owned()],
        stored_pending_member_ids(&storage, &group_id).await?
    );

    group::advance_clock(Duration::from_secs(901)).await;
    assert_eq!(
        ErrorCode::None,
        heartbeat(&controller, &group_id, "leader").await?
    );
    assert!(
        stored_pending_member_ids(&storage, &group_id)
            .await?
            .is_empty()
    );

    Ok(())
}

/// Two coordinators share one storage, and each times the join phase from its own first read. A
/// coordinator that first reads a phase late can hold it up to a whole rebalance timeout longer.
pub async fn two_coordinators_each_time_the_join_phase_from_their_own_first_read(
    storage: impl Storage + Clone,
) -> Result<()> {
    let group_id = random::alphanumeric_string(15);
    let now = SystemTime::now();

    store(
        &storage,
        &group_id,
        detail(
            forming_state("leader"),
            &["leader", "absent"],
            GroupRebalance {
                join_phase: join_phase(now + REBALANCE_TIMEOUT),
                ..GroupRebalance::default()
            },
        ),
        now,
    )
    .await?;

    let a = Controller::with_storage(storage.clone())?;
    let b = Controller::with_storage(storage)?;

    assert_membership(&a, &group_id, "PreparingRebalance", &["absent", "leader"]).await?;

    group::advance_clock(Duration::from_secs(30)).await;
    assert_membership(&b, &group_id, "PreparingRebalance", &["absent", "leader"]).await?;

    group::advance_clock(Duration::from_secs(30)).await;
    assert_membership(&a, &group_id, "CompletingRebalance", &["leader"]).await?;
    assert_membership(&b, &group_id, "PreparingRebalance", &["absent", "leader"]).await?;

    group::advance_clock(Duration::from_secs(30)).await;
    assert_membership(&b, &group_id, "CompletingRebalance", &["leader"]).await?;

    Ok(())
}
