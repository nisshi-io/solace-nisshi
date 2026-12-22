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

//! Session expiry and renewal when a new member joins a stable group.

use std::time::{Duration, SystemTime};

use bytes::Bytes;
use nisshi_broker::{
    Error, Result,
    coordinator::group::administrator::{Controller, Wrapper},
};
use nisshi_sans_io::{
    ErrorCode, JoinGroupResponse, join_group_request::JoinGroupRequestProtocol,
    join_group_response::JoinGroupResponseMember,
};
use nisshi_storage::{GroupDetail, GroupMember, GroupState, Storage};
use tokio::time::{sleep, timeout};

use crate::{
    group::{self, CLIENT_ID, PROTOCOL_TYPE, RANGE},
    random,
};

const SESSION_TIMEOUT_MS: i32 = 45_000;
const REBALANCE_TIMEOUT_MS: i32 = 60_000;

/// Stores a stable group led by the first member and returns its id.
async fn store_group(storage: &impl Storage, contacts: [(&str, SystemTime); 2]) -> Result<String> {
    let group_id = random::alphanumeric_string(15);
    let detail = GroupDetail {
        session_timeout_ms: SESSION_TIMEOUT_MS,
        rebalance_timeout_ms: Some(REBALANCE_TIMEOUT_MS),
        generation_id: 1,
        state: GroupState::Formed {
            protocol_type: PROTOCOL_TYPE.to_owned(),
            protocol_name: RANGE.to_owned(),
            leader: contacts[0].0.to_owned(),
            assignments: Default::default(),
        },
        members: contacts
            .into_iter()
            .map(|(member_id, contact)| {
                let member = GroupMember {
                    join_response: JoinGroupResponseMember::default()
                        .member_id(member_id.to_owned())
                        .metadata(Bytes::from_static(b"m")),
                    last_contact: Some(contact),
                    ..GroupMember::default()
                };
                (member_id.to_owned(), member)
            })
            .collect(),
        ..GroupDetail::default()
    };

    _ = storage
        .update_group(&group_id, detail, None)
        .await
        .map_err(|error| Error::Message(format!("store the group: {error:?}")))?;
    Ok(group_id)
}

async fn stored_group(storage: &impl Storage, group_id: &str) -> Result<Wrapper> {
    let (detail, _) = storage
        .group_with_version(group_id)
        .await?
        .ok_or_else(|| Error::Message(format!("{group_id} isn't stored")))?;
    Ok(Wrapper::from_group_detail(detail))
}

async fn join<G>(
    controller: &mut Controller<G>,
    group_id: &str,
    member_id: &str,
) -> Result<JoinGroupResponse>
where
    G: Storage + Clone,
{
    let protocols = [JoinGroupRequestProtocol::default()
        .name(RANGE.into())
        .metadata(Bytes::from_static(b"m"))];

    group::join_group(
        controller,
        Some(CLIENT_ID),
        group_id,
        SESSION_TIMEOUT_MS,
        Some(REBALANCE_TIMEOUT_MS),
        member_id,
        None,
        PROTOCOL_TYPE,
        Some(&protocols),
        None,
    )
    .await
}

async fn request_member_id<G>(controller: &mut Controller<G>, group_id: &str) -> Result<String>
where
    G: Storage + Clone,
{
    let response = join(controller, group_id, "").await?;
    assert_eq!(
        ErrorCode::MemberIdRequired,
        ErrorCode::try_from(response.error_code)?
    );
    Ok(response.member_id)
}

pub async fn join_through_the_controller_removes_a_member_whose_session_has_lapsed<G>(
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let mut controller = Controller::with_storage(storage.clone())?;
    let now = SystemTime::now();
    let group_id = store_group(
        &storage,
        [("leader", now), ("lapsed", now - Duration::from_secs(60))],
    )
    .await?;

    // The coordinator settles the group before it issues a member id.
    _ = request_member_id(&mut controller, &group_id).await?;
    let stored = stored_group(&storage, &group_id).await?;
    assert_eq!(vec!["leader".to_owned()], stored.member_ids());
    Ok(())
}

async fn wait_until_parked(
    storage: &impl Storage,
    group_id: &str,
    member_id: &str,
) -> Result<Wrapper> {
    timeout(Duration::from_secs(10), async {
        loop {
            let group = stored_group(storage, group_id).await?;
            if group.is_parked(member_id) {
                return Ok(group);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .map_err(|_| Error::Message(format!("{member_id} didn't park")))?
}

/// [Kafka] renews both sessions even when the heartbeat tells the member to rejoin.
/// If a live member gets `UNKNOWN_MEMBER_ID`, it loses its partitions before its
/// rebalance listener can commit.
///
/// [Kafka]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java#L5380-L5385
pub async fn live_members_stay_while_a_third_member_waits_to_join<G>(storage: G) -> Result<()>
where
    G: Storage + Clone,
{
    let mut controller = Controller::with_storage(storage.clone())?;
    let contact = SystemTime::now() - Duration::from_secs(3);
    let group_id = store_group(&storage, [("m1", contact), ("m2", contact)]).await?;
    let m3 = request_member_id(&mut controller, &group_id).await?;

    let held = {
        let mut controller = controller.clone();
        let group_id = group_id.clone();
        let m3 = m3.clone();
        tokio::spawn(async move { join(&mut controller, &group_id, &m3).await })
    };
    let parked = wait_until_parked(&storage, &group_id, &m3).await?;
    assert_eq!(vec!["m1".to_owned(), "m2".to_owned()], parked.waiting_for());

    for member_id in ["m1", "m2"] {
        let heartbeat = group::heartbeat(
            &mut controller,
            &group_id,
            parked.generation_id(),
            member_id,
            None,
        )
        .await?;
        assert_eq!(
            ErrorCode::RebalanceInProgress,
            ErrorCode::try_from(heartbeat.error_code)?,
            "{member_id}"
        );
    }

    let stored = stored_group(&storage, &group_id).await?;
    for member_id in ["m1", "m2"] {
        assert!(
            stored
                .last_contact(member_id)
                .is_some_and(|last| last > contact),
            "{member_id}'s heartbeat did not renew its session"
        );
    }

    let mut members = vec!["m1".to_owned(), "m2".to_owned(), m3.clone()];
    members.sort();
    assert_eq!(members, stored.member_ids());
    assert!(stored.is_parked(&m3));
    assert!(!held.is_finished());

    held.abort();
    Ok(())
}
