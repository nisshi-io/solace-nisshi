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

use std::collections::{BTreeMap, BTreeSet};

use bytes::Buf as _;
use tracing::{info, instrument};

use crate::{
    Error, MetadataResponse, consumer::ConsumerAssignor,
    join_group_response::JoinGroupResponseMember, sync_group_request::SyncGroupRequestAssignment,
};

use super::{
    Topition,
    sticky_assignment::{DEFAULT_GENERATION, StickyAssignment, StickyGroup, StickyMember},
};

/// Kafka's `cooperative-sticky` assignor: the sticky assignment, without each partition that
/// moves from one member to another.
///
/// A member keeps its partitions while it rejoins. So a partition that moves stays unassigned
/// in this rebalance, and its owner revokes it. Its owner then rejoins, and the next rebalance
/// assigns the partition.
///
/// This is Kafka's [`CooperativeStickyAssignor`].
///
/// [`CooperativeStickyAssignor`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java
#[derive(Clone, Default, Eq, Hash, Debug, Ord, PartialEq, PartialOrd)]
pub struct CooperativeStickyAssignor;

impl ConsumerAssignor for CooperativeStickyAssignor {
    #[instrument(skip(members, metadata))]
    fn assign(
        &self,
        members: &[JoinGroupResponseMember],
        metadata: &MetadataResponse,
    ) -> Result<Vec<SyncGroupRequestAssignment>, Error> {
        let group = StickyGroup::new(members, metadata, |subscription| {
            let owned = subscription.owned_partitions.clone().unwrap_or_default();

            // A subscription of version 2 or later carries the generation. An older one
            // carries it in the user data, as a 32-bit integer, and Kafka reads unreadable user
            // data as the default generation.
            let generation = subscription
                .generation_id
                .filter(|generation| *generation >= 0)
                .or_else(|| {
                    subscription.user_data.as_ref().map(|user_data| {
                        if user_data.remaining() >= 4 {
                            user_data.clone().get_i32()
                        } else {
                            DEFAULT_GENERATION
                        }
                    })
                });

            (owned, generation)
        })?;

        let StickyAssignment {
            mut assignment,
            transferring,
        } = StickyAssignment::build(&group)?;

        let transferring =
            transferring.unwrap_or_else(|| partitions_changing_owner(&group.members, &assignment));

        let mut withheld = BTreeMap::<String, BTreeSet<Topition>>::new();
        for (partition, member_id) in transferring {
            _ = withheld.entry(member_id).or_default().insert(partition);
        }

        for (new_owner, partitions) in withheld {
            info!(
                new_owner,
                count = partitions.len(),
                ?partitions,
                "these partitions stay unassigned until their owners revoke them and rejoin"
            );
            if let Some(assigned) = assignment.get_mut(&new_owner) {
                assigned.retain(|partition| !partitions.contains(partition));
            }
        }

        super::log_assignment("cooperative-sticky", &assignment);
        super::sync_group_assignments(assignment)
    }
}

/// Returns each partition that `assignment` gives to a member that did not own it, while
/// another member owned it, with the member that it goes to.
///
/// This is Kafka's [`computePartitionsTransferringOwnership`].
///
/// [`computePartitionsTransferringOwnership`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java#L131-L155
fn partitions_changing_owner(
    members: &BTreeMap<String, StickyMember>,
    assignment: &BTreeMap<String, Vec<Topition>>,
) -> BTreeMap<Topition, String> {
    let mut added = BTreeMap::new();
    let mut revoked = BTreeSet::new();

    for (member_id, assigned) in assignment {
        let owned = members
            .get(member_id)
            .map(|member| member.owned.iter().collect::<BTreeSet<_>>())
            .unwrap_or_default();
        let assigned_set = assigned.iter().collect::<BTreeSet<_>>();

        for partition in assigned
            .iter()
            .filter(|partition| !owned.contains(partition))
        {
            _ = added.insert(partition.clone(), member_id.clone());
        }

        revoked.extend(
            owned
                .into_iter()
                .filter(|partition| !assigned_set.contains(partition))
                .cloned(),
        );
    }

    added.retain(|partition, _| revoked.contains(partition));
    added
}
