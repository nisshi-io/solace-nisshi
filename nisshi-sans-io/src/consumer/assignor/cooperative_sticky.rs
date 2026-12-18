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

use bytes::{Buf as _, Bytes};
use tracing::{info, instrument};

use crate::{
    Error, MetadataResponse,
    consumer::{ConsumerAssignor, RebalanceProtocol, TopicPartition},
    join_group_response::JoinGroupResponseMember,
    sync_group_request::SyncGroupRequestAssignment,
};

use super::{
    Topition,
    sticky_assignment::{DEFAULT_GENERATION, StickyAssignment, StickyGroup},
};

/// Kafka's `cooperative-sticky` assignor: the sticky assignment, without each partition that
/// moves from one member to another.
///
/// A member keeps its partitions while it rejoins. So a partition that moves stays unassigned
/// in this rebalance, and its owner revokes it. Its owner then rejoins, and the next rebalance
/// assigns the partition.
///
/// This is Kafka's [`CooperativeStickyAssignor`], except that it withholds a partition from
/// every member but its only latest claimant (see `latest_claimants`).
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

        let StickyAssignment { mut assignment } = StickyAssignment::build(&group)?;

        let claimants = latest_claimants(&group);
        let mut withheld = BTreeMap::<String, BTreeSet<Topition>>::new();
        for (member_id, partitions) in &assignment {
            for partition in partitions {
                if !may_take_at_once(claimants.get(partition), member_id) {
                    _ = withheld
                        .entry(member_id.clone())
                        .or_default()
                        .insert(partition.clone());
                }
            }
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

    fn rebalance_protocols(&self) -> &'static [RebalanceProtocol] {
        &[RebalanceProtocol::Cooperative, RebalanceProtocol::Eager]
    }

    /// Returns the generation of the last assignment as a big-endian `i32`, as Kafka's
    /// [`subscriptionUserData`] does, also before the first assignment.
    ///
    /// A subscription of version 2 or later also carries the generation in a field of its own.
    /// Kafka still sends it in the user data, for a leader that reads an older version.
    ///
    /// [`subscriptionUserData`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java#L76-L85
    fn subscription_user_data(
        &self,
        last_assignment: Option<&[TopicPartition]>,
        generation: i32,
    ) -> Result<Option<Bytes>, Error> {
        _ = last_assignment;
        Ok(Some(Bytes::copy_from_slice(&generation.to_be_bytes())))
    }
}

/// Returns whether `member_id` may take a partition at once: when no member claims it, or when
/// `member_id` is its only latest claimant. Otherwise the partition waits until each claimant
/// has given it up.
fn may_take_at_once(claimants: Option<&BTreeSet<&str>>, member_id: &str) -> bool {
    claimants.is_none_or(|claimants| claimants.len() == 1 && claimants.contains(member_id))
}

/// Returns the latest claimants of each claimed partition: the members that claim it in the
/// highest generation that any member claims it in, by the generation of each member's own
/// claim.
///
/// The sticky assignment resolves conflicting claims as Kafka does
/// (`OwnedPartitions::new`), comparing one member's generation with the other member's
/// subscription generation, to decide who keeps a partition. That choice only shapes the
/// assignment. Whether a partition may move at once depends on who still holds it, and each
/// member's own claim says that, so this reads the claims again.
///
/// Kafka withholds a partition from every claimant of a tie in the assignment for equal
/// subscriptions. In the general assignment its [`computePartitionsTransferringOwnership`]
/// counts any member's claim, also one in an earlier generation than another member's, so a
/// former owner can get a partition before its current owner gives it up, and a claimant of a
/// tie gets the partition at once. Both of Kafka's assignments withhold it from a member that
/// never claimed it.
///
/// franz-go ([`AdjustCooperative`]) ignores a claim in an earlier generation, as this assignor
/// does, but lets a claimant of a tie keep a partition that the plan gives it. This assignor
/// withholds a tie from every claimant in both assignments, because the claimants' positions
/// may disagree. Once both have given the partition up, its next owner resumes from the
/// group's committed offset if there is one. Otherwise, as in Kafka's [`SubscriptionState`],
/// it starts where `auto.offset.reset` puts it, or fails when that is `none`.
///
/// [`computePartitionsTransferringOwnership`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java#L131-L155
/// [`SubscriptionState`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/SubscriptionState.java#L787-L800
/// [`AdjustCooperative`]: https://github.com/twmb/franz-go/blob/v1.22.2/pkg/kgo/group_balancer.go#L1195-L1242
fn latest_claimants(group: &StickyGroup) -> BTreeMap<&Topition, BTreeSet<&str>> {
    let mut claimants = BTreeMap::<&Topition, (i32, BTreeSet<&str>)>::new();

    for (member_id, member) in &group.members {
        let generation = member.generation.unwrap_or(DEFAULT_GENERATION);
        for partition in &member.owned {
            let (latest, members) = claimants
                .entry(partition)
                .or_insert_with(|| (generation, BTreeSet::new()));
            if generation > *latest {
                *latest = generation;
                members.clear();
            }
            if generation == *latest {
                _ = members.insert(member_id.as_str());
            }
        }
    }

    claimants
        .into_iter()
        .map(|(partition, (_, members))| (partition, members))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_data_is_the_generation_in_big_endian() -> Result<(), Error> {
        assert_eq!(
            Some(Bytes::from_static(&[0, 0, 1, 2])),
            CooperativeStickyAssignor.subscription_user_data(Some(&[]), 258)?
        );
        Ok(())
    }

    #[test]
    fn user_data_before_the_first_assignment_is_the_default_generation() -> Result<(), Error> {
        assert_eq!(
            Some(Bytes::copy_from_slice(&DEFAULT_GENERATION.to_be_bytes())),
            CooperativeStickyAssignor.subscription_user_data(None, DEFAULT_GENERATION)?
        );
        Ok(())
    }

    #[test]
    fn supports_cooperative_before_eager() {
        assert_eq!(
            &[RebalanceProtocol::Cooperative, RebalanceProtocol::Eager],
            CooperativeStickyAssignor.rebalance_protocols()
        );
    }
}
