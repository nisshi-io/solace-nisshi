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

//! The assignment that Kafka's `sticky` and `cooperative-sticky` assignors share: a balanced
//! assignment that keeps as many partitions as it can with the members that own them.
//!
//! This is a port of Kafka's [`AbstractStickyAssignor`], without its rack-aware steps. Nisshi's
//! consumer does not send a rack, and a member without a rack takes no part in those steps.
//!
//! Where Kafka iterates a `HashMap`, this port iterates in member id or partition order. The
//! two can break a tie differently, and then give a different assignment of the same balance.
//!
//! [`AbstractStickyAssignor`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java

use std::collections::{BTreeMap, BTreeSet};

use tracing::{debug, error, info, warn};

use crate::{
    Error, MetadataResponse,
    consumer::{ConsumerProtocolSubscription, MemberMetadata, TopicPartition},
    join_group_response::JoinGroupResponseMember,
};

use super::Topition;

/// The generation of a member that does not know its generation.
pub(super) const DEFAULT_GENERATION: i32 = -1;

/// What the sticky assignment reads from one member's subscription.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct StickyMember {
    /// The topics that the member subscribes to.
    pub(super) topics: Vec<String>,

    /// The partitions that the member owned in `generation`, as the assignor's member data
    /// gives them, without the partitions that do not exist.
    pub(super) owned: Vec<Topition>,

    /// The generation in which the member owned `owned`.
    pub(super) generation: Option<i32>,

    /// The generation field of the member's subscription.
    ///
    /// Kafka reads this field, not `generation`, for the earlier claimant when two members
    /// claim the same partition. For the eager `sticky` assignor, `generation` comes from the
    /// user data instead.
    pub(super) subscription_generation: Option<i32>,
}

/// A group as the sticky assignment reads it: the partition count of each subscribed topic,
/// and what it reads from each member, keyed by member id.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct StickyGroup {
    pub(super) partitions_per_topic: BTreeMap<String, i32>,
    pub(super) members: BTreeMap<String, StickyMember>,
}

impl StickyGroup {
    /// Returns the group of `members`, with the partition counts of `metadata`.
    ///
    /// `member_data` returns the owned partitions and their generation from a subscription.
    /// Each sticky assignor carries them in a different place.
    ///
    /// Each member keeps only the owned partitions that exist in `metadata`, each one once.
    /// Kafka keeps a partition of a subscribed topic whatever its index, and a member that
    /// claims one partition twice loses it, as if two members claimed it. A Kafka consumer
    /// never sends either. This assignment drops them before it expands the claims, because a
    /// member chooses how many claims it sends, and the leader would otherwise allocate and
    /// compare each one.
    pub(super) fn new(
        members: &[JoinGroupResponseMember],
        metadata: &MetadataResponse,
        member_data: impl Fn(&ConsumerProtocolSubscription) -> (Vec<TopicPartition>, Option<i32>),
    ) -> Result<Self, Error> {
        let subscriptions = members
            .iter()
            .map(|member| {
                MemberMetadata::try_from(member.metadata.clone())
                    .map(|metadata| (member.member_id.clone(), metadata.subscription))
            })
            .collect::<Result<Vec<_>, _>>()?;

        let partitions_per_topic = super::partitions_per_topic(
            metadata,
            subscriptions
                .iter()
                .flat_map(|(_, subscription)| subscription.topics.iter()),
        );

        let members = subscriptions
            .into_iter()
            .map(|(member_id, subscription)| {
                let (claimed, generation) = member_data(&subscription);
                let member = StickyMember {
                    owned: existing_partitions(&partitions_per_topic, claimed),
                    generation,
                    subscription_generation: subscription
                        .generation_id
                        .filter(|generation| *generation >= 0),
                    topics: subscription.topics,
                };
                (member_id, member)
            })
            .collect();

        Ok(Self {
            partitions_per_topic,
            members,
        })
    }
}

/// Returns each partition of `claimed` that exists in `partitions_per_topic`, once, in the
/// order of `claimed`.
fn existing_partitions(
    partitions_per_topic: &BTreeMap<String, i32>,
    claimed: Vec<TopicPartition>,
) -> Vec<Topition> {
    let mut seen = BTreeSet::new();
    let mut owned = Vec::new();

    for topic in claimed {
        let Some(count) = partitions_per_topic.get(&topic.topic) else {
            continue;
        };

        for partition in topic.partitions {
            if (0..*count).contains(&partition) && seen.insert((topic.topic.clone(), partition)) {
                owned.push(Topition {
                    topic: topic.topic.clone(),
                    partition,
                });
            }
        }
    }

    owned
}

/// The result of a sticky assignment.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) struct StickyAssignment {
    /// The partitions of each member.
    pub(super) assignment: BTreeMap<String, Vec<Topition>>,

    /// Each partition that the assignment moves away from a member that owns it, with the
    /// member that it moves to.
    ///
    /// The assignment for a group with equal subscriptions records these moves as it makes
    /// them. The general assignment does not, and leaves this `None`.
    pub(super) transferring: Option<BTreeMap<Topition, String>>,
}

impl StickyAssignment {
    /// Assigns the partitions of the group's subscribed topics to its members.
    pub(super) fn build(group: &StickyGroup) -> Result<Self, Error> {
        let partitions_per_topic = &group.partitions_per_topic;
        let members = &group.members;
        let claims = OwnedPartitions::new(partitions_per_topic, members);

        if claims.all_subscriptions_equal {
            debug!("all members subscribe to the same topics");
            ConstrainedAssignment::new(partitions_per_topic, claims).build()
        } else {
            debug!("members subscribe to different topics");
            GeneralAssignment::new(partitions_per_topic, members, claims).build()
        }
    }
}

/// Returns each partition of `topics`, in their order.
fn topic_partitions<'a>(
    partitions_per_topic: &'a BTreeMap<String, i32>,
    topics: impl IntoIterator<Item = &'a String>,
) -> Vec<Topition> {
    topics
        .into_iter()
        .flat_map(|topic| {
            (0..partitions_per_topic.get(topic).copied().unwrap_or_default()).map(|partition| {
                Topition {
                    topic: topic.clone(),
                    partition,
                }
            })
        })
        .collect()
}

/// The partitions that each member may keep, after the assignor settles conflicting claims.
///
/// This is Kafka's [`allSubscriptionsEqual`].
///
/// [`allSubscriptionsEqual`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L132-L210
#[derive(Clone, Debug, Default)]
struct OwnedPartitions {
    /// Whether each member subscribes to the same topics as the first member that subscribes
    /// to any topic.
    all_subscriptions_equal: bool,

    /// The partitions of a subscribed topic that each member owned, without the partitions
    /// that another member claimed in a later generation or in the same generation.
    by_member: BTreeMap<String, Vec<Topition>>,

    /// The partitions that two members claimed in the same generation. Neither keeps them.
    claimed_by_many: BTreeSet<Topition>,

    /// The highest generation of any member.
    max_generation: i32,
}

impl OwnedPartitions {
    fn new(
        partitions_per_topic: &BTreeMap<String, i32>,
        members: &BTreeMap<String, StickyMember>,
    ) -> Self {
        let mut claims = Self {
            all_subscriptions_equal: true,
            max_generation: DEFAULT_GENERATION,
            ..Self::default()
        };

        let mut subscribed_topics = BTreeSet::new();
        let mut owner_of = BTreeMap::<Topition, String>::new();

        for (member_id, member) in members {
            let topics = member.topics.iter().cloned().collect::<BTreeSet<_>>();
            if subscribed_topics.is_empty() {
                subscribed_topics = topics;
            } else if topics != subscribed_topics {
                claims.all_subscriptions_equal = false;
            }

            let generation = member.generation.unwrap_or(DEFAULT_GENERATION);
            claims.max_generation = claims.max_generation.max(generation);

            _ = claims.by_member.insert(member_id.clone(), Vec::new());

            for partition in member
                .owned
                .iter()
                .filter(|partition| partitions_per_topic.contains_key(&partition.topic))
            {
                let Some(other_id) = owner_of.get(partition).cloned() else {
                    claims.add(member_id, partition);
                    _ = owner_of.insert(partition.clone(), member_id.clone());
                    continue;
                };

                let other_generation = members
                    .get(&other_id)
                    .and_then(|other| other.subscription_generation)
                    .unwrap_or(DEFAULT_GENERATION);

                if generation == other_generation {
                    error!(
                        member_id,
                        other_id,
                        ?partition,
                        generation,
                        "two members claim one partition in the same generation"
                    );
                    _ = claims.claimed_by_many.insert(partition.clone());
                    claims.remove(&other_id, partition);
                    _ = owner_of.insert(partition.clone(), member_id.clone());
                } else if generation > other_generation {
                    warn!(
                        member_id,
                        other_id,
                        ?partition,
                        generation,
                        other_generation
                    );
                    claims.add(member_id, partition);
                    claims.remove(&other_id, partition);
                    _ = owner_of.insert(partition.clone(), member_id.clone());
                } else {
                    warn!(
                        member_id,
                        other_id,
                        ?partition,
                        generation,
                        other_generation
                    );
                }
            }
        }

        claims
    }

    fn add(&mut self, member_id: &str, partition: &Topition) {
        if let Some(owned) = self.by_member.get_mut(member_id) {
            owned.push(partition.clone());
        }
    }

    fn remove(&mut self, member_id: &str, partition: &Topition) {
        if let Some(owned) = self.by_member.get_mut(member_id) {
            owned.retain(|owned| owned != partition);
        }
    }
}

/// The assignment for a group whose members all subscribe to the same topics.
///
/// This is Kafka's [`ConstrainedAssignmentBuilder`]. Each member keeps its owned partitions up to
/// its quota, and then each member below its quota takes unassigned partitions in turn.
///
/// [`ConstrainedAssignmentBuilder`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L585-L920
struct ConstrainedAssignment<'a> {
    partitions_per_topic: &'a BTreeMap<String, i32>,
    claims: OwnedPartitions,

    /// Each owned partition that its owner does not keep, with that owner.
    maybe_revoked: BTreeMap<Topition, String>,

    /// The members that have fewer than `min_quota` partitions.
    under_min_quota: Vec<String>,

    /// The members that have exactly `min_quota` partitions, and may take one more.
    exactly_min_quota: Vec<String>,

    min_quota: usize,
    max_quota: usize,

    /// How many members end with `max_quota` partitions, when that is more than `min_quota`.
    expected_over_min_quota: usize,

    /// How many members have `max_quota` partitions so far, when that is more than `min_quota`.
    current_over_min_quota: usize,

    assignment: BTreeMap<String, Vec<Topition>>,
    assigned: BTreeSet<Topition>,
    transferring: BTreeMap<Topition, String>,
}

impl<'a> ConstrainedAssignment<'a> {
    fn new(partitions_per_topic: &'a BTreeMap<String, i32>, claims: OwnedPartitions) -> Self {
        let members = claims.by_member.len().max(1);
        let total = partitions_per_topic
            .values()
            .map(|count| usize::try_from(*count).unwrap_or_default())
            .sum::<usize>();

        Self {
            partitions_per_topic,
            assignment: claims
                .by_member
                .keys()
                .map(|member_id| (member_id.clone(), Vec::new()))
                .collect(),
            claims,
            maybe_revoked: BTreeMap::new(),
            under_min_quota: Vec::new(),
            exactly_min_quota: Vec::new(),
            min_quota: total / members,
            max_quota: total.div_ceil(members),
            expected_over_min_quota: total % members,
            current_over_min_quota: 0,
            assigned: BTreeSet::new(),
            transferring: BTreeMap::new(),
        }
    }

    fn build(mut self) -> Result<StickyAssignment, Error> {
        self.assign_owned_partitions();

        let unassigned =
            topic_partitions(self.partitions_per_topic, self.partitions_per_topic.keys())
                .into_iter()
                .filter(|partition| !self.assigned.contains(partition))
                .collect::<Vec<_>>();

        self.under_min_quota.sort();
        self.exactly_min_quota.sort();

        self.assign_round_robin(&unassigned)?;
        self.verify_unfilled_members()?;

        info!(assignment = ?self.assignment, "final sticky assignment");

        Ok(StickyAssignment {
            assignment: self.assignment,
            transferring: Some(self.transferring),
        })
    }

    fn assign_owned_partitions(&mut self) {
        let by_member = std::mem::take(&mut self.claims.by_member);

        for (member_id, owned) in &by_member {
            // Kafka sorts the owned partitions by partition and then topic, so that a member
            // over its quota keeps the lowest partition of each topic first.
            let mut owned = owned.clone();
            owned.sort_by(|a, b| {
                a.partition
                    .cmp(&b.partition)
                    .then_with(|| a.topic.cmp(&b.topic))
            });
            owned.retain(|partition| !self.claims.claimed_by_many.contains(partition));

            let keep = if owned.len() < self.min_quota {
                self.under_min_quota.push(member_id.clone());
                owned.len()
            } else if owned.len() >= self.max_quota
                && self.current_over_min_quota < self.expected_over_min_quota
            {
                self.current_over_min_quota += 1;
                if self.current_over_min_quota == self.expected_over_min_quota {
                    self.exactly_min_quota.clear();
                }
                self.max_quota
            } else {
                if self.current_over_min_quota < self.expected_over_min_quota {
                    self.exactly_min_quota.push(member_id.clone());
                }
                self.min_quota
            };

            for partition in &owned[keep..] {
                _ = self
                    .maybe_revoked
                    .insert(partition.clone(), member_id.clone());
            }

            self.assigned.extend(owned[..keep].iter().cloned());
            if let Some(assignment) = self.assignment.get_mut(member_id) {
                assignment.extend(owned[..keep].iter().cloned());
            }
        }

        self.claims.by_member = by_member;
    }

    /// Gives each unassigned partition to the next member below `min_quota`, and when there is
    /// none, to the first member at `min_quota`.
    fn assign_round_robin(&mut self, unassigned: &[Topition]) -> Result<(), Error> {
        // The index of the next member of `under_min_quota`, which stands in for Kafka's
        // iterator over that list, including its `remove`.
        let mut next = 0;

        for (index, partition) in unassigned.iter().enumerate() {
            let from_under_min_quota = !self.under_min_quota.is_empty();

            let member_id = if next < self.under_min_quota.len() {
                next += 1;
                self.under_min_quota[next - 1].clone()
            } else if self.under_min_quota.is_empty() && self.exactly_min_quota.is_empty() {
                error!(remaining = ?&unassigned[index..], "no unfilled member is left");
                return Err(Error::Message(
                    "the sticky assignor has no more unfilled members to assign to".into(),
                ));
            } else if self.under_min_quota.is_empty() {
                self.exactly_min_quota.remove(0)
            } else {
                next = 1;
                self.under_min_quota[0].clone()
            };

            let count = self.assign_new_partition(partition, &member_id);

            // A member taken from `exactly_min_quota` already had `min_quota` partitions, so
            // only a member taken from `under_min_quota` can reach `min_quota` here.
            if count == self.min_quota && from_under_min_quota {
                next -= 1;
                _ = self.under_min_quota.remove(next);
                self.exactly_min_quota.push(member_id);
            } else if count == self.max_quota {
                self.current_over_min_quota += 1;
                if self.current_over_min_quota == self.expected_over_min_quota
                    && index + 1 != unassigned.len()
                {
                    error!("the last member reached its quota with partitions left to assign");
                }
            }
        }

        Ok(())
    }

    fn assign_new_partition(&mut self, partition: &Topition, member_id: &str) -> usize {
        let moves = self
            .maybe_revoked
            .get(partition)
            .is_some_and(|owner| owner != member_id)
            || self.claims.claimed_by_many.contains(partition);

        if moves {
            _ = self
                .transferring
                .insert(partition.clone(), member_id.to_owned());
        }

        self.assignment
            .get_mut(member_id)
            .map(|assignment| {
                assignment.push(partition.clone());
                assignment.len()
            })
            .unwrap_or_default()
    }

    fn verify_unfilled_members(&self) -> Result<(), Error> {
        if self.under_min_quota.is_empty() {
            return Ok(());
        }

        if self.current_over_min_quota != self.expected_over_min_quota {
            return Err(Error::Message(format!(
                "the sticky assignor has no more partitions for the members below their \
                 quota: {:?}",
                self.under_min_quota
            )));
        }

        for member_id in &self.under_min_quota {
            let count = self.assignment.get(member_id).map_or(0, Vec::len);
            if count != self.min_quota {
                return Err(Error::Message(format!(
                    "the sticky assignor gave {member_id} {count} partitions, below its quota of \
                     {}",
                    self.min_quota
                )));
            }
        }

        Ok(())
    }
}

/// A member, ordered by its number of assigned partitions and then by its member id.
///
/// This is the order of Kafka's [`SubscriptionComparator`]. A member's key changes with its
/// assignment, so each change takes the key out of the set first and puts it back after.
///
/// [`SubscriptionComparator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L238-L253
type BySize = (usize, String);

/// The assignment for a group whose members subscribe to different topics.
///
/// This is Kafka's [`GeneralAssignmentBuilder`]. Each member keeps the owned partitions of its
/// subscribed topics, each unassigned partition goes to the member with the fewest partitions,
/// and then partitions move between members until the assignment is balanced.
///
/// [`GeneralAssignmentBuilder`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L939-L1502
struct GeneralAssignment<'a> {
    partitions_per_topic: &'a BTreeMap<String, i32>,
    members: &'a BTreeMap<String, StickyMember>,
    max_generation: i32,
    total_partitions: usize,

    /// The partitions of each member.
    current: BTreeMap<String, Vec<Topition>>,

    /// The members that subscribe to each topic.
    topic_consumers: BTreeMap<String, Vec<String>>,

    /// The topics with partitions that each member subscribes to.
    member_topics: BTreeMap<String, Vec<String>>,

    /// The member of each assigned partition.
    partition_owner: BTreeMap<Topition, String>,

    /// Each partition, by topic with the fewest subscribers first.
    sorted_partitions: Vec<Topition>,

    /// The members in `current`, with the fewest partitions first.
    by_size: BTreeSet<BySize>,

    /// Whether a member must give up a partition of a topic that it no longer subscribes to.
    revocation_required: bool,

    movements: PartitionMovements,
}

/// The member that owned a partition in an earlier generation, and that generation.
#[derive(Clone, Debug)]
struct PreviousOwner {
    member_id: String,
    generation: i32,
}

impl<'a> GeneralAssignment<'a> {
    fn new(
        partitions_per_topic: &'a BTreeMap<String, i32>,
        members: &'a BTreeMap<String, StickyMember>,
        claims: OwnedPartitions,
    ) -> Self {
        let mut topic_consumers = partitions_per_topic
            .keys()
            .map(|topic| (topic.clone(), Vec::new()))
            .collect::<BTreeMap<_, Vec<_>>>();

        let mut member_topics = BTreeMap::new();
        let mut current = claims.by_member;

        for (member_id, member) in members {
            let topics = member
                .topics
                .iter()
                .filter(|topic| partitions_per_topic.contains_key(*topic))
                .cloned()
                .collect::<Vec<_>>();

            for topic in &topics {
                if let Some(consumers) = topic_consumers.get_mut(topic) {
                    consumers.push(member_id.clone());
                }
            }

            _ = member_topics.insert(member_id.clone(), topics);
            _ = current.entry(member_id.clone()).or_default();
        }

        let partition_owner = current
            .iter()
            .flat_map(|(member_id, partitions)| {
                partitions
                    .iter()
                    .map(|partition| (partition.clone(), member_id.clone()))
            })
            .collect();

        let mut sorted_topics = topic_consumers.keys().cloned().collect::<Vec<_>>();
        sorted_topics.sort_by(|a, b| {
            topic_consumers[a]
                .len()
                .cmp(&topic_consumers[b].len())
                .then_with(|| a.cmp(b))
        });

        Self {
            partitions_per_topic,
            members,
            max_generation: claims.max_generation,
            total_partitions: partitions_per_topic
                .values()
                .map(|count| usize::try_from(*count).unwrap_or_default())
                .sum(),
            current,
            sorted_partitions: topic_partitions(partitions_per_topic, &sorted_topics),
            topic_consumers,
            member_topics,
            partition_owner,
            by_size: BTreeSet::new(),
            revocation_required: false,
            movements: PartitionMovements::default(),
        }
    }

    fn build(mut self) -> Result<StickyAssignment, Error> {
        let previous = self.previous_owners();
        let assigned = self.assign_owned_partitions();

        let unassigned = self
            .sorted_partitions
            .iter()
            .filter(|partition| !assigned.contains(*partition))
            .cloned()
            .collect::<Vec<_>>();

        self.by_size = self
            .current
            .iter()
            .map(|(member_id, partitions)| (partitions.len(), member_id.clone()))
            .collect();

        self.balance(&previous, unassigned);

        info!(assignment = ?self.current, "final sticky assignment");

        Ok(StickyAssignment {
            assignment: self.current,
            transferring: None,
        })
    }

    /// Returns the owner of each partition in a generation before the highest one.
    ///
    /// This is Kafka's [`prepopulateCurrentAssignments`]. A member without a generation counts
    /// as generation -1, when some member has a generation.
    ///
    /// [`prepopulateCurrentAssignments`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L1138-L1163
    fn previous_owners(&self) -> BTreeMap<Topition, PreviousOwner> {
        let mut previous = BTreeMap::<Topition, PreviousOwner>::new();

        for (member_id, member) in self.members {
            let generation = match member.generation {
                Some(generation) if generation < self.max_generation => generation,
                None if self.max_generation > DEFAULT_GENERATION => DEFAULT_GENERATION,
                _ => continue,
            };

            for partition in &member.owned {
                let replace = previous
                    .get(partition)
                    .is_none_or(|owner| generation > owner.generation);

                if replace {
                    _ = previous.insert(
                        partition.clone(),
                        PreviousOwner {
                            member_id: member_id.clone(),
                            generation,
                        },
                    );
                }
            }
        }

        previous
    }

    /// Keeps each owned partition of a topic that its member still subscribes to, and returns
    /// the partitions it keeps.
    fn assign_owned_partitions(&mut self) -> BTreeSet<Topition> {
        let mut assigned = BTreeSet::new();

        for (member_id, partitions) in &mut self.current {
            let subscribed = self
                .members
                .get(member_id)
                .map(|member| member.topics.as_slice())
                .unwrap_or_default();

            partitions.retain(|partition| {
                if !self.topic_consumers.contains_key(&partition.topic) {
                    _ = self.partition_owner.remove(partition);
                    false
                } else if !subscribed.contains(&partition.topic) {
                    self.revocation_required = true;
                    false
                } else {
                    _ = assigned.insert(partition.clone());
                    true
                }
            });
        }

        assigned
    }

    fn size_of(&self, member_id: &str) -> usize {
        self.current.get(member_id).map_or(0, Vec::len)
    }

    /// Returns whether no partition can move to a member with fewer partitions, without
    /// leaving its owner with fewer partitions than that member.
    ///
    /// This is Kafka's [`isBalanced`].
    ///
    /// [`isBalanced`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L1170-L1220
    fn is_balanced(&self) -> bool {
        let (Some((min, _)), Some((max, _))) = (self.by_size.first(), self.by_size.last()) else {
            return true;
        };

        if *min + 1 >= *max {
            return true;
        }

        for (count, member_id) in &self.by_size {
            let topics = self
                .member_topics
                .get(member_id)
                .map(Vec::as_slice)
                .unwrap_or_default();

            if *count == self.max_assignment_size(topics) {
                continue;
            }

            for partition in topic_partitions(self.partitions_per_topic, topics) {
                if self.current[member_id].contains(&partition) {
                    continue;
                }

                let other_count = self
                    .partition_owner
                    .get(&partition)
                    .filter(|other| self.current.contains_key(*other))
                    .map(|other| self.size_of(other));

                if other_count.is_some_and(|other_count| count + 1 < other_count) {
                    return false;
                }
            }
        }

        true
    }

    fn max_assignment_size(&self, topics: &[String]) -> usize {
        if topics.len() == self.partitions_per_topic.len() {
            self.total_partitions
        } else {
            topics
                .iter()
                .filter_map(|topic| self.partitions_per_topic.get(topic))
                .map(|count| usize::try_from(*count).unwrap_or_default())
                .sum()
        }
    }

    /// Returns the sum, over each pair of members, of the difference in their partition counts.
    fn balance_score(assignment: &BTreeMap<String, Vec<Topition>>) -> usize {
        let sizes = assignment.values().map(Vec::len).collect::<Vec<_>>();

        sizes
            .iter()
            .enumerate()
            .flat_map(|(index, size)| {
                sizes[index + 1..]
                    .iter()
                    .map(move |other| size.abs_diff(*other))
            })
            .sum()
    }

    /// Gives the partition to the member with the fewest partitions that subscribes to its
    /// topic.
    fn assign_partition(&mut self, partition: &Topition) {
        let Some((count, member_id)) = self
            .by_size
            .iter()
            .find(|(_, member_id)| self.member_topics[member_id].contains(&partition.topic))
            .cloned()
        else {
            return;
        };

        _ = self.by_size.remove(&(count, member_id.clone()));
        if let Some(partitions) = self.current.get_mut(&member_id) {
            partitions.push(partition.clone());
        }
        _ = self
            .partition_owner
            .insert(partition.clone(), member_id.clone());
        _ = self.by_size.insert((count + 1, member_id));
    }

    fn can_topic_participate_in_reassignment(&self, topic: &str) -> bool {
        self.topic_consumers
            .get(topic)
            .is_some_and(|consumers| consumers.len() >= 2)
    }

    fn can_member_participate_in_reassignment(&self, member_id: &str) -> bool {
        let partitions = self
            .current
            .get(member_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let max = self.max_assignment_size(&self.member_topics[member_id]);

        if partitions.len() > max {
            error!(member_id, "the member has more partitions than it can get");
        }

        partitions.len() < max
            || partitions
                .iter()
                .any(|partition| self.can_topic_participate_in_reassignment(&partition.topic))
    }

    fn balance(
        &mut self,
        previous: &BTreeMap<Topition, PreviousOwner>,
        mut unassigned: Vec<Topition>,
    ) {
        let initializing = self.by_size.last().is_none_or(|(count, _)| *count == 0);

        for partition in &unassigned {
            if self
                .topic_consumers
                .get(&partition.topic)
                .is_some_and(|consumers| !consumers.is_empty())
            {
                self.assign_partition(partition);
            }
        }

        let fixed_topics = self
            .topic_consumers
            .keys()
            .filter(|topic| !self.can_topic_participate_in_reassignment(topic))
            .cloned()
            .collect::<BTreeSet<_>>();
        self.sorted_partitions
            .retain(|partition| !fixed_topics.contains(&partition.topic));
        unassigned.retain(|partition| !fixed_topics.contains(&partition.topic));

        let fixed_members = self
            .member_topics
            .keys()
            .filter(|member_id| !self.can_member_participate_in_reassignment(member_id))
            .cloned()
            .collect::<Vec<_>>();

        let mut fixed_assignments = BTreeMap::new();
        for member_id in fixed_members {
            let partitions = self.current.remove(&member_id).unwrap_or_default();
            _ = self.by_size.remove(&(partitions.len(), member_id.clone()));
            _ = fixed_assignments.insert(member_id, partitions);
        }

        let pre_balance = self.current.clone();
        let pre_balance_owners = self.partition_owner.clone();

        if !self.revocation_required {
            _ = self.perform_reassignments(&unassigned, previous);
        }

        let sorted_partitions = self.sorted_partitions.clone();
        let reassigned = self.perform_reassignments(&sorted_partitions, previous);

        if !initializing
            && reassigned
            && Self::balance_score(&self.current) >= Self::balance_score(&pre_balance)
        {
            self.current = pre_balance;
            self.partition_owner = pre_balance_owners;
        }

        for (member_id, partitions) in fixed_assignments {
            _ = self.by_size.insert((partitions.len(), member_id.clone()));
            _ = self.current.insert(member_id, partitions);
        }
    }

    /// Moves partitions to members with fewer partitions until the assignment is balanced, and
    /// returns whether it moved any.
    ///
    /// This is Kafka's [`performReassignments`].
    ///
    /// [`performReassignments`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L1388-L1452
    fn perform_reassignments(
        &mut self,
        partitions: &[Topition],
        previous: &BTreeMap<Topition, PreviousOwner>,
    ) -> bool {
        let mut reassigned = false;

        loop {
            let mut modified = false;

            for partition in partitions {
                if self.is_balanced() {
                    break;
                }

                let Some(owner) = self.partition_owner.get(partition).cloned() else {
                    error!(?partition, "the partition has no owner");
                    continue;
                };

                if !self.current.contains_key(&owner) {
                    continue;
                }

                // The partition goes back to the member that owned it in an earlier
                // generation, when that member has at least two fewer partitions.
                //
                // This assignment moves it only to a previous owner that takes part in the
                // reassignment and still subscribes to its topic. Kafka 3.9.1 moves it to any
                // previous owner: it throws a NullPointerException when that owner keeps a
                // fixed assignment, and gives a member a partition of a topic that it no longer
                // subscribes to, which makes that member rejoin.
                if let Some(previous_owner) = previous.get(partition).filter(|previous_owner| {
                    self.member_topics
                        .get(&previous_owner.member_id)
                        .is_some_and(|topics| topics.contains(&partition.topic))
                        && self.current.contains_key(&previous_owner.member_id)
                }) && self.size_of(&owner) > self.size_of(&previous_owner.member_id) + 1
                {
                    self.reassign_partition_to(partition, &previous_owner.member_id);
                    reassigned = true;
                    modified = true;
                    continue;
                }

                let owner_size = self.size_of(&owner);
                let has_smaller_consumer = self.topic_consumers[&partition.topic]
                    .iter()
                    .filter(|other| self.current.contains_key(*other))
                    .any(|other| owner_size > self.size_of(other) + 1);

                if has_smaller_consumer {
                    self.reassign_partition(partition);
                    reassigned = true;
                    modified = true;
                }
            }

            if !modified {
                break;
            }
        }

        reassigned
    }

    /// Moves the partition to the member with the fewest partitions that subscribes to its
    /// topic.
    fn reassign_partition(&mut self, partition: &Topition) {
        let new_owner = self
            .by_size
            .iter()
            .find(|(_, member_id)| self.member_topics[member_id].contains(&partition.topic))
            .map(|(_, member_id)| member_id.clone());

        if let Some(new_owner) = new_owner {
            self.reassign_partition_to(partition, &new_owner);
        }
    }

    fn reassign_partition_to(&mut self, partition: &Topition, new_owner: &str) {
        let Some(owner) = self.partition_owner.get(partition).cloned() else {
            return;
        };

        let moving = self
            .movements
            .partition_to_move(partition, &owner, new_owner);
        self.move_partition(&moving, new_owner);
    }

    fn move_partition(&mut self, partition: &Topition, new_owner: &str) {
        let Some(old_owner) = self.partition_owner.get(partition).cloned() else {
            return;
        };

        _ = self
            .by_size
            .remove(&(self.size_of(&old_owner), old_owner.clone()));
        _ = self
            .by_size
            .remove(&(self.size_of(new_owner), new_owner.to_owned()));

        self.movements.record(partition, &old_owner, new_owner);

        if let Some(partitions) = self.current.get_mut(&old_owner) {
            partitions.retain(|owned| owned != partition);
        }
        if let Some(partitions) = self.current.get_mut(new_owner) {
            partitions.push(partition.clone());
        }
        _ = self
            .partition_owner
            .insert(partition.clone(), new_owner.to_owned());

        _ = self
            .by_size
            .insert((self.size_of(new_owner), new_owner.to_owned()));
        _ = self.by_size.insert((self.size_of(&old_owner), old_owner));
    }
}

/// A move of partitions from one member, `source`, to another, `destination`.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct MemberPair {
    source: String,
    destination: String,
}

/// The partitions that the general assignment has moved so far, from the member that owned
/// each one first.
///
/// This is Kafka's [`PartitionMovements`]. It lets the assignment move a partition back along a
/// move it already made, instead of moving another partition of the topic in the opposite
/// direction.
///
/// [`PartitionMovements`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L260-L397
#[derive(Clone, Debug, Default)]
struct PartitionMovements {
    by_topic: BTreeMap<String, BTreeMap<MemberPair, BTreeSet<Topition>>>,
    by_partition: BTreeMap<Topition, MemberPair>,
}

impl PartitionMovements {
    fn remove(&mut self, partition: &Topition) -> Option<MemberPair> {
        let pair = self.by_partition.remove(partition)?;

        if let Some(pairs) = self.by_topic.get_mut(&partition.topic) {
            if let Some(partitions) = pairs.get_mut(&pair) {
                _ = partitions.remove(partition);
                if partitions.is_empty() {
                    _ = pairs.remove(&pair);
                }
            }
            if pairs.is_empty() {
                _ = self.by_topic.remove(&partition.topic);
            }
        }

        Some(pair)
    }

    fn add(&mut self, partition: &Topition, pair: MemberPair) {
        _ = self
            .by_topic
            .entry(partition.topic.clone())
            .or_default()
            .entry(pair.clone())
            .or_default()
            .insert(partition.clone());
        _ = self.by_partition.insert(partition.clone(), pair);
    }

    fn record(&mut self, partition: &Topition, old_owner: &str, new_owner: &str) {
        let pair = match self.remove(partition) {
            // The partition moves on from a member that it moved to earlier, so the record
            // keeps the member that owned it first.
            Some(earlier) if earlier.source != new_owner => MemberPair {
                source: earlier.source,
                destination: new_owner.to_owned(),
            },

            // The partition moves back to the member that owned it first.
            Some(_) => return,

            None => MemberPair {
                source: old_owner.to_owned(),
                destination: new_owner.to_owned(),
            },
        };

        self.add(partition, pair);
    }

    /// Returns the partition to move from `old_owner` to `new_owner` instead of `partition`:
    /// a partition of the same topic that moved the opposite way, if there is one.
    fn partition_to_move(
        &self,
        partition: &Topition,
        old_owner: &str,
        new_owner: &str,
    ) -> Topition {
        let Some(pairs) = self.by_topic.get(&partition.topic) else {
            return partition.clone();
        };

        let source = self
            .by_partition
            .get(partition)
            .map_or(old_owner, |pair| pair.source.as_str());

        pairs
            .get(&MemberPair {
                source: new_owner.to_owned(),
                destination: source.to_owned(),
            })
            .and_then(|partitions| partitions.first())
            .unwrap_or(partition)
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partition(topic: &str, partition: i32) -> Topition {
        Topition {
            topic: topic.into(),
            partition,
        }
    }

    #[test]
    fn movement_back_to_first_owner_drops_the_record() {
        let mut movements = PartitionMovements::default();
        movements.record(&partition("t", 0), "a", "b");
        movements.record(&partition("t", 0), "b", "a");

        assert!(movements.by_partition.is_empty());
        assert!(movements.by_topic.is_empty());
    }

    #[test]
    fn movement_onward_keeps_the_first_owner() {
        let mut movements = PartitionMovements::default();
        movements.record(&partition("t", 0), "a", "b");
        movements.record(&partition("t", 0), "b", "c");

        assert_eq!(
            Some(&MemberPair {
                source: "a".into(),
                destination: "c".into()
            }),
            movements.by_partition.get(&partition("t", 0))
        );
    }

    #[test]
    fn opposite_movement_moves_the_earlier_partition_back() {
        let mut movements = PartitionMovements::default();
        movements.record(&partition("t", 0), "a", "b");

        assert_eq!(
            partition("t", 0),
            movements.partition_to_move(&partition("t", 1), "b", "a")
        );
        assert_eq!(
            partition("t", 1),
            movements.partition_to_move(&partition("t", 1), "a", "c")
        );
    }

    /// A member that owned a partition in an earlier generation, and that now keeps a fixed
    /// assignment of another topic, does not take the partition back. Kafka 3.9.1 throws a
    /// NullPointerException on this group.
    #[test]
    fn previous_owner_with_a_fixed_assignment_does_not_take_its_partition_back() -> Result<(), Error>
    {
        let member = |topics: &[&str], owned: &[(&str, i32)], generation| StickyMember {
            topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            owned: owned
                .iter()
                .map(|(topic, index)| partition(topic, *index))
                .collect(),
            generation: Some(generation),
            subscription_generation: Some(generation),
        };

        let group = StickyGroup {
            partitions_per_topic: BTreeMap::from([("x".to_owned(), 1), ("y".to_owned(), 4)]),
            members: BTreeMap::from([
                // `p` owned y-0 in generation 1, and now subscribes only to `x`, which no other
                // member subscribes to, so its assignment is fixed.
                ("p".to_owned(), member(&["x"], &[("y", 0)], 1)),
                (
                    "q".to_owned(),
                    member(&["y"], &[("y", 0), ("y", 1), ("y", 2), ("y", 3)], 2),
                ),
                ("r".to_owned(), member(&["y"], &[], 2)),
            ]),
        };

        let assignment = StickyAssignment::build(&group)?.assignment;

        assert_eq!(vec![partition("x", 0)], assignment["p"]);
        assert_eq!(2, assignment["q"].len());
        assert_eq!(2, assignment["r"].len());
        Ok(())
    }

    #[test]
    fn balance_score_sums_pairwise_differences() {
        let assignment = BTreeMap::from([
            ("a".to_owned(), vec![partition("t", 0)]),
            ("b".to_owned(), vec![]),
            (
                "c".to_owned(),
                vec![partition("t", 1), partition("t", 2), partition("t", 3)],
            ),
        ]);

        assert_eq!(1 + 2 + 3, GeneralAssignment::balance_score(&assignment));
    }
}
