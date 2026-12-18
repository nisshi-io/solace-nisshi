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
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Instant,
};

use crate::{
    IsolationLevel,
    consumer::{classic::OffsetResetStrategy, member::Partition},
};

/// How a consumer chose its partitions: Kafka's `SubscriptionType`, without patterns.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(super) enum SubscriptionType {
    #[default]
    None,
    /// The group assigns the partitions of these topics.
    Topics(BTreeSet<String>),
    /// The application assigned the partitions itself.
    UserAssigned,
}

/// Where a partition is on its way to a position that the consumer fetches from: Kafka's
/// `FetchStates`, without `AWAIT_VALIDATION`, because the consumer does not validate
/// positions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum FetchState {
    /// The consumer looks up the committed offset.
    #[default]
    Initializing,
    /// The partition has a position.
    Fetching,
    /// The consumer looks up the offset of `auto.offset.reset`, or of a seek to an end.
    AwaitReset,
}

/// The next offset that a consumer returns from a partition, with the leader epoch of the
/// record before it when the consumer knows it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct FetchPosition {
    pub(super) offset: i64,
    pub(super) offset_epoch: Option<i32>,
}

/// The state of one assigned partition: Kafka's `TopicPartitionState`.
#[derive(Clone, Debug, Default)]
pub(super) struct PartitionState {
    pub(super) fetch_state: FetchState,
    /// Present exactly when `fetch_state` is [`FetchState::Fetching`].
    pub(super) position: Option<FetchPosition>,
    pub(super) high_watermark: Option<i64>,
    pub(super) log_start_offset: Option<i64>,
    pub(super) last_stable_offset: Option<i64>,
    pub(super) paused: bool,
    /// Set while the consumer gives up the partition: it fetches and returns no more records.
    pub(super) pending_revocation: bool,
    pub(super) reset_strategy: Option<OffsetResetStrategy>,
    /// The earliest time of the next ListOffsets request for the reset.
    pub(super) next_retry: Option<Instant>,
    /// Set once the consumer has looked up the end offset for the lag.
    pub(super) end_offset_requested: bool,
    /// Set when the partition has no committed offset and `auto.offset.reset` is `none`, until
    /// `poll` raises it.
    pub(super) no_offset: bool,
}

impl PartitionState {
    fn seek(&mut self, position: FetchPosition) {
        self.fetch_state = FetchState::Fetching;
        self.position = Some(position);
        self.reset_strategy = None;
        self.next_retry = None;
        self.no_offset = false;
    }

    /// Starts a reset with `strategy`, which drops the position, as Kafka's `reset` does.
    fn reset(&mut self, strategy: OffsetResetStrategy) {
        self.fetch_state = FetchState::AwaitReset;
        self.position = None;
        self.reset_strategy = Some(strategy);
        self.next_retry = None;
        self.no_offset = false;
    }

    pub(super) fn has_valid_position(&self) -> bool {
        self.fetch_state == FetchState::Fetching
    }

    pub(super) fn is_fetchable(&self) -> bool {
        !self.paused && !self.pending_revocation && self.has_valid_position()
    }
}

/// The subscription and the assigned partitions of a consumer, with the position of each:
/// Kafka's `SubscriptionState`.
///
/// The partitions keep the order in which the consumer fetches them, which moves a partition to
/// the end after it returns records or fails, so that each partition gets its turn.
#[derive(Clone, Debug, Default)]
pub(super) struct Subscriptions {
    subscription_type: SubscriptionType,
    order: VecDeque<Partition>,
    states: BTreeMap<Partition, PartitionState>,
    default_reset: Option<OffsetResetStrategy>,
    /// Set while no partition is fetchable, because the member lost the generation that
    /// assigned them.
    suspended: bool,
}

impl Subscriptions {
    pub(super) fn new(default_reset: Option<OffsetResetStrategy>) -> Self {
        Self {
            default_reset,
            ..Self::default()
        }
    }

    pub(super) fn subscription_type(&self) -> &SubscriptionType {
        &self.subscription_type
    }

    pub(super) fn default_reset(&self) -> Option<OffsetResetStrategy> {
        self.default_reset
    }

    /// Returns whether the group assigns the partitions.
    pub(super) fn is_auto_assigned(&self) -> bool {
        matches!(self.subscription_type, SubscriptionType::Topics(_))
    }

    /// Subscribes to `topics`. Returns `false`, and changes nothing, under manual assignment.
    pub(super) fn subscribe(&mut self, topics: BTreeSet<String>) -> bool {
        if self.subscription_type == SubscriptionType::UserAssigned {
            return false;
        }
        self.subscription_type = SubscriptionType::Topics(topics);
        true
    }

    /// Assigns `partitions` by hand, and keeps the state of each partition that stays, as
    /// Kafka's `assignFromUser` does. Returns `false`, and changes nothing, under a
    /// subscription.
    pub(super) fn assign_from_user(&mut self, partitions: &BTreeSet<Partition>) -> bool {
        if self.is_auto_assigned() {
            return false;
        }
        self.subscription_type = SubscriptionType::UserAssigned;
        self.assign(partitions);
        true
    }

    /// Sets the assignment to `partitions`, and keeps the state of each partition that stays.
    pub(super) fn assign(&mut self, partitions: &BTreeSet<Partition>) {
        self.states
            .retain(|partition, _| partitions.contains(partition));
        self.order
            .retain(|partition| partitions.contains(partition));

        for partition in partitions {
            if !self.states.contains_key(partition) {
                _ = self
                    .states
                    .insert(partition.clone(), PartitionState::default());
                self.order.push_back(partition.clone());
            }
        }
    }

    /// Forgets `partitions` and their state. A partition that the consumer assigns again later
    /// starts without a position.
    pub(super) fn forget(&mut self, partitions: &BTreeSet<Partition>) {
        self.states
            .retain(|partition, _| !partitions.contains(partition));
        self.order
            .retain(|partition| !partitions.contains(partition));
    }

    /// Drops the subscription, and keeps the partitions until the consumer has given them up.
    pub(super) fn drop_subscription(&mut self) {
        self.subscription_type = SubscriptionType::None;
    }

    /// Drops the subscription and every partition.
    pub(super) fn unsubscribe(&mut self) {
        self.subscription_type = SubscriptionType::None;
        self.states.clear();
        self.order.clear();
    }

    /// Returns the assigned partitions, in the order of fetching.
    pub(super) fn partitions(&self) -> impl Iterator<Item = &Partition> {
        self.order.iter()
    }

    pub(super) fn is_assigned(&self, partition: &Partition) -> bool {
        self.states.contains_key(partition)
    }

    pub(super) fn state(&self, partition: &Partition) -> Option<&PartitionState> {
        self.states.get(partition)
    }

    pub(super) fn state_mut(&mut self, partition: &Partition) -> Option<&mut PartitionState> {
        self.states.get_mut(partition)
    }

    pub(super) fn states(&self) -> impl Iterator<Item = (&Partition, &PartitionState)> {
        self.states.iter()
    }

    pub(super) fn states_mut(&mut self) -> impl Iterator<Item = (&Partition, &mut PartitionState)> {
        self.states.iter_mut()
    }

    pub(super) fn position(&self, partition: &Partition) -> Option<FetchPosition> {
        self.states.get(partition).and_then(|state| state.position)
    }

    pub(super) fn is_paused(&self, partition: &Partition) -> bool {
        self.states.get(partition).is_some_and(|state| state.paused)
    }

    pub(super) fn is_fetchable(&self, partition: &Partition) -> bool {
        !self.suspended
            && self
                .states
                .get(partition)
                .is_some_and(PartitionState::is_fetchable)
    }

    pub(super) fn is_suspended(&self) -> bool {
        self.suspended
    }

    /// Suspends, or resumes, the fetching and the records of every partition.
    pub(super) fn set_suspended(&mut self, suspended: bool) {
        self.suspended = suspended;
    }

    pub(super) fn has_valid_position(&self, partition: &Partition) -> bool {
        self.states
            .get(partition)
            .is_some_and(PartitionState::has_valid_position)
    }

    /// Moves the position of `partition` to `position`, and ends any reset.
    pub(super) fn seek(&mut self, partition: &Partition, position: FetchPosition) {
        if let Some(state) = self.states.get_mut(partition) {
            state.seek(position);
        }
    }

    /// Starts a reset of `partition` with `strategy`.
    pub(super) fn reset(&mut self, partition: &Partition, strategy: OffsetResetStrategy) {
        if let Some(state) = self.states.get_mut(partition) {
            state.reset(strategy);
        }
    }

    /// Moves `partition` to the end of the order of fetching.
    pub(super) fn move_to_end(&mut self, partition: &Partition) {
        if let Some(index) = self.order.iter().position(|each| each == partition)
            && let Some(moved) = self.order.remove(index)
        {
            self.order.push_back(moved);
        }
    }

    /// Returns whether a partition waits for its committed offset.
    pub(super) fn has_initializing(&self) -> bool {
        self.states
            .values()
            .any(|state| state.fetch_state == FetchState::Initializing && !state.no_offset)
    }

    /// Returns the partitions that wait for their committed offset, in no particular order.
    pub(super) fn initializing(&self) -> BTreeSet<Partition> {
        self.states
            .iter()
            .filter(|(_, state)| state.fetch_state == FetchState::Initializing && !state.no_offset)
            .map(|(partition, _)| partition.clone())
            .collect()
    }

    /// Returns each partition that waits for a ListOffsets request at `now`, with its strategy.
    pub(super) fn needing_reset(&self, now: Instant) -> BTreeMap<Partition, OffsetResetStrategy> {
        self.states
            .iter()
            .filter(|(_, state)| state.next_retry.is_none_or(|retry| retry <= now))
            .filter_map(|(partition, state)| {
                (state.fetch_state == FetchState::AwaitReset)
                    .then_some(state.reset_strategy)
                    .flatten()
                    .map(|strategy| (partition.clone(), strategy))
            })
            .collect()
    }

    /// Returns the position of each partition that has one, which is what an application has
    /// consumed: Kafka's `allConsumed`.
    pub(super) fn all_consumed(&self) -> BTreeMap<Partition, FetchPosition> {
        self.states
            .iter()
            .filter_map(|(partition, state)| {
                state
                    .has_valid_position()
                    .then_some(state.position)
                    .flatten()
                    .map(|position| (partition.clone(), position))
            })
            .collect()
    }

    /// Returns the lag of `partition`: the offsets between its position and its end, which is
    /// the last stable offset for `read_committed` and the high watermark otherwise.
    pub(super) fn lag(&self, partition: &Partition, isolation: IsolationLevel) -> Option<i64> {
        let state = self.states.get(partition)?;
        let end = match isolation {
            IsolationLevel::ReadCommitted => state.last_stable_offset,
            IsolationLevel::ReadUncommitted => state.high_watermark,
        }?;
        let position = state.position?;
        end.checked_sub(position.offset)
    }

    /// Sets the end offset of `partition` from a ListOffsets response, as the last stable offset
    /// for `read_committed` and as the high watermark otherwise.
    pub(super) fn update_end_offset(
        &mut self,
        partition: &Partition,
        offset: i64,
        isolation: IsolationLevel,
    ) {
        if let Some(state) = self.states.get_mut(partition) {
            match isolation {
                IsolationLevel::ReadCommitted => state.last_stable_offset = Some(offset),
                IsolationLevel::ReadUncommitted => state.high_watermark = Some(offset),
            }
            state.end_offset_requested = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    const TOPIC: &str = "topic";

    fn partitions(indexes: &[i32]) -> BTreeSet<Partition> {
        indexes
            .iter()
            .map(|index| Partition::new(TOPIC, *index))
            .collect()
    }

    fn position(offset: i64) -> FetchPosition {
        FetchPosition {
            offset,
            offset_epoch: None,
        }
    }

    /// Kafka's [`partitionReset`]: a reset drops the position, and a seek ends the reset.
    ///
    /// [`partitionReset`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/SubscriptionStateTest.java#L212-L226
    #[test]
    fn reset_drops_the_position() {
        let partition = Partition::new(TOPIC, 0);
        let mut subscriptions = Subscriptions::new(Some(OffsetResetStrategy::Earliest));
        assert!(subscriptions.assign_from_user(&partitions(&[0])));

        subscriptions.seek(&partition, position(5));
        assert_eq!(Some(position(5)), subscriptions.position(&partition));

        subscriptions.reset(&partition, OffsetResetStrategy::Earliest);
        assert_eq!(None, subscriptions.position(&partition));
        assert!(!subscriptions.has_valid_position(&partition));
        assert_eq!(
            BTreeMap::from([(partition.clone(), OffsetResetStrategy::Earliest)]),
            subscriptions.needing_reset(Instant::now())
        );

        subscriptions.seek(&partition, position(0));
        assert!(subscriptions.has_valid_position(&partition));
        assert!(subscriptions.needing_reset(Instant::now()).is_empty());
    }

    /// Kafka's [`testMarkingPartitionPending`]: a partition that the consumer gives up is not
    /// fetchable, and keeps its position.
    ///
    /// [`testMarkingPartitionPending`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/SubscriptionStateTest.java#L261-L269
    #[test]
    fn partition_pending_revocation_is_not_fetchable() {
        let partition = Partition::new(TOPIC, 0);
        let mut subscriptions = Subscriptions::new(None);
        assert!(subscriptions.subscribe(BTreeSet::from([TOPIC.to_owned()])));
        subscriptions.assign(&partitions(&[0]));
        subscriptions.seek(&partition, position(0));
        assert!(subscriptions.is_fetchable(&partition));

        if let Some(state) = subscriptions.state_mut(&partition) {
            state.pending_revocation = true;
        }

        assert!(!subscriptions.is_fetchable(&partition));
        assert_eq!(Some(position(0)), subscriptions.position(&partition));
    }

    /// Kafka's [`partitionPause`]: a paused partition keeps its position, and is fetchable
    /// again after it resumes.
    ///
    /// [`partitionPause`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/SubscriptionStateTest.java#L250-L259
    #[test]
    fn paused_partition_keeps_its_position() {
        let partition = Partition::new(TOPIC, 0);
        let mut subscriptions = Subscriptions::new(None);
        assert!(subscriptions.assign_from_user(&partitions(&[0])));
        subscriptions.seek(&partition, position(100));

        if let Some(state) = subscriptions.state_mut(&partition) {
            state.paused = true;
        }
        assert!(subscriptions.is_paused(&partition));
        assert!(!subscriptions.is_fetchable(&partition));
        assert_eq!(Some(position(100)), subscriptions.position(&partition));

        if let Some(state) = subscriptions.state_mut(&partition) {
            state.paused = false;
        }
        assert!(subscriptions.is_fetchable(&partition));
    }

    /// A subscription and a manual assignment exclude each other until the consumer
    /// unsubscribes.
    #[test]
    fn subscription_and_manual_assignment_exclude_each_other() {
        let mut subscriptions = Subscriptions::new(None);
        assert!(subscriptions.assign_from_user(&partitions(&[0])));
        assert!(!subscriptions.subscribe(BTreeSet::from([TOPIC.to_owned()])));

        subscriptions.unsubscribe();
        assert_matches!(subscriptions.subscription_type(), SubscriptionType::None);
        assert!(subscriptions.subscribe(BTreeSet::from([TOPIC.to_owned()])));
        assert!(!subscriptions.assign_from_user(&partitions(&[0])));
    }

    /// Kafka's [`partitionAssignmentChangeOnTopicSubscription`]: a partition that stays keeps
    /// its state, and a new partition starts without a position.
    ///
    /// [`partitionAssignmentChangeOnTopicSubscription`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/SubscriptionStateTest.java#L82-L116
    #[test]
    fn assignment_keeps_the_state_of_retained_partitions() {
        let mut subscriptions = Subscriptions::new(None);
        assert!(subscriptions.assign_from_user(&partitions(&[0, 1])));
        subscriptions.seek(&Partition::new(TOPIC, 0), position(7));

        subscriptions.assign(&partitions(&[0, 2]));

        assert_eq!(
            Some(position(7)),
            subscriptions.position(&Partition::new(TOPIC, 0))
        );
        assert!(!subscriptions.is_assigned(&Partition::new(TOPIC, 1)));
        assert_eq!(partitions(&[2]), subscriptions.initializing());
    }

    /// Kafka's [`nullPositionLagOnNoPosition`] and the lag of `partitionLag`: the lag needs a
    /// position and an end offset of the isolation level.
    ///
    /// [`nullPositionLagOnNoPosition`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/test/java/org/apache/kafka/clients/consumer/internals/SubscriptionStateTest.java#L886-L898
    #[test]
    fn lag_needs_a_position_and_an_end_offset() {
        let partition = Partition::new(TOPIC, 0);
        let mut subscriptions = Subscriptions::new(None);
        assert!(subscriptions.assign_from_user(&partitions(&[0])));

        subscriptions.update_end_offset(&partition, 10, IsolationLevel::ReadUncommitted);
        assert_eq!(
            None,
            subscriptions.lag(&partition, IsolationLevel::ReadUncommitted)
        );

        subscriptions.seek(&partition, position(4));
        assert_eq!(
            Some(6),
            subscriptions.lag(&partition, IsolationLevel::ReadUncommitted)
        );
        assert_eq!(
            None,
            subscriptions.lag(&partition, IsolationLevel::ReadCommitted)
        );

        subscriptions.update_end_offset(&partition, 8, IsolationLevel::ReadCommitted);
        assert_eq!(
            Some(4),
            subscriptions.lag(&partition, IsolationLevel::ReadCommitted)
        );
    }

    #[test]
    fn move_to_end_changes_the_order_of_fetching() {
        let mut subscriptions = Subscriptions::new(None);
        assert!(subscriptions.assign_from_user(&partitions(&[0, 1, 2])));

        subscriptions.move_to_end(&Partition::new(TOPIC, 0));

        assert_eq!(
            vec![1, 2, 0],
            subscriptions
                .partitions()
                .map(|partition| partition.index)
                .collect::<Vec<_>>()
        );
    }
}
