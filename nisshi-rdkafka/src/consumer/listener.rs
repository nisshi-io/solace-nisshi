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

//! The rebalance listener that runs a [`ConsumerContext`]'s callbacks when
//! `nisshi_client::Consumer` runs its listener itself: in an unsubscribe and in a close.

use std::{collections::BTreeSet, fmt, sync::Weak};

use async_trait::async_trait;
use nisshi_client::{
    Consumer,
    consumer::{Partition, RebalanceListener},
};

use super::{
    ConsumerContext,
    base_consumer::{BaseConsumer, Inner, ListenerRebalance},
};

/// Runs the callbacks of the context of a consumer, which it reaches without keeping it
/// alive: the consumer owns its listener.
pub(super) struct ContextListener<C: ConsumerContext> {
    inner: Weak<Inner<C>>,
}

impl<C: ConsumerContext> ContextListener<C> {
    pub(super) fn new(inner: Weak<Inner<C>>) -> Self {
        Self { inner }
    }

    fn consumer(&self) -> Option<BaseConsumer<C>> {
        self.inner.upgrade().map(BaseConsumer::view)
    }
}

impl<C: ConsumerContext> fmt::Debug for ContextListener<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContextListener").finish_non_exhaustive()
    }
}

#[async_trait]
impl<C: ConsumerContext> RebalanceListener for ContextListener<C> {
    async fn on_partitions_revoked(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        if let Some(consumer) = self.consumer() {
            consumer.run_listener_rebalance(partitions, ListenerRebalance::Revoked { lost: false });
        }
    }

    async fn on_partitions_assigned(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        if let Some(consumer) = self.consumer() {
            consumer.run_listener_rebalance(partitions, ListenerRebalance::Assigned);
        }
    }

    async fn on_partitions_lost(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        if let Some(consumer) = self.consumer() {
            consumer.run_listener_rebalance(partitions, ListenerRebalance::Revoked { lost: true });
        }
    }
}
