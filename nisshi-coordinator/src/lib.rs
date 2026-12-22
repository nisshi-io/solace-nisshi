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

//! The classic group coordinator, which follows the rebalance protocol of Kafka's Java group
//! coordinator ([`GroupMetadataManager`] at 3.9.1), the coordinator of every Kafka 4 broker. A
//! Kafka 3.9.1 broker runs its Scala `GroupCoordinator` by default, which differs in when it
//! extends the initial delay (see `Inner::prepare_initial_rebalance`).
//!
//! A group is Empty, PreparingRebalance, CompletingRebalance or Stable, as in Kafka. [`Forming`]
//! covers the first three, and [`Formed`] is Stable. Kafka keeps a rebalance in progress in the
//! memory of the one broker that coordinates the group. Any Nisshi broker that shares the storage
//! can coordinate a group, so the coordinator stores the rebalance with the group, as
//! [`GroupRebalance`](nisshi_storage::GroupRebalance), and the broker that first sees a phase end makes the transition with a
//! conditional write. Kafka runs each timer when it fires. Nisshi makes each change that is due
//! when a request reads the group, so a change can come later than its deadline, by up to the
//! time until the group's next request.
//!
//! [`GroupMetadataManager`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod config;
mod group;
mod request;
pub mod response;
mod session_timeout;

pub use config::GroupCoordinatorConfig;
pub use group::{ExpireOutcome, Formed, Forming, Group, Inner, Member, Reply, Wrapper};
pub use request::{JoinRequest, OffsetCommit, SyncRequest};
pub use session_timeout::SessionTimeout;
