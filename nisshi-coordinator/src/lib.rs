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

//! The state machine for a classic consumer group. The caller supplies the time, runs the
//! timers and stores the group.
//!
//! Read the clock once per attempt. Use that time for all the steps below.
//!
//! 1. Call [`Wrapper::settle_with_sessions`] to expire lapsed sessions together before
//!    applying the group's deadlines. Ending a join phase can restart other sessions.
//! 2. Call the [`Group`] method for the request.
//! 3. Store the group if it changed, including changes from expiry and settling.
//!    If other writers can update the group, make the write conditional on the version you
//!    read. If the version changed, reload the group and read the clock again before retrying.
//!
//! Set the timer for [`Wrapper::next_change`]. When it fires, call
//! [`Wrapper::settle_with_sessions`] with the current time and store any changes.
//! Check `next_change` again. A session expires only after its deadline, so if the clock
//! reads exactly that deadline, `next_change` can return it again. In that case, rearm
//! the timer for the next tick of the caller's clock.
//!
//! The rebalance protocol follows Kafka's Java group coordinator ([`GroupMetadataManager`] at
//! 3.9.1), the coordinator of every Kafka 4 broker. A Kafka 3.9.1 broker runs its Scala
//! `GroupCoordinator` by default, which differs in when it extends the initial delay.
//! [`Forming`] covers Kafka's Empty, PreparingRebalance and CompletingRebalance states.
//! [`Formed`] is Stable.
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
