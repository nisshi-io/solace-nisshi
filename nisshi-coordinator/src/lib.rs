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
//! 2. Call the [`Group`] method for the request. If a join is already stored and waiting
//!    for a reply, call [`Wrapper::resume_join`] instead.
//! 3. Store the group if it changed, including changes from expiry and settling.
//!    If other writers can update the group, make the write conditional on the version you
//!    read. If the version changed, reload the group and read the clock again before retrying.
//!
//! For stored wall times, set the timer for [`Wrapper::next_change`].
//! To time sessions and waits on a monotonic clock, use [`Wrapper::expire_members`] and
//! [`Wrapper::settle`] in place of [`Wrapper::settle_with_sessions`].
//! [`Wrapper::deadlines`] lists the group's waits, without sessions. Time each wait on a
//! monotonic clock for its length from when you first read its stored value, because the stored
//! value is a wall-clock time that only identifies the wait. Pass each wait that has lasted its
//! length to [`Wrapper::expire_members`] and [`Wrapper::settle`]. Set the timer for the earlier of
//! the first wait's end and the next session end. Exclude [parked members](Wrapper::is_parked)
//! because their sessions cannot expire. When the timer fires, repeat expiry and settling and
//! store any changes.
//!
//! The rebalance protocol follows Kafka's Java group coordinator ([`GroupMetadataManager`] at
//! 3.9.1), the coordinator of every Kafka 4 broker. For the initial rebalance delay Nisshi
//! follows [`GroupCoordinator`], the default in Kafka 3.9.1. Only a new member joining
//! during the delay at generation zero can extend it.
//! [`Forming`] covers Kafka's Empty, PreparingRebalance and CompletingRebalance states.
//! [`Formed`] is Stable.
//!
//! [`GroupCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1329-L1331
//! [`GroupMetadataManager`]: https://github.com/apache/kafka/blob/3.9.1/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/GroupMetadataManager.java

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod config;
mod group;
mod request;
pub mod response;
mod session_timeout;

pub use config::GroupCoordinatorConfig;
pub use group::{
    Deadline, ExpireOutcome, Formed, Forming, Group, Inner, Member, PassedDeadlines, Reply,
    StoredDeadline, Wrapper,
};
pub use request::{JoinRequest, OffsetCommit, SyncRequest};
pub use session_timeout::SessionTimeout;
