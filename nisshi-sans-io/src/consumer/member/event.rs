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

use std::collections::BTreeSet;

use crate::{Error, consumer::member::Partition};

/// What a member tells its application, in the order in which it happens.
///
/// Kafka's consumer calls a `ConsumerRebalanceListener` for [`MemberEvent::PartitionsRevoked`],
/// [`MemberEvent::PartitionsLost`] and [`MemberEvent::PartitionsAssigned`], and throws the
/// error of [`MemberEvent::Fatal`] out of `poll`.
///
/// The application acknowledges each [`MemberEvent::PartitionsRevoked`] and
/// [`MemberEvent::PartitionsLost`] with [`ClassicGroupMember::revocation_complete`], once it
/// has finished with the partitions. After a revocation, the member still owns the partitions,
/// so the application may commit their offsets first. After a loss, another member may own
/// them already, as Kafka's [`ConsumerRebalanceListener`] warns, so the application only
/// cleans up, and commits nothing. Until the acknowledgement, the member sends no JoinGroup
/// request, and no LeaveGroup request when it closes or unsubscribes. It waits at most the
/// rebalance timeout before a join, and the close timeout before it leaves, and then raises
/// [`MemberEvent::RevocationTimedOut`].
///
/// [`ConsumerRebalanceListener`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.java#L57-L65
///
/// [`ClassicGroupMember::revocation_complete`]: crate::consumer::member::ClassicGroupMember::revocation_complete
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum MemberEvent {
    /// The member gives up these partitions, and still owns them in its generation. Kafka calls
    /// `onPartitionsRevoked`, also with an empty set when an eager member rejoins. The
    /// application acknowledges the event.
    PartitionsRevoked(BTreeSet<Partition>),
    /// The member gave up these partitions after it left its generation, so another member may
    /// own them already. Kafka calls `onPartitionsLost`. The application acknowledges the event.
    PartitionsLost(BTreeSet<Partition>),
    /// The application did not acknowledge a revocation or loss in time, and the member went
    /// on without it: it joins or leaves the group, which may give these partitions to another
    /// member. The application stops using them and commits no offset for them. The set is
    /// empty when the application did not acknowledge an empty eager revocation. Kafka has no
    /// such event, because it runs its rebalance listener to its end. The application does not
    /// acknowledge this event.
    RevocationTimedOut(BTreeSet<Partition>),
    /// The member received an assignment. `added` holds the partitions that it did not own
    /// before. Kafka calls `onPartitionsAssigned(added)`, also when `added` is empty.
    PartitionsAssigned {
        added: BTreeSet<Partition>,
        assignment: BTreeSet<Partition>,
    },
    /// The member's lookup of its coordinator failed with this error, which is not retriable.
    /// Kafka throws the error to each call that waits for the lookup, such as `commitSync` and
    /// `committed`, so the member raises this event for each lookup that fails. An unread event
    /// of this kind takes the error of a later failure instead of a second event, so a driver
    /// that reads events after each call sees each failure. The member then raises
    /// [`MemberEvent::Fatal`] with the same error, unless it has raised one since the last
    /// [`poll`], in which case it only logs the error. It looks up the coordinator again after
    /// its backoff.
    ///
    /// [`poll`]: crate::consumer::member::ClassicGroupMember::poll
    CoordinatorLookupFailed(Error),
    /// The member stopped on an error that Kafka throws out of `poll`. The member keeps its
    /// state, and raises at most one such event until the next [`poll`], after which its join
    /// continues. Work that Kafka does in its background thread goes on meanwhile: the member
    /// may look up the coordinator, heartbeat, and reset its generation after an error.
    ///
    /// [`poll`]: crate::consumer::member::ClassicGroupMember::poll
    Fatal(Error),
}
