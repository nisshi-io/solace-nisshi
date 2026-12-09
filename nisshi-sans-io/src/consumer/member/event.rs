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
/// Kafka's consumer calls a `ConsumerRebalanceListener` for the first three, and throws the
/// error of [`MemberEvent::Fatal`] out of `poll`.
///
/// The application acknowledges each [`MemberEvent::PartitionsRevoked`] and
/// [`MemberEvent::PartitionsLost`] with [`ClassicGroupMember::revocation_complete`], once it
/// has finished with the partitions, for example after it committed their offsets. Until
/// then, the member sends no JoinGroup request, and no LeaveGroup request when it closes or
/// unsubscribes. It waits at most the rebalance timeout before a join, and the close timeout
/// before it leaves.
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
    /// The member received an assignment. `added` holds the partitions that it did not own
    /// before. Kafka calls `onPartitionsAssigned(added)`, also when `added` is empty.
    PartitionsAssigned {
        added: BTreeSet<Partition>,
        assignment: BTreeSet<Partition>,
    },
    /// The member stopped on an error that Kafka throws out of `poll`. The member keeps its
    /// state, and continues after the next [`poll`].
    ///
    /// [`poll`]: crate::consumer::member::ClassicGroupMember::poll
    Fatal(Error),
}
