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

use crate::{
    Error,
    consumer::{
        classic::{CommitHandle, CommittedHandle, OffsetAndMetadata},
        member::Partition,
    },
};

/// What a consumer tells its application, in the order in which it happens.
///
/// Kafka's consumer calls its `ConsumerRebalanceListener` for
/// [`ConsumerEvent::PartitionsRevoked`], [`ConsumerEvent::PartitionsLost`] and
/// [`ConsumerEvent::PartitionsAssigned`]. The application acknowledges each
/// [`ConsumerEvent::PartitionsRevoked`] and [`ConsumerEvent::PartitionsLost`] with
/// [`ClassicConsumer::revocation_complete`], as Kafka's listener returns.
///
/// The consumer returns no more records of those partitions. It keeps them and their
/// positions, so that the application can still read them, until the application acknowledges
/// the event or the member stops waiting for it, as [`MemberEvent::RevocationTimedOut`]
/// describes. In the second case the consumer forgets the partitions without an event of its
/// own, so they leave [`ClassicConsumer::assignment`].
///
/// [`ClassicConsumer::revocation_complete`]: crate::consumer::classic::ClassicConsumer::revocation_complete
/// [`ClassicConsumer::assignment`]: crate::consumer::classic::ClassicConsumer::assignment
/// [`MemberEvent::RevocationTimedOut`]: crate::consumer::member::MemberEvent::RevocationTimedOut
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum ConsumerEvent {
    /// The consumer gives up these partitions, and still owns them in its generation.
    PartitionsRevoked(BTreeSet<Partition>),
    /// The consumer gave up these partitions after it left its generation, so another member
    /// may own them already.
    PartitionsLost(BTreeSet<Partition>),
    /// The consumer received an assignment. `added` holds the partitions that it did not own
    /// before.
    PartitionsAssigned {
        added: BTreeSet<Partition>,
        assignment: BTreeSet<Partition>,
    },
    /// The commit `handle` of `offsets` ended. Kafka calls the `OffsetCommitCallback` of an
    /// asynchronous commit, and returns from a synchronous one.
    CommitCompleted {
        handle: CommitHandle,
        offsets: BTreeMap<Partition, OffsetAndMetadata>,
        result: Result<(), Error>,
    },
    /// The lookup `handle` of committed offsets ended, with the committed offset of each
    /// partition, or `None` for a partition without one.
    Committed {
        handle: CommittedHandle,
        result: Result<BTreeMap<Partition, Option<OffsetAndMetadata>>, Error>,
    },
}
