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

/// The generation of a consumer group that a member is in: the generation id, the member's id
/// in it, and the name of the assignor that the coordinator chose for it.
///
/// This is Kafka's [`Generation`].
///
/// [`Generation`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1586-L1618
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct Generation {
    pub generation_id: i32,
    pub member_id: String,
    pub protocol_name: Option<String>,
}

impl Generation {
    /// The generation of a member that has not joined the group.
    pub const NONE: Self = Self {
        generation_id: -1,
        member_id: String::new(),
        protocol_name: None,
    };

    /// Returns whether a member in this generation has lost its partitions, because it has no
    /// generation id or no member id.
    ///
    /// Kafka's [`onJoinPrepare`] and [`onLeavePrepare`] use this test.
    ///
    /// [`onJoinPrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L773-L783
    /// [`onLeavePrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L841-L868
    pub(super) fn partitions_are_lost(&self) -> bool {
        self.generation_id == Self::NONE.generation_id || self.member_id.is_empty()
    }
}

impl Default for Generation {
    fn default() -> Self {
        Self::NONE
    }
}
