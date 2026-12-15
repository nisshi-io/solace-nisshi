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

use bytes::{Buf as _, Bytes};
use tracing::instrument;

use crate::{
    Error, MetadataResponse,
    consumer::{ConsumerAssignor, TopicPartition},
    join_group_response::JoinGroupResponseMember,
    sync_group_request::SyncGroupRequestAssignment,
};

use super::sticky_assignment::{DEFAULT_GENERATION, StickyAssignment, StickyGroup};

/// Kafka's eager `sticky` assignor: a balanced assignment that keeps as many partitions as it
/// can with their previous owners.
///
/// Each member sends its previous assignment and generation in the user data of its
/// subscription, as `StickyUserData`, because an eager member revokes its partitions before
/// it joins.
///
/// This is Kafka's [`StickyAssignor`].
///
/// [`StickyAssignor`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/StickyAssignor.java
#[derive(Clone, Default, Eq, Hash, Debug, Ord, PartialEq, PartialOrd)]
pub struct StickyAssignor;

impl ConsumerAssignor for StickyAssignor {
    #[instrument(skip(members, metadata))]
    fn assign(
        &self,
        members: &[JoinGroupResponseMember],
        metadata: &MetadataResponse,
    ) -> Result<Vec<SyncGroupRequestAssignment>, Error> {
        let group = StickyGroup::new(members, metadata, |subscription| {
            let user_data = subscription
                .user_data
                .clone()
                .map(StickyUserData::decode)
                .unwrap_or_default();
            (user_data.partitions, user_data.generation)
        })?;

        let assignment = StickyAssignment::build(&group)?.assignment;
        super::log_assignment("sticky", &assignment);
        super::sync_group_assignments(assignment)
    }
}

/// The user data that a member of a `sticky` group sends in its subscription: the partitions it
/// owned and the generation in which it owned them.
///
/// Kafka writes [version 1] of this data, and reads version 0, which has no generation.
///
/// [version 1]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/StickyAssignor.java#L184-L194
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct StickyUserData {
    partitions: Vec<TopicPartition>,
    generation: Option<i32>,
}

impl StickyUserData {
    /// Decodes the user data as Kafka's [`deserializeTopicPartitionAssignment`] does.
    ///
    /// Kafka reads version 1 first and version 0 when that fails. When both fail, Kafka treats
    /// the member as one that owns nothing, in generation -1, instead of rejecting the group.
    ///
    /// [`deserializeTopicPartitionAssignment`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/StickyAssignor.java#L247-L274
    fn decode(encoded: Bytes) -> Self {
        if !encoded.has_remaining() {
            return Self::default();
        }

        Self::decode_version(encoded.clone(), true)
            .or_else(|| Self::decode_version(encoded, false))
            .unwrap_or(Self {
                partitions: Vec::new(),
                generation: Some(DEFAULT_GENERATION),
            })
    }

    fn decode_version(mut encoded: Bytes, has_generation: bool) -> Option<Self> {
        let topics = usize::try_from(read_i32(&mut encoded)?).ok()?;
        let mut partitions = Vec::new();

        for _ in 0..topics {
            let length = usize::try_from(read_i16(&mut encoded)?).ok()?;
            if encoded.remaining() < length {
                return None;
            }
            let topic = String::from_utf8(encoded.split_to(length).to_vec()).ok()?;

            let count = usize::try_from(read_i32(&mut encoded)?).ok()?;
            let mut indexes = Vec::new();
            for _ in 0..count {
                indexes.push(read_i32(&mut encoded)?);
            }

            partitions.push(TopicPartition {
                topic,
                partitions: indexes,
            });
        }

        let generation = if has_generation {
            Some(read_i32(&mut encoded)?)
        } else {
            None
        };

        Some(Self {
            partitions,
            generation,
        })
    }
}

fn read_i32(encoded: &mut Bytes) -> Option<i32> {
    (encoded.remaining() >= 4).then(|| encoded.get_i32())
}

fn read_i16(encoded: &mut Bytes) -> Option<i16> {
    (encoded.remaining() >= 2).then(|| encoded.get_i16())
}

#[cfg(test)]
mod tests {
    use bytes::{BufMut as _, BytesMut};

    use super::*;

    #[test]
    fn version_0_user_data_has_no_generation() {
        let mut encoded = BytesMut::new();
        encoded.put_i32(1);
        encoded.put_i16(2);
        encoded.put_slice(b"t0");
        encoded.put_i32(1);
        encoded.put_i32(3);

        assert_eq!(
            StickyUserData {
                partitions: vec![TopicPartition {
                    topic: "t0".into(),
                    partitions: vec![3],
                }],
                generation: None,
            },
            StickyUserData::decode(encoded.freeze())
        );
    }

    #[test]
    fn unreadable_user_data_owns_nothing_in_the_default_generation() {
        assert_eq!(
            StickyUserData {
                partitions: Vec::new(),
                generation: Some(DEFAULT_GENERATION),
            },
            StickyUserData::decode(Bytes::from_static(&[0xff, 0xff, 0xff, 0xff, 0x00]))
        );
    }

    #[test]
    fn empty_user_data_owns_nothing() {
        assert_eq!(
            StickyUserData::default(),
            StickyUserData::decode(Bytes::new())
        );
    }
}
