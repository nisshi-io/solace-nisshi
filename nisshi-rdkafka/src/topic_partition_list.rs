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

//! Lists of topics and partitions with offsets, as rust-rdkafka's
//! `rdkafka::topic_partition_list` offers them.

use std::{collections::HashMap, fmt};

use nisshi_client::consumer::Partition;

use crate::{
    error::{KafkaError, KafkaResult},
    types::RDKafkaErrorCode,
};

/// The partition of an element that names a topic without a partition.
const PARTITION_UNASSIGNED: i32 = -1;

const OFFSET_BEGINNING: i64 = -2;
const OFFSET_END: i64 = -1;
const OFFSET_STORED: i64 = -1000;
const OFFSET_INVALID: i64 = -1001;
const OFFSET_TAIL_BASE: i64 = -2000;

/// A Kafka offset, or one of librdkafka's logical offsets.
///
/// Kafka's Java consumer has no logical offsets. [`Consumer`][`crate::consumer::Consumer`]
/// maps [`Offset::Beginning`] and [`Offset::End`] to a seek to the beginning or the end, and
/// [`Offset::Stored`] and [`Offset::Invalid`] in an assignment to the committed offset. It
/// refuses [`Offset::OffsetTail`], because the Java consumer can't seek relative to the end.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Offset {
    /// The first offset of the partition.
    Beginning,
    /// The offset after the last record of the partition.
    End,
    /// The committed offset.
    Stored,
    /// No offset.
    Invalid,
    /// An offset, which is not negative.
    Offset(i64),
    /// The offset this many records before the end, which is positive.
    OffsetTail(i64),
}

impl Offset {
    /// Returns the offset of librdkafka's number `raw_offset`.
    pub fn from_raw(raw_offset: i64) -> Self {
        match raw_offset {
            OFFSET_BEGINNING => Self::Beginning,
            OFFSET_END => Self::End,
            OFFSET_STORED => Self::Stored,
            OFFSET_INVALID => Self::Invalid,
            raw if raw <= OFFSET_TAIL_BASE => Self::OffsetTail(OFFSET_TAIL_BASE - raw),
            raw => Self::Offset(raw),
        }
    }

    /// Returns librdkafka's number for this offset, or `None` for a negative
    /// [`Offset::Offset`] or an [`Offset::OffsetTail`] that is not positive.
    pub fn to_raw(self) -> Option<i64> {
        match self {
            Self::Beginning => Some(OFFSET_BEGINNING),
            Self::End => Some(OFFSET_END),
            Self::Stored => Some(OFFSET_STORED),
            Self::Invalid => Some(OFFSET_INVALID),
            Self::Offset(offset) if offset >= 0 => Some(offset),
            Self::OffsetTail(tail) if tail > 0 => OFFSET_TAIL_BASE.checked_sub(tail),
            Self::Offset(_) | Self::OffsetTail(_) => None,
        }
    }
}

/// The content of one element of a [`TopicPartitionList`].
#[derive(Clone, Debug, PartialEq, Eq)]
struct ElementData {
    topic: String,
    partition: i32,
    offset: Offset,
    metadata: String,
    error: Option<RDKafkaErrorCode>,
}

/// How a [`TopicPartitionListElem`] reaches its data.
#[derive(Debug)]
enum Access<'a> {
    /// From a shared borrow of the list: the element can't change.
    Shared(&'a ElementData),
    /// From an exclusive borrow of the list.
    Exclusive(&'a mut ElementData),
}

/// One element of a [`TopicPartitionList`].
///
/// An element that [`TopicPartitionList::add_partition`] or
/// [`TopicPartitionList::add_topic_unassigned`] returns can change. An element of
/// [`TopicPartitionList::elements`] or [`TopicPartitionList::find_partition`] borrows the list
/// as shared, so it can't: change it with [`TopicPartitionList::set_partition_offset`] or
/// [`TopicPartitionList::set_all_offsets`].
pub struct TopicPartitionListElem<'a> {
    access: Access<'a>,
}

impl TopicPartitionListElem<'_> {
    fn data(&self) -> &ElementData {
        match &self.access {
            Access::Shared(data) => data,
            Access::Exclusive(data) => data,
        }
    }

    /// Returns the topic.
    pub fn topic(&self) -> &str {
        &self.data().topic
    }

    /// Returns the error of this partition, which a seek or a lookup of committed offsets
    /// sets.
    pub fn error(&self) -> KafkaResult<()> {
        self.data()
            .error
            .map_or(Ok(()), |code| Err(KafkaError::OffsetFetch(code)))
    }

    /// Returns the partition.
    pub fn partition(&self) -> i32 {
        self.data().partition
    }

    /// Returns the offset.
    pub fn offset(&self) -> Offset {
        self.data().offset
    }

    /// Sets the offset. Returns [`KafkaError::SetPartitionOffset`] for an offset that
    /// [`Offset::to_raw`] can't represent, or for an element of a shared borrow of the list.
    pub fn set_offset(&mut self, offset: Offset) -> KafkaResult<()> {
        match (&mut self.access, offset.to_raw()) {
            (Access::Exclusive(data), Some(_)) => {
                data.offset = offset;
                Ok(())
            }
            _ => Err(KafkaError::SetPartitionOffset(
                RDKafkaErrorCode::InvalidArgument,
            )),
        }
    }

    /// Returns the metadata that a commit stores with the offset.
    pub fn metadata(&self) -> &str {
        &self.data().metadata
    }

    /// Sets the metadata that a commit stores with the offset.
    ///
    /// Panics for an element of a shared borrow of the list, which can't change. rust-rdkafka
    /// changes such an element through its pointer into librdkafka's list.
    pub fn set_metadata<M>(&mut self, metadata: M)
    where
        M: AsRef<str>,
    {
        match &mut self.access {
            Access::Exclusive(data) => metadata.as_ref().clone_into(&mut data.metadata),
            Access::Shared(_) => panic!(
                "the element of a shared borrow of its list can't change: set the metadata on \
                 the element that add_partition returns"
            ),
        }
    }
}

impl PartialEq for TopicPartitionListElem<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.topic() == other.topic()
            && self.partition() == other.partition()
            && self.offset() == other.offset()
            && self.metadata() == other.metadata()
    }
}

impl fmt::Debug for TopicPartitionListElem<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TopicPartitionListElem")
            .field("topic", &self.topic())
            .field("partition", &self.partition())
            .field("offset", &self.offset())
            .field("metadata", &self.metadata())
            .field("error", &self.error())
            .finish()
    }
}

/// A list of topics and partitions, each with an offset, metadata and an error.
///
/// As in librdkafka, the list keeps the order in which the elements were added, and may hold
/// a partition more than once.
#[derive(Clone, Default)]
pub struct TopicPartitionList {
    elements: Vec<ElementData>,
}

impl TopicPartitionList {
    /// Returns an empty list.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns an empty list with room for `capacity` elements.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            elements: Vec::with_capacity(capacity),
        }
    }

    /// Returns a list of the partitions of `topic_map`, with their offsets.
    pub fn from_topic_map(topic_map: &HashMap<(String, i32), Offset>) -> KafkaResult<Self> {
        let mut list = Self::with_capacity(topic_map.len());
        for ((topic, partition), offset) in topic_map {
            list.add_partition_offset(topic, *partition, *offset)?;
        }
        Ok(list)
    }

    /// Returns the number of elements.
    pub fn count(&self) -> usize {
        self.elements.len()
    }

    /// Returns the number of elements that the list holds without growing.
    pub fn capacity(&self) -> usize {
        self.elements.capacity()
    }

    /// Adds `topic` without a partition, as a subscription names it.
    pub fn add_topic_unassigned<'a>(&'a mut self, topic: &str) -> TopicPartitionListElem<'a> {
        self.add_partition(topic, PARTITION_UNASSIGNED)
    }

    /// Adds `partition` of `topic`, without an offset.
    pub fn add_partition<'a>(
        &'a mut self,
        topic: &str,
        partition: i32,
    ) -> TopicPartitionListElem<'a> {
        self.elements.push(ElementData {
            topic: topic.to_owned(),
            partition,
            offset: Offset::Invalid,
            metadata: String::new(),
            error: None,
        });

        let index = self.elements.len() - 1;
        TopicPartitionListElem {
            access: Access::Exclusive(&mut self.elements[index]),
        }
    }

    /// Adds the partitions `start_partition` to `stop_partition` of `topic`, both included.
    pub fn add_partition_range(&mut self, topic: &str, start_partition: i32, stop_partition: i32) {
        for partition in start_partition..=stop_partition {
            _ = self.add_partition(topic, partition);
        }
    }

    /// Sets the offset of `partition` of `topic`. Returns
    /// [`KafkaError::SetPartitionOffset`] with [`RDKafkaErrorCode::UnknownPartition`] when the
    /// list does not hold the partition, and with [`RDKafkaErrorCode::InvalidArgument`] for an
    /// offset that [`Offset::to_raw`] can't represent.
    pub fn set_partition_offset(
        &mut self,
        topic: &str,
        partition: i32,
        offset: Offset,
    ) -> KafkaResult<()> {
        if offset.to_raw().is_none() {
            return Err(KafkaError::SetPartitionOffset(
                RDKafkaErrorCode::InvalidArgument,
            ));
        }

        let element = self
            .elements
            .iter_mut()
            .find(|element| element.topic == topic && element.partition == partition)
            .ok_or(KafkaError::SetPartitionOffset(
                RDKafkaErrorCode::UnknownPartition,
            ))?;
        element.offset = offset;
        Ok(())
    }

    /// Adds `partition` of `topic` with `offset`. The partition is added also when the offset
    /// is refused, as librdkafka does.
    pub fn add_partition_offset(
        &mut self,
        topic: &str,
        partition: i32,
        offset: Offset,
    ) -> KafkaResult<()> {
        _ = self.add_partition(topic, partition);
        self.set_partition_offset(topic, partition, offset)
    }

    /// Returns the first element of `partition` of `topic`.
    pub fn find_partition(
        &self,
        topic: &str,
        partition: i32,
    ) -> Option<TopicPartitionListElem<'_>> {
        self.elements
            .iter()
            .find(|element| element.topic == topic && element.partition == partition)
            .map(|element| TopicPartitionListElem {
                access: Access::Shared(element),
            })
    }

    /// Sets the offset of every element. Returns [`KafkaError::SetPartitionOffset`] for an
    /// offset that [`Offset::to_raw`] can't represent, and then changes none.
    pub fn set_all_offsets(&mut self, offset: Offset) -> KafkaResult<()> {
        if offset.to_raw().is_none() {
            return Err(KafkaError::SetPartitionOffset(
                RDKafkaErrorCode::InvalidArgument,
            ));
        }

        for element in &mut self.elements {
            element.offset = offset;
        }
        Ok(())
    }

    /// Returns the elements, in the order in which they were added.
    pub fn elements(&self) -> Vec<TopicPartitionListElem<'_>> {
        self.elements
            .iter()
            .map(|element| TopicPartitionListElem {
                access: Access::Shared(element),
            })
            .collect()
    }

    /// Returns the elements of `topic`, in the order in which they were added.
    pub fn elements_for_topic<'a>(&'a self, topic: &str) -> Vec<TopicPartitionListElem<'a>> {
        self.elements
            .iter()
            .filter(|element| element.topic == topic)
            .map(|element| TopicPartitionListElem {
                access: Access::Shared(element),
            })
            .collect()
    }

    /// Returns the offset of each partition.
    pub fn to_topic_map(&self) -> HashMap<(String, i32), Offset> {
        self.elements
            .iter()
            .map(|element| ((element.topic.clone(), element.partition), element.offset))
            .collect()
    }

    /// Returns a list of `partitions`, without offsets.
    pub(crate) fn of_partitions<'a>(partitions: impl IntoIterator<Item = &'a Partition>) -> Self {
        let mut list = Self::new();
        for partition in partitions {
            _ = list.add_partition(&partition.topic, partition.index);
        }
        list
    }

    /// Returns the partition of each element, with its offset and metadata.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (Partition, Offset, &str)> {
        self.elements.iter().map(|element| {
            (
                Partition::new(element.topic.clone(), element.partition),
                element.offset,
                element.metadata.as_str(),
            )
        })
    }

    /// Sets the offset and metadata of each element of `partition`, and clears its error, as
    /// librdkafka's successful lookup does.
    pub(crate) fn set_offset_and_metadata(
        &mut self,
        partition: &Partition,
        offset: Offset,
        metadata: &str,
    ) {
        for element in self.matching(partition) {
            element.offset = offset;
            metadata.clone_into(&mut element.metadata);
            element.error = None;
        }
    }

    /// Sets the error of the element at `index`, the position of its partition in
    /// [`TopicPartitionList::entries`]; `None` clears it. Each element reports its own call,
    /// as librdkafka's `rd_kafka_seek_partitions` does, so a partition that the list holds
    /// twice can have two outcomes.
    pub(crate) fn set_error_at(&mut self, index: usize, error: Option<RDKafkaErrorCode>) {
        if let Some(element) = self.elements.get_mut(index) {
            element.error = error;
        }
    }

    fn matching<'a>(
        &'a mut self,
        partition: &'a Partition,
    ) -> impl Iterator<Item = &'a mut ElementData> {
        self.elements.iter_mut().filter(move |element| {
            element.topic == partition.topic && element.partition == partition.index
        })
    }
}

/// Two lists are equal when each element of one equals a different element of the other,
/// whatever their order. rust-rdkafka 0.38 compares each element with the first element of the
/// other list that has its topic and partition, so with a duplicate partition its `eq` can hold
/// one way and fail the other. This `eq` matches each element at most once, so it is symmetric.
impl PartialEq for TopicPartitionList {
    fn eq(&self, other: &Self) -> bool {
        if self.count() != other.count() {
            return false;
        }

        let theirs = other.elements();
        let mut matched = vec![false; theirs.len()];
        self.elements().iter().all(|element| {
            let found = theirs
                .iter()
                .zip(&matched)
                .position(|(candidate, used)| !used && candidate == element);
            found.is_some_and(|index| {
                matched[index] = true;
                true
            })
        })
    }
}

impl fmt::Debug for TopicPartitionList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.elements()).finish()
    }
}

#[cfg(test)]
mod tests;
