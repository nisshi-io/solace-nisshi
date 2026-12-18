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

use std::assert_matches;

use super::*;

#[test]
fn offset_round_trips_through_librdkafkas_numbers() {
    for offset in [
        Offset::Beginning,
        Offset::End,
        Offset::Stored,
        Offset::Invalid,
        Offset::Offset(0),
        Offset::Offset(123),
        Offset::OffsetTail(1),
        Offset::OffsetTail(10),
    ] {
        let raw = offset.to_raw().unwrap();
        assert_eq!(offset, Offset::from_raw(raw), "{raw}");
    }

    assert_eq!(Some(-2), Offset::Beginning.to_raw());
    assert_eq!(Some(-1), Offset::End.to_raw());
    assert_eq!(Some(-1000), Offset::Stored.to_raw());
    assert_eq!(Some(-1001), Offset::Invalid.to_raw());
    assert_eq!(Some(-2010), Offset::OffsetTail(10).to_raw());
    assert_eq!(Offset::OffsetTail(10), Offset::from_raw(-2010));
}

#[test]
fn offset_without_a_raw_number_is_refused() {
    assert_eq!(None, Offset::Offset(-5).to_raw());
    assert_eq!(None, Offset::OffsetTail(0).to_raw());
    assert_eq!(None, Offset::OffsetTail(-1).to_raw());
    assert_eq!(None, Offset::OffsetTail(i64::MAX).to_raw());
    // librdkafka reads its tail base itself as a tail of 0, which no offset can write.
    assert_eq!(Offset::OffsetTail(0), Offset::from_raw(-2000));
    assert_eq!(Offset::Offset(0), Offset::from_raw(0));

    let mut list = TopicPartitionList::new();
    assert_matches!(
        list.add_partition_offset("orders", 0, Offset::Offset(-5)),
        Err(KafkaError::SetPartitionOffset(
            RDKafkaErrorCode::InvalidArgument
        ))
    );
    // librdkafka adds the partition before it refuses the offset.
    assert_eq!(1, list.count());
    assert_eq!(Offset::Invalid, list.elements()[0].offset());
}

#[test]
fn set_partition_offset_of_an_absent_partition_is_unknown() {
    let mut list = TopicPartitionList::new();
    _ = list.add_partition("orders", 0);

    assert_matches!(
        list.set_partition_offset("orders", 1, Offset::End),
        Err(KafkaError::SetPartitionOffset(
            RDKafkaErrorCode::UnknownPartition
        ))
    );
    list.set_partition_offset("orders", 0, Offset::End).unwrap();
    assert_eq!(
        Some(Offset::End),
        list.find_partition("orders", 0)
            .map(|element| element.offset())
    );
}

#[test]
fn element_of_add_partition_changes() {
    let mut list = TopicPartitionList::new();
    let mut element = list.add_partition("orders", 3);
    assert_matches!(
        element.set_offset(Offset::Offset(-7)),
        Err(KafkaError::SetPartitionOffset(
            RDKafkaErrorCode::InvalidArgument
        ))
    );
    element.set_offset(Offset::Offset(7)).unwrap();
    element.set_metadata("checkpoint");

    let element = list.find_partition("orders", 3).unwrap();
    assert_eq!(Offset::Offset(7), element.offset());
    assert_eq!("checkpoint", element.metadata());
    assert_matches!(element.error(), Ok(()));
}

#[test]
fn element_of_a_shared_borrow_does_not_change() {
    let mut list = TopicPartitionList::new();
    _ = list.add_partition("orders", 0);

    let mut elements = list.elements();
    assert_matches!(
        elements[0].set_offset(Offset::Offset(1)),
        Err(KafkaError::SetPartitionOffset(
            RDKafkaErrorCode::InvalidArgument
        ))
    );
    assert_eq!(Offset::Invalid, list.elements()[0].offset());
}

#[test]
#[should_panic(expected = "can't change")]
fn metadata_of_a_shared_borrow_panics() {
    let mut list = TopicPartitionList::new();
    _ = list.add_partition("orders", 0);
    list.elements()[0].set_metadata("checkpoint");
}

#[test]
fn set_all_offsets_refuses_an_offset_without_a_raw_number_and_changes_none() {
    let mut list = TopicPartitionList::new();
    list.add_partition_range("orders", 0, 2);
    assert_eq!(3, list.count());

    assert!(list.set_all_offsets(Offset::Offset(-1)).is_err());
    assert!(
        list.elements()
            .iter()
            .all(|element| element.offset() == Offset::Invalid)
    );

    list.set_all_offsets(Offset::Beginning).unwrap();
    assert!(
        list.elements()
            .iter()
            .all(|element| element.offset() == Offset::Beginning)
    );
}

#[test]
fn lists_are_equal_whatever_their_order() {
    let mut first = TopicPartitionList::new();
    first
        .add_partition_offset("orders", 0, Offset::Offset(1))
        .unwrap();
    first
        .add_partition_offset("orders", 1, Offset::End)
        .unwrap();

    let mut second = TopicPartitionList::new();
    second
        .add_partition_offset("orders", 1, Offset::End)
        .unwrap();
    second
        .add_partition_offset("orders", 0, Offset::Offset(1))
        .unwrap();
    assert_eq!(first, second);

    second
        .set_partition_offset("orders", 1, Offset::Beginning)
        .unwrap();
    assert_ne!(first, second);

    assert_eq!(
        first,
        TopicPartitionList::from_topic_map(&first.to_topic_map()).unwrap()
    );
}

fn list(partitions: &[i32]) -> TopicPartitionList {
    let mut list = TopicPartitionList::new();
    for partition in partitions {
        _ = list.add_partition("orders", *partition);
    }
    list
}

#[test]
fn list_with_a_duplicate_differs_from_a_list_without_it_both_ways() {
    assert_ne!(list(&[0, 0]), list(&[0, 1]));
    assert_ne!(list(&[0, 1]), list(&[0, 0]));
}

#[test]
fn lists_with_the_same_duplicates_are_equal_whatever_their_order() {
    assert_eq!(list(&[0, 1, 0]), list(&[0, 0, 1]));
    assert_eq!(list(&[0, 0, 1]), list(&[1, 0, 0]));
}

#[test]
fn subscription_topic_has_no_partition() {
    let mut list = TopicPartitionList::new();
    _ = list.add_topic_unassigned("orders");
    assert_eq!(-1, list.elements()[0].partition());
    assert_eq!(1, list.elements_for_topic("orders").len());
    assert!(list.elements_for_topic("payments").is_empty());
}

#[test]
fn partitions_convert_both_ways() {
    let partitions = [Partition::new("orders", 1), Partition::new("payments", 0)];
    let mut list = TopicPartitionList::of_partitions(&partitions);

    list.set_offset_and_metadata(&partitions[0], Offset::Offset(4), "m");
    list.set_error_at(1, Some(RDKafkaErrorCode::State));

    let entries = list
        .entries()
        .map(|(partition, offset, metadata)| (partition, offset, metadata.to_owned()))
        .collect::<Vec<_>>();
    assert_eq!(
        vec![
            (partitions[0].clone(), Offset::Offset(4), "m".to_owned()),
            (partitions[1].clone(), Offset::Invalid, String::new()),
        ],
        entries
    );
    assert_matches!(
        list.find_partition("payments", 0).unwrap().error(),
        Err(KafkaError::OffsetFetch(RDKafkaErrorCode::State))
    );
    assert_matches!(list.find_partition("orders", 1).unwrap().error(), Ok(()));
}
