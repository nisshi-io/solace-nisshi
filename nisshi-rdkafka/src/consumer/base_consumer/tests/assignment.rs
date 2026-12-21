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

//! Subscriptions, manual assignments and seeks of a consumer without a broker.

use super::*;

fn assign_orders_0(consumer: &BaseConsumer<Recorder>) {
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset("orders", 0, Offset::Offset(0))
        .unwrap();
    consumer.assign(&assignment).unwrap();
}

#[test]
fn empty_subscription_without_a_group_is_refused_and_keeps_the_assignment() {
    let consumer = consumer();
    assign_orders_0(&consumer);

    assert_matches!(consumer.subscribe(&[]), Err(KafkaError::Subscription(_)));
    assert_eq!(
        partitions(&[0]),
        consumer
            .assignment()
            .unwrap()
            .entries()
            .map(|(partition, _, _)| partition)
            .collect::<BTreeSet<_>>()
    );
}

#[test]
fn each_element_of_a_seek_reports_its_own_outcome() {
    let consumer = consumer();
    assign_orders_0(&consumer);

    // `add_partition_offset` would set the offset of the first element of the partition.
    let mut seeks = TopicPartitionList::new();
    seeks
        .add_partition("orders", 0)
        .set_offset(Offset::Stored)
        .unwrap();
    seeks
        .add_partition("orders", 0)
        .set_offset(Offset::Offset(0))
        .unwrap();

    let sought = consumer.seek_partitions(seeks, Duration::ZERO).unwrap();
    let elements = sought.elements();
    assert_matches!(elements[0].error(), Err(_));
    assert_matches!(elements[1].error(), Ok(()));
}

#[test]
fn retried_seek_that_succeeds_clears_its_error() {
    let consumer = consumer();
    assign_orders_0(&consumer);

    let mut seeks = TopicPartitionList::new();
    seeks
        .add_partition_offset("orders", 0, Offset::Stored)
        .unwrap();
    let mut sought = consumer.seek_partitions(seeks, Duration::ZERO).unwrap();
    assert_matches!(sought.elements()[0].error(), Err(_));

    sought
        .set_partition_offset("orders", 0, Offset::Offset(0))
        .unwrap();
    let retried = consumer.seek_partitions(sought, Duration::ZERO).unwrap();
    assert_matches!(retried.elements()[0].error(), Ok(()));
}

#[test]
fn incremental_assignment_keeps_the_position_of_a_partition_already_assigned() {
    let consumer = consumer();
    assign_orders_0(&consumer);
    consumer
        .seek("orders", 0, Offset::Offset(10), Duration::ZERO)
        .unwrap();

    consumer.incremental_assign(&orders(1, 0)).unwrap();

    let positions = consumer.position().unwrap();
    assert_eq!(
        Offset::Offset(10),
        positions.find_partition("orders", 0).unwrap().offset()
    );
}

#[test]
fn unassign_that_succeeds_clears_the_loss_of_the_assignment() {
    let consumer = consumer();
    assign_orders_0(&consumer);
    consumer
        .inner
        .assignment_lost
        .store(true, Ordering::Release);

    consumer.unassign().unwrap();

    assert!(!consumer.assignment_lost());
}

#[test]
fn unassign_that_fails_keeps_the_loss_of_the_assignment() {
    let consumer = consumer();
    assign_orders_0(&consumer);
    consumer
        .inner
        .assignment_lost
        .store(true, Ordering::Release);
    let native = Arc::clone(&consumer.inner.consumer);
    _ = consumer
        .block_on(async move { native.close(Duration::ZERO).await })
        .unwrap();

    assert_matches!(consumer.unassign(), Err(_));
    assert!(consumer.assignment_lost());
}
