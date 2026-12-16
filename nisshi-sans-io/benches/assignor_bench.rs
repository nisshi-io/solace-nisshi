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

//! A benchmark of the `cooperative-sticky` assignor on a group that makes its reassignment
//! work hard.

use std::hint::black_box;

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use nisshi_sans_io::{
    Error, MetadataResponse,
    consumer::{
        Assignor, ConsumerAssignor as _, ConsumerProtocolSubscription, MemberMetadata,
        TopicPartition,
    },
    join_group_response::JoinGroupResponseMember,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
};

/// The number of members that subscribe to each topic.
const SUBSCRIBERS: i32 = 80;

/// Returns a group in which each member subscribes to one of three topics, [`SUBSCRIBERS`]
/// members each, in generation 1. One member owns the only partition of `x`. Each member of `y` owns two of its
/// partitions, and so does each member of `z` but its last, which owns none. The members of `y`
/// are balanced and those of `z` are not, so the reassignment visits every partition of `y`
/// before it can move one of `z`.
fn disjoint_subscriptions() -> Result<(Vec<JoinGroupResponseMember>, MetadataResponse), Error> {
    let topics = [
        ("x", 1),
        ("y", 2 * SUBSCRIBERS),
        ("z", 2 * (SUBSCRIBERS - 1)),
    ];

    let metadata = MetadataResponse::default().topics(Some(
        topics
            .iter()
            .map(|(topic, partitions)| {
                MetadataResponseTopic::default()
                    .name(Some((*topic).to_owned()))
                    .partitions(Some(
                        (0..*partitions)
                            .map(|partition| {
                                MetadataResponsePartition::default().partition_index(partition)
                            })
                            .collect(),
                    ))
            })
            .collect(),
    ));

    let mut members = Vec::new();
    for (position, (topic, _)) in topics.iter().enumerate() {
        for index in 0..SUBSCRIBERS {
            let owned = match position {
                0 if index == 0 => vec![0],
                1 => vec![2 * index, 2 * index + 1],
                2 if index < SUBSCRIBERS - 1 => vec![2 * index, 2 * index + 1],
                _ => vec![],
            };
            let subscription = Bytes::try_from(
                &MemberMetadata::default()
                    .version(ConsumerProtocolSubscription::V3)
                    .subscription(
                        ConsumerProtocolSubscription::default()
                            .topics([(*topic).to_owned()])
                            .owned_partitions(
                                [TopicPartition {
                                    topic: (*topic).to_owned(),
                                    partitions: owned,
                                }]
                                .into_iter(),
                            )
                            .generation_id(Some(1)),
                    ),
            )?;
            members.push(
                JoinGroupResponseMember::default()
                    .member_id(format!("{topic}-{index:03}"))
                    .metadata(subscription),
            );
        }
    }

    Ok((members, metadata))
}

fn cooperative_sticky_disjoint_subscriptions(c: &mut Criterion) {
    let (members, metadata) = match disjoint_subscriptions() {
        Ok(group) => group,
        Err(error) => panic!("the group did not encode: {error}"),
    };
    // A benchmark of an assignment that fails at once would measure nothing.
    if let Err(error) = Assignor::CooperativeSticky.assign(&members, &metadata) {
        panic!("the assignor failed: {error}");
    }

    _ = c.bench_function("cooperative_sticky_disjoint_subscriptions", |b| {
        b.iter(|| Assignor::CooperativeSticky.assign(black_box(&members), black_box(&metadata)))
    });
}

criterion_group!(benches, cooperative_sticky_disjoint_subscriptions);
criterion_main!(benches);
