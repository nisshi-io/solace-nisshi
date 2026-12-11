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

//! Compares each client assignor with Apache Kafka's, on the cases in
//! `assignor/java-assignments.txt`. `client-diff assignor-oracle` (in `compat/client-diff/tool`)
//! writes that file with Kafka 3.9.1's own assignors.
//!
//! The range and round-robin assignors must give Kafka's assignment exactly. The sticky
//! assignors must give an assignment with the same properties as Kafka's, because Kafka breaks
//! ties between members in `HashMap` order, and these assignors break them in member id order.

use std::{
    assert_matches,
    collections::{BTreeMap, BTreeSet},
    fmt::Write as _,
};

use bytes::Bytes;
use nisshi_sans_io::{
    MetadataResponse,
    consumer::{
        Assignor, ConsumerAssignor as _, ConsumerProtocolSubscription, MemberAssignment,
        MemberMetadata,
    },
    join_group_response::JoinGroupResponseMember,
    metadata_response::{MetadataResponsePartition, MetadataResponseTopic},
};

const JAVA_ASSIGNMENTS: &str = include_str!("assignor/java-assignments.txt");

/// A partition, written as Kafka's `TopicPartition.toString` writes it: `topic-partition`.
type Partition = String;

/// A partition that `cooperative-sticky` gives at once in an ordered case where Kafka withholds
/// it. The member is the partition's only latest claimant. Kafka withholds the partition
/// because its conflict resolution compares one member's generation with another member's
/// subscription generation.
struct LatestClaimCorrection {
    case: &'static str,
    member_id: &'static str,
    partition: &'static str,
}

/// Every [`LatestClaimCorrection`] of `java-assignments.txt`.
const LATEST_CLAIM_CORRECTIONS: &[LatestClaimCorrection] = &[LatestClaimCorrection {
    case: "claims-24",
    member_id: "consumer-3b825",
    partition: "t0-0",
}];

/// One group that Kafka's assignor assigned, with Kafka's answer.
#[derive(Debug, Default)]
struct JavaCase {
    name: String,
    assignor: String,
    topics: Vec<(String, i32)>,
    members: Vec<JoinGroupResponseMember>,
    assignment: BTreeMap<String, BTreeSet<Partition>>,

    /// Whether Kafka visits the members in member id order, as Nisshi does, so that the two
    /// break ties the same way.
    ordered: bool,

    /// Whether Kafka's assignor threw instead of assigning.
    failed: bool,
}

impl JavaCase {
    fn metadata(&self) -> MetadataResponse {
        MetadataResponse::default().topics(Some(
            self.topics
                .iter()
                .map(|(topic, partitions)| {
                    MetadataResponseTopic::default()
                        .name(Some(topic.clone()))
                        .partitions(Some(
                            (0..*partitions)
                                .map(|partition| {
                                    MetadataResponsePartition::default().partition_index(partition)
                                })
                                .collect(),
                        ))
                })
                .collect(),
        ))
    }

    /// Returns the assignment that the Rust assignor of the same name makes, or why it made none.
    fn rust_assignment(&self) -> Result<BTreeMap<String, BTreeSet<Partition>>, String> {
        let assignor = self
            .assignor
            .parse::<Assignor>()
            .map_err(|error| format!("{error:?}"))?;

        let mut assigned = BTreeMap::new();
        for assignment in assignor
            .assign(&self.members, &self.metadata())
            .map_err(|error| format!("{error:?}"))?
        {
            let decoded = MemberAssignment::try_from(assignment.assignment)
                .map_err(|error| format!("{error:?}"))?;

            // A map and a set would hide a member or a partition that the assignment repeats,
            // so each is rejected as it is collected.
            let mut partitions = BTreeSet::new();
            for topic in &decoded.assignment.assigned_partitions {
                for partition in &topic.partitions {
                    let partition = format!("{}-{partition}", topic.topic);
                    if !partitions.insert(partition.clone()) {
                        return Err(format!(
                            "{} is assigned {partition} twice",
                            assignment.member_id
                        ));
                    }
                }
            }

            if assigned
                .insert(assignment.member_id.clone(), partitions)
                .is_some()
            {
                return Err(format!("{} is assigned twice", assignment.member_id));
            }
        }
        Ok(assigned)
    }
}

/// The properties of a sticky assignment that do not depend on how it breaks ties.
#[derive(Debug, Eq, PartialEq)]
struct StickyProperties {
    /// The partition counts of the members, from fewest to most, without the member each
    /// belongs to: a leader that breaks ties in another order can give the extra partition of an
    /// uneven split to another member, so two members may swap counts.
    sizes: Vec<usize>,

    /// How many partitions stay with the member that owns them in the highest generation.
    kept: usize,

    /// How many partitions go to the member that owned them in the generation before the
    /// highest one.
    returned: usize,

    /// How many partitions of a subscribed topic the assignment leaves unassigned.
    unassigned: usize,
}

impl JavaCase {
    /// Returns the partitions that each member says it owns, with the generation in which it
    /// owned them, as Kafka's assignor reads them: from the sticky user data for the eager
    /// `sticky` assignor, and from the subscription for `cooperative-sticky`.
    fn owned(&self) -> BTreeMap<String, (BTreeSet<Partition>, Option<i32>)> {
        self.members
            .iter()
            .map(|member| {
                let subscription = MemberMetadata::try_from(member.metadata.clone())
                    .unwrap()
                    .subscription;

                let owned = if self.assignor == "sticky" {
                    subscription
                        .user_data
                        .map(sticky_user_data)
                        .unwrap_or_default()
                } else {
                    let partitions = subscription
                        .owned_partitions
                        .unwrap_or_default()
                        .iter()
                        .flat_map(|topic| {
                            topic
                                .partitions
                                .iter()
                                .map(|partition| format!("{}-{partition}", topic.topic))
                        })
                        .collect();

                    // A subscription older than version 2 carries the generation in its user
                    // data instead.
                    let generation = subscription
                        .generation_id
                        .filter(|generation| *generation >= 0)
                        .or_else(|| {
                            subscription.user_data.map(|user_data| {
                                user_data.get(..4).map_or(-1, |bytes| {
                                    i32::from_be_bytes(bytes.try_into().unwrap())
                                })
                            })
                        });
                    (partitions, generation)
                };

                (member.member_id.clone(), owned)
            })
            .collect()
    }

    /// Returns the member that owned each partition in the latest generation before the
    /// highest one, as Kafka's `prepopulateCurrentAssignments` works it out. A partition that
    /// two members owned in that generation has no single previous owner, and is left out.
    fn previous_owners(
        owned: &BTreeMap<String, (BTreeSet<Partition>, Option<i32>)>,
    ) -> BTreeMap<Partition, String> {
        let max_generation = owned
            .values()
            .map(|(_, generation)| generation.unwrap_or(-1))
            .max()
            .unwrap_or(-1);

        let mut previous = BTreeMap::<Partition, (i32, Option<String>)>::new();
        for (member_id, (partitions, generation)) in owned {
            let generation = match generation {
                Some(generation) if *generation < max_generation => *generation,
                None if max_generation > -1 => -1,
                _ => continue,
            };

            for partition in partitions {
                let entry = previous
                    .entry(partition.clone())
                    .or_insert((generation, Some(member_id.clone())));
                if generation > entry.0 {
                    *entry = (generation, Some(member_id.clone()));
                } else if generation == entry.0 && entry.1.as_deref() != Some(member_id) {
                    entry.1 = None;
                }
            }
        }

        previous
            .into_iter()
            .filter_map(|(partition, (_, member_id))| {
                member_id.map(|member_id| (partition, member_id))
            })
            .collect()
    }

    /// Returns the topics that each member subscribes to.
    fn subscriptions(&self) -> BTreeMap<String, BTreeSet<String>> {
        self.members
            .iter()
            .map(|member| {
                let topics = MemberMetadata::try_from(member.metadata.clone())
                    .unwrap()
                    .subscription
                    .topics
                    .into_iter()
                    .collect();
                (member.member_id.clone(), topics)
            })
            .collect()
    }

    /// Returns whether `member_id` owns `partition` in the highest generation of any member that
    /// says it owns it.
    fn is_latest_owner(
        owned: &BTreeMap<String, (BTreeSet<Partition>, Option<i32>)>,
        member_id: &str,
        partition: &str,
    ) -> bool {
        let latest = owned
            .values()
            .filter(|(partitions, _)| partitions.contains(partition))
            .map(|(_, generation)| generation.unwrap_or(-1))
            .max();

        owned
            .get(member_id)
            .is_some_and(|(partitions, generation)| {
                partitions.contains(partition) && Some(generation.unwrap_or(-1)) == latest
            })
    }

    /// Returns `expected` with the partitions of [`LATEST_CLAIM_CORRECTIONS`] for this case
    /// added, after checking that each goes to its only latest claimant and that Kafka's own
    /// assignment gave it to nobody.
    fn with_latest_claim_corrections(
        &self,
        expected: &BTreeMap<String, BTreeSet<Partition>>,
    ) -> Result<BTreeMap<String, BTreeSet<Partition>>, String> {
        let owned = self.owned();
        let given_by_kafka = self.assignment.values().flatten().collect::<BTreeSet<_>>();
        let mut corrected = expected.clone();

        for LatestClaimCorrection {
            member_id,
            partition,
            ..
        } in LATEST_CLAIM_CORRECTIONS
            .iter()
            .filter(|correction| correction.case == self.name)
        {
            if !Self::only_latest_claimant(&owned, member_id, partition) {
                return Err(format!(
                    "the correction gives {partition} to {member_id}, which is not its only \
                     latest claimant"
                ));
            }
            if given_by_kafka.iter().any(|given| given == partition) {
                return Err(format!(
                    "the correction gives {partition}, which Kafka gave"
                ));
            }
            _ = corrected
                .entry((*member_id).to_owned())
                .or_default()
                .insert((*partition).to_owned());
        }

        Ok(corrected)
    }

    /// Returns `assignment` without each partition that it gives a member that is not its only
    /// latest claimant: the transfers that the cooperative assignor withholds until the
    /// partition's claimants give it up.
    fn without_early_transfers(
        &self,
        assignment: &BTreeMap<String, BTreeSet<Partition>>,
    ) -> BTreeMap<String, BTreeSet<Partition>> {
        let owned = self.owned();
        assignment
            .iter()
            .map(|(member_id, partitions)| {
                let kept = partitions
                    .iter()
                    .filter(|partition| {
                        !Self::claimed(&owned, partition)
                            || Self::only_latest_claimant(&owned, member_id, partition)
                    })
                    .cloned()
                    .collect();
                (member_id.clone(), kept)
            })
            .collect()
    }

    /// Returns whether some member claims `partition`.
    fn claimed(
        owned: &BTreeMap<String, (BTreeSet<Partition>, Option<i32>)>,
        partition: &Partition,
    ) -> bool {
        owned
            .values()
            .any(|(partitions, _)| partitions.contains(partition))
    }

    /// Returns whether `member_id` alone claims `partition` in the highest generation that any
    /// member claims it in.
    fn only_latest_claimant(
        owned: &BTreeMap<String, (BTreeSet<Partition>, Option<i32>)>,
        member_id: &str,
        partition: &str,
    ) -> bool {
        Self::is_latest_owner(owned, member_id, partition)
            && Self::latest_claimant_count(owned, partition) == 1
    }

    /// Returns how many members claim `partition` in the highest generation that any member
    /// claims it in.
    fn latest_claimant_count(
        owned: &BTreeMap<String, (BTreeSet<Partition>, Option<i32>)>,
        partition: &str,
    ) -> usize {
        let claims = owned
            .values()
            .filter(|(partitions, _)| partitions.contains(partition))
            .map(|(_, generation)| generation.unwrap_or(-1))
            .collect::<Vec<_>>();
        let latest = claims.iter().max();
        claims
            .iter()
            .filter(|generation| Some(*generation) == latest)
            .count()
    }

    /// Returns the partitions of each topic that some member subscribes to.
    fn subscribed_partitions(&self) -> BTreeSet<Partition> {
        let subscribed = self
            .members
            .iter()
            .flat_map(|member| {
                MemberMetadata::try_from(member.metadata.clone())
                    .unwrap()
                    .subscription
                    .topics
            })
            .collect::<BTreeSet<_>>();

        self.topics
            .iter()
            .filter(|(topic, _)| subscribed.contains(topic))
            .flat_map(|(topic, count)| {
                (0..*count).map(move |partition| format!("{topic}-{partition}"))
            })
            .collect()
    }

    /// Returns the properties of `assignment`, or why it is not valid: it gives a partition to
    /// two members, gives a partition that no subscribed topic has, gives a member a partition
    /// of a topic that it does not subscribe to, or, for the eager `sticky` assignor, leaves a
    /// partition unassigned.
    ///
    /// For `cooperative-sticky`, it is also not valid when it gives a claimed partition to a
    /// member that is not its only latest claimant, or leaves unassigned a partition that no
    /// member claims. A latest claimant claims the partition in the highest generation that any
    /// member claims it in.
    fn sticky_properties(
        &self,
        assignment: &BTreeMap<String, BTreeSet<Partition>>,
    ) -> Result<StickyProperties, String> {
        self.sticky_properties_checking(assignment, true)
    }

    /// Returns the properties of `assignment` as [`JavaCase::sticky_properties`] does, but
    /// checks that a cooperative assignment gives each claimed partition only to its only
    /// latest claimant just when `latest_claims` is set.
    fn sticky_properties_checking(
        &self,
        assignment: &BTreeMap<String, BTreeSet<Partition>>,
        latest_claims: bool,
    ) -> Result<StickyProperties, String> {
        let owned = self.owned();
        let previous_owners = Self::previous_owners(&owned);
        let subscriptions = self.subscriptions();
        let subscribed_partitions = self.subscribed_partitions();
        let mut assigned = BTreeSet::new();
        let mut kept = 0;
        let mut returned = 0;

        for (member_id, partitions) in assignment {
            for partition in partitions {
                if !assigned.insert(partition) {
                    return Err(format!("{partition} goes to two members"));
                }

                if !subscribed_partitions.contains(partition) {
                    return Err(format!(
                        "{partition} goes to {member_id}, and is not a partition of a \
                         subscribed topic"
                    ));
                }

                let topic = partition.rsplit_once('-').unwrap().0;
                if !subscriptions[member_id].contains(topic) {
                    return Err(format!(
                        "{partition} goes to {member_id}, which does not subscribe to {topic}"
                    ));
                }

                if previous_owners.get(partition) == Some(member_id) {
                    returned += 1;
                }

                let latest_owner = Self::is_latest_owner(&owned, member_id, partition);
                if latest_owner {
                    kept += 1;
                }
                if latest_claims
                    && self.assignor == "cooperative-sticky"
                    && Self::claimed(&owned, partition)
                    && !Self::only_latest_claimant(&owned, member_id, partition)
                {
                    return Err(format!(
                        "{partition} goes to {member_id}, which is not its only latest claimant"
                    ));
                }
            }
        }

        let mut sizes = assignment.values().map(BTreeSet::len).collect::<Vec<_>>();
        sizes.sort_unstable();

        let unassigned = subscribed_partitions
            .into_iter()
            .filter(|partition| !assigned.contains(partition))
            .collect::<Vec<_>>();

        if self.assignor == "cooperative-sticky"
            && let Some(partition) = unassigned
                .iter()
                .find(|partition| !Self::claimed(&owned, partition))
        {
            return Err(format!(
                "{partition} goes to no member, and no member claims it"
            ));
        }

        // Only the cooperative assignor leaves a partition unassigned, until its owner revokes
        // it.
        if self.assignor == "sticky" && !unassigned.is_empty() {
            return Err(format!("{unassigned:?} go to no member"));
        }

        Ok(StickyProperties {
            sizes,
            kept,
            returned,
            unassigned: unassigned.len(),
        })
    }
}

fn java_cases() -> Vec<JavaCase> {
    let mut cases = Vec::new();
    let mut case = JavaCase::default();

    for line in JAVA_ASSIGNMENTS
        .lines()
        .filter(|line| !line.starts_with('#'))
    {
        let mut words = line.split(' ');
        match words.next() {
            Some("case") => {
                case = JavaCase {
                    name: words.next().unwrap().to_owned(),
                    assignor: words.next().unwrap().to_owned(),
                    ..JavaCase::default()
                }
            }
            Some("topic") => case.topics.push((
                words.next().unwrap().to_owned(),
                words.next().unwrap().parse().unwrap(),
            )),
            Some("member") => {
                let member_id = words.next().unwrap().to_owned();
                let instance = words.next().unwrap().strip_prefix("instance=").unwrap();
                let metadata = words.next().unwrap().strip_prefix("metadata=").unwrap();
                case.members.push(
                    JoinGroupResponseMember::default()
                        .member_id(member_id)
                        .group_instance_id((instance != "-").then(|| instance.to_owned()))
                        .metadata(Bytes::from(hex(metadata))),
                );
            }
            Some("assigned") => {
                let member_id = words.next().unwrap().to_owned();
                let partitions = words
                    .next()
                    .unwrap_or_default()
                    .split(',')
                    .filter(|partition| !partition.is_empty())
                    .map(ToOwned::to_owned)
                    .collect();
                _ = case.assignment.insert(member_id, partitions);
            }
            Some("ordered") => case.ordered = true,
            Some("failed") => case.failed = true,
            Some("end") => cases.push(std::mem::take(&mut case)),
            _ => panic!("unexpected line: {line}"),
        }
    }

    cases
}

/// Returns the partitions and generation in the user data of a `sticky` member, as Kafka's
/// `StickyAssignor` reads them: version 1 first, then version 0, which has no generation. Kafka
/// reads unreadable user data as no partitions in generation -1.
fn sticky_user_data(user_data: Bytes) -> (BTreeSet<Partition>, Option<i32>) {
    fn read(
        mut user_data: &[u8],
        has_generation: bool,
    ) -> Option<(BTreeSet<Partition>, Option<i32>)> {
        fn take<const N: usize>(user_data: &mut &[u8]) -> Option<[u8; N]> {
            let (bytes, rest) = user_data.split_first_chunk::<N>()?;
            *user_data = rest;
            Some(*bytes)
        }

        let mut partitions = BTreeSet::new();
        for _ in 0..i32::from_be_bytes(take(&mut user_data)?) {
            let length = usize::try_from(i16::from_be_bytes(take(&mut user_data)?)).ok()?;
            let topic = std::str::from_utf8(user_data.get(..length)?)
                .ok()?
                .to_owned();
            user_data = &user_data[length..];
            for _ in 0..i32::from_be_bytes(take(&mut user_data)?) {
                let partition = i32::from_be_bytes(take(&mut user_data)?);
                _ = partitions.insert(format!("{topic}-{partition}"));
            }
        }

        let generation = if has_generation {
            Some(i32::from_be_bytes(take(&mut user_data)?))
        } else {
            None
        };
        Some((partitions, generation))
    }

    if user_data.is_empty() {
        return (BTreeSet::new(), None);
    }

    read(&user_data, true)
        .or_else(|| read(&user_data, false))
        .unwrap_or((BTreeSet::new(), Some(-1)))
}

fn hex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

/// Checks that the Rust assignor of each name assigns every Java case as Kafka does, and
/// lists every case that differs.
fn assigns_as_kafka_does(assignor: &str) {
    compare_with_kafka(assignor, |case, assignment| {
        (*assignment == case.assignment)
            .then_some(())
            .ok_or_else(|| format!("java {:?}, rust {assignment:?}", case.assignment))
    });
}

/// Checks that the Rust assignor of each name gives each Java case an assignment that
/// [`compare_like_kafka`] accepts, and lists every case that it rejects.
fn assigns_like_kafka_does(assignor: &str) {
    compare_with_kafka(assignor, compare_like_kafka);
}

/// Returns an error that names the difference unless `assignment` is valid and like Kafka's for
/// `case`.
///
/// When Kafka breaks ties as Nisshi does, the assignment must be Kafka's, without the
/// partitions that Kafka gives `cooperative-sticky` members before their claimants give them
/// up, and with [`LATEST_CLAIM_CORRECTIONS`]. Otherwise it must have the same properties as
/// Kafka's. When Kafka's assignor fails, or gives an assignment that is not valid, the
/// assignment only has to be valid.
fn compare_like_kafka(
    case: &JavaCase,
    assignment: &BTreeMap<String, BTreeSet<Partition>>,
) -> Result<(), String> {
    let rust = case
        .sticky_properties(assignment)
        .map_err(|error| format!("rust: {error}"))?;

    if case.failed {
        return Ok(());
    }

    // Kafka's assignment must be valid but for the latest-claim rule. The cooperative
    // assignor withholds the partitions that Kafka gives before their claimants give them
    // up, so it is compared with Kafka's assignment without them, and with the corrections.
    if case
        .sticky_properties_checking(&case.assignment, false)
        .is_err()
    {
        return Ok(());
    }
    let expected = if case.assignor == "cooperative-sticky" {
        case.with_latest_claim_corrections(&case.without_early_transfers(&case.assignment))?
    } else {
        case.assignment.clone()
    };

    let Ok(java) = case.sticky_properties(&expected) else {
        return Ok(());
    };

    if case.ordered {
        (*assignment == expected)
            .then_some(())
            .ok_or_else(|| format!("java {expected:?}, rust {assignment:?}"))
    } else {
        (java == rust)
            .then_some(())
            .ok_or_else(|| format!("java {java:?}, rust {rust:?}, rust assignment {assignment:?}"))
    }
}

/// Runs the Rust assignor of each name on every Java case of that name, and fails with each
/// case that `compare` rejects.
fn compare_with_kafka(
    assignor: &str,
    compare: impl Fn(&JavaCase, &BTreeMap<String, BTreeSet<Partition>>) -> Result<(), String>,
) {
    let cases = java_cases();
    let mut differences = String::new();
    let mut compared = 0;

    for case in cases.iter().filter(|case| case.assignor == assignor) {
        compared += 1;
        let result = case
            .rust_assignment()
            .map_err(|error| format!("rust failed: {error}"))
            .and_then(|assignment| compare(case, &assignment));

        if let Err(difference) = result {
            writeln!(differences, "{}: {difference}", case.name).unwrap();
        }
    }

    assert!(compared > 0, "java-assignments.txt has no {assignor} case");
    assert!(
        differences.is_empty(),
        "{assignor} differs from Kafka:\n{differences}"
    );
}

#[test]
fn range_assigns_as_kafka_does() {
    assigns_as_kafka_does("range");
}

#[test]
fn round_robin_assigns_as_kafka_does() {
    assigns_as_kafka_does("roundrobin");
}

#[test]
fn sticky_assigns_like_kafka_does() {
    assigns_like_kafka_does("sticky");
}

#[test]
fn cooperative_sticky_assigns_like_kafka_does() {
    assigns_like_kafka_does("cooperative-sticky");
}

/// In random-1-round-2, one member owns all 15 partitions and a new member joins. Kafka's
/// assignment takes 7 of them from the owner, to give to the new member in the next round. An
/// assignment that leaves all 15 with the owner does not pass for Kafka's, and Kafka's own
/// assignment does.
#[test]
fn stalled_cooperative_handoff_is_not_like_kafka() {
    let cases = java_cases();
    let case = cases
        .iter()
        .find(|case| case.name == "random-1-round-2" && case.assignor == "cooperative-sticky")
        .expect("java-assignments.txt has random-1-round-2 for cooperative-sticky");
    let stalled = case
        .owned()
        .into_iter()
        .map(|(member_id, (partitions, _))| (member_id, partitions))
        .collect::<BTreeMap<_, _>>();

    assert!(case.ordered);
    assert_matches!(case.sticky_properties(&stalled), Ok(_));
    assert_matches!(compare_like_kafka(case, &stalled), Err(_));
    assert_eq!(
        Ok(()),
        compare_like_kafka(case, &case.without_early_transfers(&case.assignment))
    );
}

/// A member whose subscription matches no topic gets nothing from either sticky assignor,
/// whether its member id comes first or not. Kafka 3.9.1 gives it another member's partition
/// when it comes first, which the member rejects ([KAFKA-21606], fixed after 3.9.1).
///
/// [KAFKA-21606]: https://github.com/apache/kafka/commit/a1c6d68ef9fc89df8dc8943afc8ecb4da7959e7e
#[test]
fn sticky_assignors_give_an_empty_subscription_nothing() {
    let subscribed = |topics: &[&str]| {
        Bytes::try_from(
            &MemberMetadata::default()
                .version(ConsumerProtocolSubscription::V3)
                .subscription(
                    ConsumerProtocolSubscription::default()
                        .topics(topics.iter().map(ToString::to_string)),
                ),
        )
        .expect("a subscription encodes")
    };
    let metadata = JavaCase {
        topics: vec![("t".to_owned(), 1)],
        ..JavaCase::default()
    }
    .metadata();

    for assignor in [Assignor::Sticky, Assignor::CooperativeSticky] {
        for (empty, other) in [("a", "b"), ("b", "a")] {
            let members = [(empty, subscribed(&[])), (other, subscribed(&["t"]))]
                .into_iter()
                .map(|(member_id, metadata)| {
                    JoinGroupResponseMember::default()
                        .member_id(member_id.to_owned())
                        .metadata(metadata)
                })
                .collect::<Vec<_>>();

            let assigned = assignor
                .assign(&members, &metadata)
                .expect("the assignor assigns")
                .into_iter()
                .map(|assignment| {
                    let partitions = MemberAssignment::try_from(assignment.assignment)
                        .expect("an assignment decodes")
                        .assignment
                        .assigned_partitions
                        .into_iter()
                        .flat_map(|topic| topic.partitions)
                        .collect::<Vec<_>>();
                    (assignment.member_id, partitions)
                })
                .collect::<BTreeMap<_, _>>();

            assert_eq!(
                BTreeMap::from([(empty.to_owned(), vec![]), (other.to_owned(), vec![0])]),
                assigned,
                "{} with the empty subscription on {empty}",
                assignor.as_ref()
            );
        }
    }
}

/// Returns the encoded subscription to `topics`, owning `owned` partitions of topic `t` in
/// `generation`, in the field of the subscription that both sticky assignors read.
fn subscription(topics: &[&str], owned: &[i32], generation: i32) -> Bytes {
    Bytes::try_from(
        &MemberMetadata::default()
            .version(ConsumerProtocolSubscription::V3)
            .subscription(
                ConsumerProtocolSubscription::default()
                    .topics(topics.iter().map(ToString::to_string))
                    .owned_partitions(
                        [nisshi_sans_io::consumer::TopicPartition {
                            topic: "t".to_owned(),
                            partitions: owned.to_vec(),
                        }]
                        .into_iter(),
                    )
                    .generation_id(Some(generation))
                    .user_data(Some(sticky_user_data_bytes(owned, generation))),
            ),
    )
    .expect("a subscription encodes")
}

/// Returns the user data of Kafka's `sticky` assignor, version 1, for `owned` partitions of
/// topic `t` in `generation`.
fn sticky_user_data_bytes(owned: &[i32], generation: i32) -> Bytes {
    let mut bytes = Vec::new();
    bytes.extend(1_i32.to_be_bytes());
    bytes.extend(1_i16.to_be_bytes());
    bytes.extend(b"t");
    bytes.extend(
        i32::try_from(owned.len())
            .expect("few partitions")
            .to_be_bytes(),
    );
    for partition in owned {
        bytes.extend(partition.to_be_bytes());
    }
    bytes.extend(generation.to_be_bytes());
    Bytes::from(bytes)
}

/// Returns the partitions of topic `t` that `assignor` gives each of `members`, a list of
/// member ids and their subscriptions, in a group where `t` has `partitions` partitions.
fn assign_t(
    assignor: &Assignor,
    partitions: i32,
    members: &[(&str, Bytes)],
) -> BTreeMap<String, Vec<i32>> {
    let metadata = JavaCase {
        topics: vec![("t".to_owned(), partitions), ("u".to_owned(), 1)],
        ..JavaCase::default()
    }
    .metadata();
    let members = members
        .iter()
        .map(|(member_id, metadata)| {
            JoinGroupResponseMember::default()
                .member_id((*member_id).to_owned())
                .metadata(metadata.clone())
        })
        .collect::<Vec<_>>();

    assignor
        .assign(&members, &metadata)
        .expect("the assignor assigns")
        .into_iter()
        .map(|assignment| {
            let partitions = MemberAssignment::try_from(assignment.assignment)
                .expect("an assignment decodes")
                .assignment
                .assigned_partitions
                .into_iter()
                .filter(|topic| topic.topic == "t")
                .flat_map(|topic| topic.partitions)
                .collect::<Vec<_>>();
            (assignment.member_id, partitions)
        })
        .collect()
}

/// A claim of a partition that does not exist, or of one partition twice, changes nothing: a
/// member that claims `[1, 1, -1, 2]` of a two-partition topic keeps partition 1, as it would
/// if it claimed `[1]`. Kafka's consumer never sends either claim, so the oracle has no case of
/// them.
#[test]
fn sticky_assignors_ignore_repeated_and_missing_claims() {
    for assignor in [Assignor::Sticky, Assignor::CooperativeSticky] {
        let assign = |claims: &[i32]| {
            assign_t(
                &assignor,
                2,
                &[
                    ("a", subscription(&["t"], &[], 1)),
                    ("b", subscription(&["t"], claims, 1)),
                ],
            )
        };

        let expected = assign(&[1]);
        assert_eq!(vec![1], expected["b"], "{}", assignor.as_ref());
        assert_eq!(expected, assign(&[1, 1, -1, 2]), "{}", assignor.as_ref());
    }
}

/// A partition that a member claims in an earlier generation than its owner does not go to that
/// member until its owner gives it up: the owner owns every partition of `t` in generation 2,
/// and the stale member claims partition 0 in generation 1. Kafka 3.9.1 counts the stale claim
/// as ownership and gives the stale member partition 0 at once, while its owner still owns it.
#[test]
fn cooperative_sticky_withholds_a_partition_from_a_stale_claimant() {
    // The claims are read in member id order, so the stale claim comes first or last.
    for (owner, stale) in [("a", "b"), ("b", "a")] {
        let assigned = assign_t(
            &Assignor::CooperativeSticky,
            3,
            &[
                (owner, subscription(&["t", "u"], &[0, 1, 2], 2)),
                (stale, subscription(&["t"], &[0], 1)),
            ],
        );

        assert!(!assigned[stale].contains(&0), "{assigned:?}");
        assert!(
            assigned
                .values()
                .flatten()
                .filter(|partition| **partition == 0)
                .count()
                <= 1,
            "{assigned:?}"
        );
    }
}
