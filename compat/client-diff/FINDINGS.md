# Findings: Nisshi's consumer client against Kafka's Java consumer

Each finding compares `nisshi-client` and `nisshi-sans-io` with Apache Kafka 3.9.1's Java
consumer (`kafka-clients`), and is classified as in AGENTS.md: matches, stricter, looser, or not
applicable by design.

## Assignors

Checked by `assignor/`: 1,099 cases, from Kafka's assignor tests and seeded random groups.
`range` and `roundrobin` must give Kafka's assignment in all 231 of theirs. Of the 868
`sticky` and `cooperative-sticky` cases:

- 794 must give Kafka's assignment: those in which Kafka visits the members in member id order,
  as Nisshi does.
- 52 must give an assignment with the same properties as Kafka's: the partition count of each
  member, and how many partitions stay with their owner, go back to an earlier owner, or stay
  unassigned. A leader that breaks ties in another order gives members other partitions.
- 22 must only give a valid assignment, because Kafka's assignor threw (1) or gave an assignment
  that is not valid (21).

| Finding | Was | Now |
| --- | --- | --- |
| `range` and `roundrobin` ordered members by member id only. Kafka orders static members first, by group instance id, so a static member keeps its partitions when it rejoins with a new member id. | Differed | Matches |
| `cooperative-sticky` was the round-robin assignment. It could give a partition to one member while another member still owned it, which the cooperative protocol forbids, so two members of a mixed Java and Nisshi group could consume one partition at once. | Differed | Matches |
| `sticky` did not exist. | Missing | Matches |
| A subscription of a version above 3 failed to decode, and failed the whole assignment. Kafka reads it as version 3. | Stricter | Matches |
| Encoding a subscription of a version above 3 panicked. Kafka writes it as version 3. | Panic | Matches |
| A subscription that held more than 1,024 topics or partitions in one array failed to decode, and failed the whole assignment. Kafka limits only the size of the whole message. | Stricter | Matches |
| The sticky assignors break ties between members in member id order, and Kafka breaks them in `HashMap` order. Each gives a valid assignment of the same balance, and only the leader assigns, so a group does not see the difference. The oracle compares exactly the cases in which the two orders agree. | | Not applicable by design |
| The sticky assignors drop each claim of a partition that does not exist, and count a partition that a member claims more than once as one claim, which the member keeps. Kafka keeps a partition of a subscribed topic whatever its index, and a member that claims one partition twice loses it. A Kafka consumer sends neither, and the leader would otherwise expand and compare every claim that a member chooses to send. | | Stricter |
| The sticky assignors read a topic that a member's subscription repeats once. Kafka counts the member as a subscriber once for each repeat. A Kafka consumer's subscription is a set, so it never repeats a topic. | | Stricter |
| Kafka's rack-aware assignment. A Nisshi consumer does not send a rack. | | Not applicable by design |

### Kafka bugs that the oracle found

Both are in `GeneralAssignmentBuilder.performReassignments`, at 3.9.1 and on trunk, where Kafka
gives a partition back to the member that owned it in an earlier generation without checking
that member.

- When that member keeps a fixed assignment, Kafka throws a `NullPointerException`, so the
  leader fails to assign the group (case `claims-42`, `sticky`). Nisshi skips that previous
  owner, and considers the other subscribers of the topic.
- When that member no longer subscribes to the partition's topic, Kafka gives it the partition
  anyway. A Java member that gets a partition of a topic it does not subscribe to rejoins the
  group. Nisshi skips that previous owner, and considers the other subscribers of the topic.

### Kafka bugs fixed after 3.9.1

Kafka 3.9.1 compares each member's subscription with the first non-empty one, so in a group
whose first member subscribes to no topic, and whose other members subscribe to the same
topics, it takes the path for equal subscriptions and gives the first member partitions that it
does not subscribe to, which it rejects ([KAFKA-21606], fixed on trunk after 3.9.1). Nisshi
follows the fix: it compares every subscription with the first, even an empty one. No oracle
case has such a group.

[KAFKA-21606]: https://github.com/apache/kafka/commit/a1c6d68ef9fc89df8dc8943afc8ecb4da7959e7e

## Open, for the group membership step

- `GroupConsumer` offers `uniform`, which Kafka's classic protocol does not know, and offers it
  before `cooperative-sticky`. Kafka's consumer offers `range` and `cooperative-sticky` by default.
- `GroupConsumer` offers `cooperative-sticky`, and rejoins at once when an assignment takes
  partitions from it, as Kafka's consumer does, so the next rebalance gives them to their new
  owner. It has no rebalance listener, so it does not tell the application before it gives a
  partition up.
- `GroupConsumer` does not send the `sticky` user data, so a `sticky` group never keeps a
  partition with its previous owner.
- The leader assigns from the metadata it had when it was built, which covers only its own
  topics. Kafka's leader fetches metadata for the topics of every member first.
- The leader falls back to `range` for a protocol it does not know. Kafka's leader fails.
