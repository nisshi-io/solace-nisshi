# Assignor oracle

Checks that Nisshi's client assignors (`range`, `roundrobin`, `sticky` and `cooperative-sticky`,
in `nisshi-sans-io/src/consumer/assignor/`) assign a group as Apache Kafka 3.9.1's assignors do.

`AssignorOracle.java` runs Kafka's own assignors on group cases and writes, for each case, the
subscription bytes that a Java consumer sends and the assignment that the Java assignor makes, to
`nisshi-sans-io/tests/it/assignor/java-assignments.txt`. The tests in
`nisshi-sans-io/tests/it/assignor.rs` replay that file through the Rust assignors, so `just test`
needs no JVM.

- `range` and `roundrobin` must give Kafka's assignment exactly.
- `sticky` and `cooperative-sticky` must give a valid assignment: each partition goes to one
  member, which subscribes to its topic, and `cooperative-sticky` gives no member a partition
  that another member owns. Beyond that:
  - When Kafka visits the members in member id order (the case is `ordered`), the assignment
    must be Kafka's exactly. Kafka keeps members in `HashMap`s, and breaks ties between them in
    the order of their hash buckets. Nisshi breaks them in member id order. The oracle picks
    random member ids whose buckets are in member id order, so that the two orders agree.
  - Otherwise the assignment must have the same properties as Kafka's: the partition count of
    each member, the partitions kept by their latest owner, the partitions returned to their
    owner in the generation before, and the partitions left unassigned.
  - When Kafka's assignor throws (the case is `failed`), or gives an assignment that is not
    valid, the assignment only has to be valid. FINDINGS.md lists these Kafka bugs.

## Regenerating

```shell
cargo run -p nisshi-client-diff -- assignor-oracle
```

It needs Docker and curl. It fetches `kafka-clients` 3.9.1 and `slf4j-api` from Maven Central
into `target/compat/client-diff/` on the first run, and checks them against pinned SHA-256s, then
runs the oracle in the `eclipse-temurin:17-jdk` image that the client-diff Java driver uses. The
oracle's log, with each case on which a Java assignor threw, goes to
`target/compat/client-diff/assignor-oracle.log`. Commit the regenerated `java-assignments.txt`
with the change that caused it.

## Cases

The oracle writes, from a fixed seed:

- the cases in `cases.txt`, taken from Kafka's assignor tests, each named after its Java test
  method;
- 100 random groups, `random-<n>`. For the sticky assignors, two more rebalances of each,
  `random-<n>-round-<2|3>`: each member owns what the last rebalance assigned it, one member in
  five claims it in an older generation or in none, and the group, a subscription or a topic changes;
- 100 random groups for the sticky assignors, `claims-<n>`, in which each member claims random
  partitions in a random generation or none, so that members claim the same partition in the
  same and in different generations.

Each random member sends a subscription of version 3, or one time in four, of version 0, 1 or
2. Versions 0 and 1 carry no generation.

A case in `cases.txt` is a block of lines:

```text
case <name>
assignors <assignor> ...
topic <topic> <partition count>
member <member id> [instance=<group instance id>] [topics=<topic>,...] [owned=<topic>-<partition>,...] [generation=<generation>] [version=<subscription version>]
end
```

Each member's subscription is the one a Java consumer of that assignor sends: the eager
`sticky` assignor carries the owned partitions in its user data, and the others carry them in
the subscription. Every assignor carries the generation in the subscription.

## Out of scope

Kafka's rack-aware assignment. A Nisshi consumer does not send a rack, and Kafka uses the
rack-aware steps only when a member sends one.
