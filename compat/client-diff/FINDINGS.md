# Findings: Nisshi's consumer client against Kafka's Java consumer

Each finding compares `nisshi-client` and `nisshi-sans-io`, or another client, with Apache Kafka
3.9.1's Java consumer (`kafka-clients`), and is classified as in AGENTS.md: matches, stricter,
looser, or not applicable by design; or, where neither side is Nisshi's to change (a Nisshi
broker, librdkafka), differs (both do it, otherwise) or missing (one side does not do it).

## Assignors

Checked by `assignor/`: 1,099 cases, from Kafka's assignor tests and seeded random groups.

| Finding | Was | Now |
| --- | --- | --- |
| `range` and `roundrobin` ordered members by member id only. Kafka orders static members first, by group instance id, so a static member keeps its partitions when it rejoins with a new member id. | Differed | Matches |
| `cooperative-sticky` was the round-robin assignment. It could give a partition to one member while another member still owned it, which the cooperative protocol forbids, so two members of a mixed Java and Nisshi group could consume one partition at once. | Differed | Matches |
| `sticky` did not exist. | Missing | Matches |
| A subscription of a version above 3 failed to decode, and failed the whole assignment. Kafka reads it as version 3. | Stricter | Matches |
| Encoding a subscription of a version above 3 panicked. Kafka writes it as version 3. | Panic | Matches |
| A subscription that held more than 1,024 topics or partitions in one array failed to decode, and failed the whole assignment. Kafka limits only the size of the whole message. | Stricter | Matches |
| The sticky assignors break ties between members in member id order, and Kafka breaks them in `HashMap` order. Each gives a valid assignment of the same balance, and only the leader assigns, so a group does not see the difference. The oracle compares exactly the cases in which the two orders agree. | | Not applicable by design |
| The sticky assignors drop each owned partition that does not exist, and a partition that a member claims twice. Kafka keeps a partition of a subscribed topic whatever its index, and a member that claims one partition twice loses it. A Kafka consumer sends neither, and the leader would otherwise expand and compare every claim that a member chooses to send. | | Stricter |
| Kafka's rack-aware assignment. A Nisshi consumer does not send a rack. | | Not applicable by design |

### Kafka bugs that the oracle found

Both are in `GeneralAssignmentBuilder.performReassignments`, at 3.9.1 and on trunk, where Kafka
gives a partition back to the member that owned it in an earlier generation without checking
that member.

- When that member keeps a fixed assignment, Kafka throws a `NullPointerException`, so the
  leader fails to assign the group (case `claims-42`, `sticky`). Nisshi leaves the partition
  with its owner.
- When that member no longer subscribes to the partition's topic, Kafka gives it the partition
  anyway. A Java member that gets a partition of a topic it does not subscribe to rejoins the
  group. Nisshi leaves the partition with its owner.

Kafka trunk also changed `allSubscriptionsEqual` (KAFKA-21606), so that a member with an empty
subscription no longer sets the topics that the others are compared with. Nisshi matches 3.9.1.

## Consumer

Checked by `consumer/classic/tests/`: ports of Kafka's `FetcherTest`, `FetchCollectorTest`,
`CompletedFetchTest`, `OffsetFetcherTest`, `SubscriptionStateTest`, `ConsumerCoordinatorTest` and
`KafkaConsumerTest`, each naming its Java test, and by the trace diff (`README.md`).
`ClassicConsumer` is new, so each finding compares it with Kafka's classic `KafkaConsumer`
directly.

| Finding | Classification |
| --- | --- |
| The consumer fetches without a fetch session: each request sends `SessionId` 0 and `SessionEpoch` -1, which a broker serves without creating a session, and lists every partition. Kafka's consumer keeps a session with each broker and sends only the partitions that changed. The broker returns the same records, and the requests are larger. | Not applicable by design |
| The consumer does not validate a position with OffsetsForLeaderEpoch (KIP-320). Kafka skips the validation in the same way for a broker below version 3 of that API. A committed offset with a leader epoch, or a seek with one, is therefore not checked for log truncation. On a single-node broker without unclean leader election, the log is not truncated below a committed offset. | Looser |
| After `NOT_LEADER_OR_FOLLOWER` or `FENCED_LEADER_EPOCH`, the consumer refreshes its metadata, and does not read the leader of the response (KIP-951). Kafka takes the same path for a response without a new leader. | Not applicable by design |
| The consumer always fetches from the leader. Kafka fetches from a preferred read replica when the broker names one. | Not applicable by design |
| The consumer reads only batches of magic 2, and fails on an older batch as on a corrupt one. Kafka's consumer reads magic 0 and 1 too. A broker returns magic 2 to a Fetch request of version 4 or later. | Stricter |
| An empty `group.id` means no group. Kafka 3.9.1 joins a group named `""`, which the broker refuses with `INVALID_GROUP_ID`. | Looser |
| The consumer looks up committed offsets and resets positions as soon as a partition needs it. Kafka does this inside `poll` and `position` only. The requests are the same. | Not applicable by design |
| `pause` and `resume` change no partition when one of them is not assigned. Kafka changes the partitions before the unassigned one, then throws. | Stricter |
| Pattern subscriptions are not offered. | Missing |
| A fetch response whose records hold no complete batch for a partition decodes without records for it, and the consumer fetches the same offset again. Kafka raises `Failed to make progress reading messages` from `poll` (its `testFetchRequestInternalError`). Kafka's broker returns at least one complete batch from Fetch version 3, so only a broker that misbehaves sends such a response. A cut last batch after complete ones decodes as Kafka reads it: the consumer keeps the complete batches. | Looser |
| The consumer decodes a whole batch at once, within a budget of 16 times `max.partition.fetch.bytes`, and at least 16 times the encoded size of the batch. It fails on a batch that decodes to more, as on a corrupt batch. Kafka decompresses a batch as a stream, and reads any batch. | Stricter |
| The consumer treats a broker of a Metadata response whose port is not a TCP port as unknown. | Stricter |
| With auto-commit on, Kafka commits what the application consumed before every JoinGroup request, and waits for the commit. The consumer commits only when the member gives up partitions in a rebalance, and passes on the revocation after the commit. A cooperative member that gives up no partition therefore rejoins without a commit. It keeps its partitions, so the next auto-commit covers them. | Looser |
| With auto-commit on, when a cooperative rebalance ends and moves a partition away, the consumer commits before the revocation, and Kafka does not commit. The member rejoins only after the revocation, so the next owner of the partition commits after it. | Looser |
| An asynchronous commit that waits for the coordinator fails as retriable after the request timeout. Kafka fails it when one lookup of the coordinator fails. | Looser |
| The auto-commit timer starts at the first poll. Kafka starts it when it builds the consumer. | Looser |
| The consumer reports the outcome of a commit, and of `committed`, as an event, and reports the outcomes of commits in the order of the calls. Kafka calls the callback of an asynchronous commit inside the next call of the application, and blocks in `commitSync` and `committed`. | Not applicable by design |
| A commit that waits across a rebalance, for a backoff or for the coordinator, fails with `CommitFailed` instead of committing with the next generation. Kafka's commit cannot wait across a rebalance, because it blocks the `poll` that rebalances. | Not applicable by design |
| `nisshi_client::Consumer` sends a request for any broker to a bootstrap broker, and tries the next bootstrap broker after a failed connection. Kafka sends it to its least loaded known broker, from the brokers of its last Metadata response. A single-node broker is its own bootstrap broker. | Not applicable by design |
| `nisshi_client::Consumer` refuses a response frame larger than the larger of `fetch.max.bytes` and `max.partition.fetch.bytes`, plus 100 MiB, and before a connection has logged in, one larger than 64 KiB. It logs the refusal with the broker, the size and the limit, and the next `poll` fails with it. Kafka reads a frame of any size. A broker returns the first batch of a partition whole up to the topic's `max.message.bytes`, so only a batch beyond that headroom stops a Nisshi consumer. The buffer grows as bytes arrive, so a broker that announces a large frame holds only what it sent. | Stricter |
| `nisshi_client::Consumer` keeps at most 128 connections, and closes the least recently used idle one to open another. Kafka opens a connection to every broker that it sends to. | Stricter |
| `nisshi_client::Consumer` asks each broker for its API versions after the TLS handshake and the SASL login. Kafka asks before the SASL handshake. A broker answers ApiVersions at any point. | Not applicable by design |
| `nisshi_client::Consumer::commit_async` returns a future of the outcome. Kafka calls the commit's callback inside a later call of the application. Outcomes resolve in the order of the calls, as Kafka's callbacks run. | Not applicable by design |
| A `RebalanceListener` callback returns nothing, so it can't fail `poll`. Kafka rethrows an exception of the listener from `poll`, after the rebalance step. | Looser |
| `nisshi_client::Consumer::poll` waits for records until its timeout. Kafka's `poll` also returns an empty list early, when a fetch only moved a position past control records or an aborted transaction. | Looser |
| `nisshi_client::Consumer` joins the group, and rejoins after `enforce_rebalance`, as soon as its driver can send the request. Kafka joins inside `poll`. Both run the rebalance listener only inside `poll`, so the application sees the same callbacks. | Not applicable by design |
| `nisshi_client::Consumer` has no `wakeup`. Dropping the future of `poll` stops it instead, without losing a record. When the application drops a `poll` while the rebalance listener runs, the next `poll` calls the listener again with the same partitions; a Java listener runs to its end. | Not applicable by design |
| `nisshi_client::Consumer` sends the next request on a connection after the response to the last one. Kafka sends up to five (`max.in.flight.requests.per.connection`). Both brokers read the next request on a connection only after they answered the last one, so a request behind a JoinGroup that the coordinator holds waits as long with either client. | Not applicable by design |
| The setup budget of a connection attempt (`socket.connection.setup.timeout.ms`, doubling up to `.max.ms`) has no jitter. Kafka adds 20% jitter. | Not applicable by design |
| `partition.assignment.strategy` also accepts the short names `range`, `roundrobin`, `sticky` and `cooperative-sticky`. Kafka accepts only class names. | Looser |
| The consumer configuration supports the SASL mechanisms `PLAIN`, `SCRAM-SHA-256` and `SCRAM-SHA-512` and PEM stores only. It refuses Kafka's default `sasl.mechanism` `GSSAPI`, a `JKS` or `PKCS12` store, and an encrypted private key (`ssl.key.password`). | Missing |
| The consumer configuration refuses a negative `session.timeout.ms` or `heartbeat.interval.ms` when it parses them. Kafka's `ConfigDef` accepts them, and the consumer fails later. | Stricter |

### Found by the trace diff

`README.md` describes the trace diff, which runs scenarios with both consumers through a
recording proxy.

| Finding | Was | Now |
| --- | --- | --- |
| A Fetch request of version 15 or later carried the tagged `ReplicaState` with its defaults, replica id -1 and epoch -1. Kafka writes a tagged field only when it differs from its default, so its consumer leaves the field out. A broker reads the same values either way. | Differed | Matches |
| `nisshi_client::Consumer` sent ApiVersions at version 0, without its software name and version. Kafka sends its newest version, 4, with them, and falls back to the broker's newest version when the broker answers `UNSUPPORTED_VERSION`. | Differed | Matches |
| Each assignor of a JoinGroup request sent the member's last assignment in its user data, whichever assignor the group had chosen. Kafka tells only the chosen assignor about an assignment, so in a group that chose `range`, the `cooperative-sticky` protocol of a Java member sends generation -1, and the `sticky` protocol sends no user data. A Nisshi member sent the group's generation. A leader reads that generation only from a subscription older than version 2, so no assignment changed. | Differed | Matches |

## Broker

Checked by the trace diff against a Nisshi broker on the memory engine: each scenario's run
against Nisshi is compared with the same run against `apache/kafka:3.9.1`. These are findings
about the broker, not the client.

| Finding | Classification |
| --- | --- |
| Nisshi answers InitProducerId with a transactional id with `TRANSACTIONAL_ID_AUTHORIZATION_FAILED`, because it does not support transactions. A Java transactional producer fails in `initTransactions`, so the `read-committed` scenario has no records to read, and neither consumer's `read_committed` handling is compared against Nisshi. | Missing |
| Nisshi returns each batch with the partition leader epoch that the producer wrote, -1, while its Metadata response gives the partition leader epoch 0. Kafka's leader sets the epoch of each batch that it appends to its own. A consumer commits the epoch of the last record that it read, so a Java consumer commits leader epoch -1 to Nisshi, and 0 to Kafka. librdkafka does the same. | Differs |
| When a third member joins a stable group of two cooperative members, Nisshi can end the rebalance about 2 s later with only the new member, and logs the other two as "removed after its session timeout", although their session timeout of 45 s has not passed and they sent their last request 3 s before. Their next heartbeat gets `UNKNOWN_MEMBER_ID`, they lose their partitions without the commit of their rebalance listener, and the next owner reads those records again. Kafka waits for every member to rejoin, up to the rebalance timeout. The `cooperative-join` scenario is skipped against Nisshi for this. | Differs |
| Nisshi does not offer OffsetForLeaderEpoch, so a Java consumer does not validate a position against the log after it starts from a committed offset (KIP-320). Kafka offers versions 0 to 4, and a Java consumer that starts from a committed offset sends it. | Missing |
| Nisshi offers ListOffsets up to version 6, and Kafka up to version 9. Versions 7 to 9 add timestamps that Nisshi's storage does not look up. A Java consumer sends version 6 to Nisshi and version 9 to Kafka, with the same partitions and timestamps, and librdkafka version 6 and version 7. | Missing |

## librdkafka

Checked by the trace diff's `librdkafka` run, which runs each scenario with rust-rdkafka 0.38.0's
`BaseConsumer` over the librdkafka 2.16.0 that `rdkafka-sys` 4.11.1 bundles, and compares it with
the `java` run against `apache/kafka:3.9.1`; and by the `mixed-librdkafka` runs, groups of Java
and librdkafka members. These are findings about librdkafka, not Nisshi bugs, classified as
matches, differs, missing, or not applicable. The driver sets only the keys that a scenario
names, so a default of librdkafka that differs from Java's shows as a difference. Each row cites
the key that `diff.py` prints, under the `librdkafka:` prefix, and the source of both clients,
or says that it is observed only.

**Verdict.** Java and librdkafka consumers can share a group: in every mixed run, with either as
the leader, the group read each record once and its members owned disjoint partitions. To make a
librdkafka consumer behave as a Java one, set `partition.assignment.strategy`, `isolation.level`
and `allow.auto.create.topics` explicitly on both. Don't rely on librdkafka's `position` before a
message, on a seek right after `assign`, on a commit of partitions it returned nothing from, or,
with rust-rdkafka 0.38, on `commit_callback` for an asynchronous commit.

| Finding | Evidence | Classification |
| --- | --- | --- |
| `assign` without a `group.id` fails with `Local: Unknown group` ([`rd_kafka_assign0`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_subscription.c#L219)), and every later seek and poll fails with it. Kafka's consumer assigns, seeks and fetches without a group ([`ClassicKafkaConsumer.assign`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L559)). Impact: a librdkafka application that only assigns needs a `group.id`. | `assign-seek-pause` skips the run; `seek-after-assign` sets a `group.id` | Differs |
| A seek right after `assign` fails with `Local: Erroneous state`: librdkafka seeks only a partition whose fetcher has started ([`rdkafka_partition.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_partition.c#L1960)), and the fetcher starts after the committed offset arrives. Kafka's `seek` sets the position at once ([`ClassicKafkaConsumer.seek`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L758)). Impact: the consumer reads from the committed offset or `auto.offset.reset` instead, unless the application retries the seek. | `seek-after-assign`: `outcome:m1:events:only-librdkafka:error`, `outcome:group:records:t-0`, `trace:m1:fetch:partitions:*` | Differs |
| librdkafka looks up the committed offset of each partition, and resets each one without it, as soon as `assign` takes it ([`rd_kafka_toppar_offset_request`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_partition.c#L1694)). Kafka looks them up inside `poll`, only for a partition that still has no position ([`ConsumerUtils.refreshCommittedOffsets`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerUtils.java#L189)), so a partition that the application seeked first is never looked up. No user impact. | `seek-after-assign`: `trace:m1:apis:only-librdkafka:*`, `trace:m1:counts:OffsetFetch`, `trace:m1:counts:ListOffsets` | Differs |
| librdkafka sends one ListOffsets request for each partition that it resets ([`rd_kafka_toppar_offset_request`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_partition.c#L1760)). Kafka sends one for each broker, with every partition that it leads ([`OffsetFetcher.groupListOffsetRequests`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcher.java#L346)). No user impact. | `trace:*:counts:ListOffsets:*` | Differs |
| `position` returns the offset after the last message that the application received, or `Invalid` for a partition without one, and sends no request ([`rd_kafka_position`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka.c#L5495)). Kafka's `position` looks up the committed offset or resets the position first ([`ClassicKafkaConsumer.position`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L836)). Impact: an application can't read a position before it consumes. | `outcome:*:events:position.offset` | Differs |
| librdkafka commits stored offsets: the offset after each message that it returned to the application. `commit_consumer_state` with no message since the assignment fails with `NoOffset` (`Local: No offset stored`), and an auto-commit on close commits nothing. Kafka commits the position of every assigned partition, also one that the application read nothing from ([`commitSync`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L708)), so it commits again after a restart and commits partitions with leader epoch -1. Impact: a librdkafka listener that commits on revoke must accept `NoOffset`, and the next owner of a partition without a commit resets it. | `cooperative-join`: `outcome:m1:callbacks:commit.error`, `trace:*:fields:OffsetCommit.*`, `trace:*:counts:OffsetCommit:*`; `auto-commit`: `trace:m1:fields:OffsetCommit.*`, `trace:m1:counts:OffsetCommit:*` | Differs |
| rust-rdkafka 0.38 calls `ConsumerContext::commit_callback` for auto-commits, and never for the asynchronous commit of `commit_consumer_state` or `commit`, however long the application polls. Its consumer turns on librdkafka's `RD_KAFKA_EVENT_OFFSET_COMMIT` event and handles that event inside `poll`, but sets no `offset_commit_cb`. librdkafka gives an auto-commit a reply queue whenever the event is on ([`rd_kafka_cgrp_assigned_offsets_commit`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_cgrp.c#L4767)), and an asynchronous `rd_kafka_commit` none ([`rd_kafka_commit`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_offset.c#L387)), so it posts that commit's result only to an `offset_commit_cb` ([`rd_kafka_cgrp_propagate_commit_result`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_cgrp.c#L4369)). The commit reaches the broker. Kafka calls the callback of `commitAsync` inside a later call ([`ClassicKafkaConsumer.commitAsync`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ClassicKafkaConsumer.java#L740)). Impact: an application can't learn whether an asynchronous commit succeeded. | `commit-restart`: `outcome:m1:events:commit.error`, `TimeoutException` from the driver's own 5 s wait (`ASYNC_COMMIT_TIMEOUT`, about 100 polls, which `librdkafka.log` counts); `librdkafka.log` of `auto-commit` shows one callback, for the auto-commit on close | Differs (a rust-rdkafka bug) |
| The default `partition.assignment.strategy` is `range,roundrobin` ([`rdkafka_conf.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_conf.c#L1330)). Kafka's is `RangeAssignor,CooperativeStickyAssignor` ([`ConsumerConfig`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L419)). Both groups choose `range`, so a mixed group of default members rebalances eagerly with `range`. Impact: none in a mixed group; a librdkafka-only group of defaults never rebalances cooperatively. | `trace:*:fields:JoinGroup.protocols[].name` | Differs |
| The default `isolation.level` is `read_committed` ([`rdkafka_conf.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_conf.c#L1527)), and an OffsetFetch asks for stable offsets only under `read_committed` ([`rdkafka_assignment.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_assignment.c#L700)). Kafka's default is `read_uncommitted` ([`ConsumerConfig`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L370)), and its OffsetFetch always asks for stable offsets ([`ConsumerCoordinator`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1442)). Impact: by default librdkafka skips aborted records, which Java returns. | `trace:*:fetch:shape`, `trace:*:fields:ListOffsets.isolation_level`, `read-committed`: `trace:m2:fields:OffsetFetch.require_stable` | Differs |
| The default `allow.auto.create.topics` is false ([`rdkafka_conf.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_conf.c#L813)), and Kafka's true ([`ConsumerConfig`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L378)). Impact: a subscription to a missing topic creates it from Java, on a broker that allows it, and not from librdkafka. | `trace:*:metadata:*` | Differs |
| librdkafka fetches without a fetch session: each request sends `SessionId` 0 and `SessionEpoch` -1 ([`rdkafka_fetcher.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_fetcher.c#L3442)), as `nisshi_client::Consumer` does. Kafka's consumer keeps a session ([`FetchSessionHandler`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/FetchSessionHandler.java#L275)). No user impact; larger requests. | `trace:*:fetch:sessions` | Differs |
| librdkafka sends older versions: ApiVersions 3, FindCoordinator 2 (one `key`, [`rdkafka_request.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_request.c#L607)), JoinGroup 5 ([L2063](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_request.c#L2063)), SyncGroup 3 without the protocol type and name ([L2005](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_request.c#L2005)), Heartbeat 3 ([L2250](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_request.c#L2250)), LeaveGroup 1 with one `member_id` ([L2162](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_request.c#L2162)), Fetch 16, ListOffsets 7 ([L820](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_request.c#L820)). Kafka's consumer sends 4, 6, 9, 5, 4, 5, 17 and 9, the newest that it knows (Java side observed only). Each field that both versions carry has the same value. No user impact. | `trace:*:versions:*`, `trace:*:coordinator:*`, `trace:*:fields:SyncGroup.protocol_*`, `trace:*:fields:LeaveGroup.*` | Differs |
| A subscription carries `rack_id` `""` without `client.rack`, empty `user_data` for `range` and `roundrobin`, and generation -1 whatever the generation ([`rd_kafka_consumer_protocol_member_metadata_new`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_assignor.c#L109)). Kafka sends a null rack and null user data, and the generation of the member's last assignment ([`ConsumerProtocol.serializeSubscription`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerProtocol.java#L72)). For `cooperative-sticky`, librdkafka's user data is the sticky assignor's: the member's last assignment and generation ([`rd_kafka_sticky_assignor_get_metadata`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_sticky_assignor.c#L2092)). Kafka's is the generation alone ([`CooperativeStickyAssignor.subscriptionUserData`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java#L77)). Each leader reads the other's format. No user impact. | `trace:*:fields:JoinGroup.protocols[].metadata.*` | Differs |
| A leader's assignment has version 0 and empty user data. Kafka's has version 3 and null user data ([`ConsumerProtocol.serializeAssignment`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerProtocol.java#L147)). librdkafka side observed only. No user impact. | `trace:*:fields:SyncGroup.assignments[].assignment.*` | Differs |
| librdkafka sends its first Heartbeat as soon as it joins ([`rd_kafka_cgrp_heartbeat`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_cgrp.c#L3959)). Kafka's consumer sends it `heartbeat.interval.ms` after ([`Heartbeat.timeToNextHeartbeat`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Heartbeat.java#L114)), so a member that closes within 3 s sends none. No user impact. | `trace:*:apis:only-librdkafka:Heartbeat`, `trace:*:heartbeat:*` | Differs |
| librdkafka validates a position with OffsetForLeaderEpoch (KIP-320) only after a seek to an offset with a leader epoch ([`rdkafka_partition.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_partition.c#L1989)) or when a Metadata response raises a partition's leader epoch ([`rdkafka_topic.c`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_topic.c#L941)), never after it starts from a committed offset. Kafka validates each position that it starts from a committed offset with a leader epoch ([`ConsumerUtils.refreshCommittedOffsets`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerUtils.java#L207), [`OffsetFetcher.validatePositionsIfNeeded`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcher.java#L115)). Impact: after an unclean leader election, librdkafka may start past a truncated log without noticing. | `trace:*:apis:only-java:OffsetForLeaderEpoch` | Differs |
| librdkafka and rust-rdkafka have no `enforceRebalance` (Kafka's: [`KafkaConsumer.enforceRebalance`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java#L1741)), so the driver prints `Unsupported`, and the member does not rebalance. | `eager-takeover`: `outcome:m1:events:only-librdkafka:error`, `callbacks:only-java:*`, `trace:m1:counts:*`, `trace:m1:fields:*generation_id` | Missing |
| librdkafka's `cooperative-sticky` leader moves other partitions than Kafka's when a member joins: m2 gets `t-0` to `t-2`, where Kafka gives it `t-3` to `t-5` (both observed only: each is a valid sticky assignment, and the choice depends on tie-breaking). Impact: none for correctness; the group read each record once. | `cooperative-join`: `trace:*:fetch:partitions:*`, `trace:*:fields:Offset*`, `trace:*:apis:only-librdkafka:ListOffsets`, `trace:*:counts:ListOffsets:*` | Differs |
| librdkafka's `range` leader orders members by group instance id only when both are static, and by member id otherwise ([`rd_kafka_group_member_cmp`](https://github.com/confluentinc/librdkafka/blob/v2.16.0/src/rdkafka_assignor.c#L73)). Kafka's orders static members first ([`MemberInfo.compareTo`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractPartitionAssignor.java#L150)). In a group of a static and a dynamic member, the two give each member the other partition. Impact: a static member does not keep the same partition across a leader of the other client. | `static-restart`: `outcome:m1:events:position.offset`, `trace:*:fetch:partitions:*`, `trace:*:fields:*partition_ind*` | Differs |
| The rebalance callbacks of each rebalance, the empty assignment at the end of a cooperative one included; the records that each group read, in order of offset, each once; `auto.offset.reset` `earliest`, `latest` and `none` (librdkafka's `error`); `read_committed` skipping an aborted transaction; a static member keeping its partition while it restarts within its session timeout; `pause` and `resume`; commit and restart. | the outcomes of `cooperative-join`, `offset-reset`, `read-committed`, `commit-restart`, `auto-commit`, `static-restart` | Matches |

Mixed groups of Java and librdkafka members, with either as the leader, read each committed
record exactly once in `eager-takeover` and `static-restart` against both brokers, and in
`cooperative-join` against Kafka only (Nisshi skips that scenario), and their members owned
disjoint partitions at each labelled step. A librdkafka leader may give a member other partitions
than a Java leader (the two rows above), so `diff.py` checks that those runs cover as many
partitions as the Java run, not the same ones.

## Facade

`nisshi-rdkafka` offers rust-rdkafka 0.38's consumer API over `nisshi_client::Consumer`. Where
librdkafka and Kafka's Java consumer differ, it follows Java. Each difference below is
deliberate, and the crate documentation of `nisshi-rdkafka` lists them with the configuration
and error mappings.

| rust-rdkafka | `nisshi-rdkafka` | Classification |
| --- | --- | --- |
| `fetch_metadata`, `fetch_watermarks`, `offsets_for_timestamp`, `offsets_for_times`: the first methods that an import swap fails to find. Also `fetch_group_list`, `group_metadata`, partition queues. | Left out. | Missing in `nisshi_client::Consumer`; `offsetsForTimes` and `listTopics` are outside the plan's scope |
| A poll serves librdkafka's message and event queue. | A poll is one step of Kafka's `poll` with `max.poll.records` 1, so positions, `commit_consumer_state` and auto-commits cover exactly the messages that the application received. `max.poll.records` is refused. | Java semantics |
| Rebalance callbacks run from librdkafka's rebalance event. | They run inside a poll, `unsubscribe` or the drop, on the calling thread (a drop on a current-thread runtime closes in the background, and runs them on the consumer runtime's thread), as Kafka's `ConsumerRebalanceListener` runs. `pre_rebalance(Revoke)` runs before the consumer gives up the partitions, so a synchronous commit in it succeeds. `pre_rebalance(Assign)` runs after the consumer owns the partitions, because Kafka assigns them before `onPartitionsAssigned`. Lost partitions arrive as `Revoke`, with `assignment_lost()` set. | Java semantics |
| `ConsumerContext::rebalance` can be overridden; `Rebalance::Error` reports a failed rebalance. | Left out; never passed, because a poll returns the error. | Not applicable: librdkafka's assign calls |
| `enable.auto.offset.store`, `store_offset*`. | Left out; `enable.auto.offset.store=false` is refused. | Not applicable: Kafka has no offset store |
| `position()` returns librdkafka's stored position. | Returns Kafka's position, or `Offset::Invalid` while the consumer does not know it, without waiting for a lookup. | Shape: the method has no timeout |
| `seek` to `Stored`, `Invalid` or `OffsetTail`; an assignment with `OffsetTail`. | Refused. An assignment with `Stored` or `Invalid` starts at the committed offset. | Java can't express them |
| `Timeout::Never` on a commit or a lookup waits forever. | Waits `default.api.timeout.ms`. | Java semantics |
| `commit_callback` runs for auto-commits too. | Runs only for the facade's commits. | Java reports no auto-commit |
| `subscribe` with `^pattern`. | Refused. | Missing in `nisshi_client::Consumer` |
| `unassign` while subscribed clears only the assignment. | Gives up the subscription too, as Kafka's `assign` with an empty set. | Java semantics |
| librdkafka configuration keys. | Five renamed (`metadata.broker.list`, `fetch.wait.max.ms`, `fetch.message.max.bytes`, `sasl.mechanisms`, `auto.commit.enable`), `sasl.username`/`sasl.password` built into `sasl.jaas.config`, the PEM keys `ssl.ca.location` (a file), `ssl.ca.pem`, `ssl.certificate.*` and `ssl.key.*` turned into PEM trust and key stores, `ssl.endpoint.identification.algorithm=none` turned into the empty value, `enable.partition.eof=false`, `enable.auto.offset.store=true` and `enable.ssl.certificate.verification=true` dropped, every other librdkafka-only key refused by name, with a replacement key where one exists. Values follow Java (`auto.offset.reset` has no `smallest`/`largest`). | Java semantics |
| `group.protocol=consumer` (KIP-848). | Refused. | Out of scope |
| `TopicPartitionListElem` from `elements()` can change; `Message::payload_mut`; any `AsyncRuntime`; a context that borrows. | Read-only elements; `payload_mut` left out (unsafe); Tokio only; `'static` contexts. | Shape: safe Rust and `nisshi-client`'s runtime |
| Blocking calls block the calling thread. | The same: on a current-thread Tokio runtime a synchronous commit or a lookup stops the runtime for up to `default.api.timeout.ms`, and a rebalance callback for as long as it runs. Only the drop avoids it, by closing in the background. | Shape: rust-rdkafka's methods are synchronous |
| A `KafkaError` holds only its code. | The same; the cause is logged once where the error is made. Errors and `Debug` hide secret values. | Shape: rust-rdkafka's variants |
| `assign` without a `group.id` fails with `Local: Unknown group`. | Assigns, seeks and fetches without a group. | Java semantics |
| A seek right after `assign` fails until librdkafka starts fetching the partition. | Moves the position at once. | Java semantics |
| `commit_consumer_state` with no message since the assignment fails with `NoOffset`. | Commits the position of each assigned partition. | Java semantics |
| `commit_callback` runs for auto-commits only: rust-rdkafka 0.38 sets no `offset_commit_cb`, so librdkafka reports no asynchronous `commit` or `commit_consumer_state` to it. | Runs inside a later poll for each asynchronous commit of the facade. | Java semantics |
| `enforce_rebalance` does not exist. | Does not exist either. | Shape: rust-rdkafka's API |
| A poll returns `None` after it runs a rebalance callback, before its timeout. | The same. Kafka's `poll` goes on until it has records or its timeout passes, so a driver that checks the assignment between polls sees it change one rebalance at a time. | Shape: rust-rdkafka's poll |
| A dropped `MessageStream` or `recv` future. | Safe: each step and its rebalance callbacks run without an await, so a drop can't leave a rebalance half done. | Matches |

## Open, for the group membership step

- `GroupConsumer` offers `uniform`, which Kafka's classic protocol does not know, and offers it
  before `cooperative-sticky`. Kafka's consumer offers `range` and `cooperative-sticky` by default.
- `GroupConsumer` offers `cooperative-sticky`, but does not follow the cooperative protocol: it
  does not revoke a partition that leaves its assignment, and does not rejoin after a revocation.
- `GroupConsumer` does not send the `sticky` user data, so a `sticky` group never keeps a
  partition with its previous owner.
- The leader assigns from the metadata it had when it was built, which covers only its own
  topics. Kafka's leader fetches metadata for the topics of every member first.
- The leader falls back to `range` for a protocol it does not know. Kafka's leader fails.
