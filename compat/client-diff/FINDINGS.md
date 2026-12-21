# Findings: Nisshi's consumer client against Kafka's Java consumer

Each finding compares `nisshi-client` and `nisshi-sans-io` with Apache Kafka 3.9.1's Java
consumer (`kafka-clients`), and is classified as in AGENTS.md: matches, stricter, looser, or not
applicable by design.

## Assignors

Checked by `assignor/`: 1,099 cases, from Kafka's assignor tests and seeded random groups.
`range` and `roundrobin` must give Kafka's assignment in all 231 of theirs. Of the 868
`sticky` and `cooperative-sticky` cases:

- 794 must give Kafka's assignment: those in which Kafka visits the members in member id order,
  as Nisshi does, and gives a valid assignment.
- 52 must give an assignment with the same properties as Kafka's. The partition counts are the
  same, sorted, without the member each belongs to, so two members may swap counts. As many
  partitions stay with their owner, go back to an earlier owner, or stay unassigned. A leader
  that breaks ties in another order gives members other partitions.
- 22 must only give a valid assignment, whatever order Kafka visits the members in, because
  Kafka's assignor threw (1) or gave an assignment that is not valid for another reason (21).

A valid assignment gives only partitions of subscribed topics. A valid `cooperative-sticky`
assignment also gives a claimed partition only to its only latest claimant, the member that
alone claims it in the highest generation that any member claims it in, and leaves a partition
unassigned only while some member claims it. Kafka's breaks the latest-claim rule in 20
cases, so in those the comparison is with Kafka's assignment without those partitions. In one
ordered case, claims-24, Nisshi also gives at once a partition that Kafka withholds from its
only latest claimant. `LATEST_CLAIM_CORRECTIONS` in the oracle names that one partition. Every
ordered case in which Kafka's assignment, with these corrections, is valid must match it
exactly.

| Finding | Was | Now |
| --- | --- | --- |
| `range` and `roundrobin` ordered members by member id only. Kafka orders static members first, by group instance id, so a static member keeps its partitions when it rejoins with a new member id. | Differed | Matches |
| `cooperative-sticky` was the round-robin assignment. It could give a partition to one member while another member still owned it, which the cooperative protocol forbids, so two members of a mixed Java and Nisshi group could consume one partition at once. | Differed | Matches |
| `sticky` did not exist. | Missing | Matches |
| A subscription of a version above 3 failed to decode, and failed the whole assignment. Kafka reads it as version 3. | Stricter | Matches |
| Encoding a subscription of a version above 3 panicked. Kafka writes it as version 3. | Panic | Matches |
| A subscription that held more than 1,024 topics or partitions in one array failed to decode, and failed the whole assignment. Kafka limits only the size of the whole message. | Stricter | Matches |
| The sticky assignors break ties between members in member id order, and Kafka breaks them in `HashMap` order. Each gives a valid assignment with the same sorted partition counts and as many partitions kept by their owners, but a member can get other partitions, or one more or fewer, than under a Kafka leader. The oracle compares exactly the cases in which the two orders agree, and compares the others by the same properties as the 52 cases above. Kafka's own order is a `HashMap`'s, which no application can rely on, so any order of ties is as valid. | | Not applicable by design |
| The sticky assignors drop each claim of a partition that does not exist, and count a partition that a member claims more than once as one claim, which the member keeps. Kafka keeps a partition of a subscribed topic whatever its index, and a member that claims one partition twice loses it. A Kafka consumer sends neither, and the leader would otherwise expand and compare every claim that a member chooses to send. | | Stricter |
| The sticky assignors read a topic that a member's subscription repeats once. In the [general assignment](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractStickyAssignor.java#L975-L981), Kafka counts a member once for each occurrence of a topic in its subscription. A Kafka consumer's subscription is a set, so it never repeats a topic. | | Stricter |
| `cooperative-sticky` gives a claimed partition at once only to its only latest claimant, the member that alone claims it in the highest generation that any member claims it in, and withholds it from every other member until its claimants give it up. In the assignment for members with different subscriptions, Kafka's [`computePartitionsTransferringOwnership`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/CooperativeStickyAssignor.java#L131-L155) counts any claim as ownership, also one in an earlier generation, so it can give a partition to a former owner while its current owner still holds it, and two members consume it at once; it also gives a partition at once to one of two members that claim it in the same generation. Kafka withholds a tie from both only for equal subscriptions. [franz-go](https://github.com/twmb/franz-go/blob/v1.22.2/pkg/kgo/group_balancer.go#L1195-L1242) ignores claims in an earlier generation too, but lets a claimant of a tie keep a partition that its plan gives it. Nisshi withholds a tie from every claimant, because the claimants' positions may disagree. Once both have given the partition up, its next owner resumes from the group's committed offset if there is one. Otherwise, as in Kafka 3.9.1's [`SubscriptionState`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/SubscriptionState.java#L787-L800), it starts where `auto.offset.reset` puts it, or fails when that is `none`. | | Stricter |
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
| The consumer always fetches from the leader, and refuses a `client.rack`. Kafka sends its rack, and fetches from the preferred read replica that a broker with a `replica.selector.class` names for it. Such a broker's leader returns no records to a consumer that it sends elsewhere, so a consumer with a rack would stall. | Stricter |
| The consumer reads only batches of magic 2, and fails on an older batch as on a corrupt one. Kafka's consumer reads magic 0 and 1 too. A broker returns magic 2 to a Fetch request of version 4 or later. | Stricter |
| An empty `group.id` means no group. Kafka 3.9.1 joins a group named `""`, which the broker refuses with `INVALID_GROUP_ID`. | Looser |
| The consumer looks up committed offsets and resets positions as soon as a partition needs it. Kafka does this inside `poll` and `position` only. The requests are the same. | Not applicable by design |
| `pause` and `resume` change no partition when one of them is not assigned. Kafka changes the partitions before the unassigned one, then throws. | Stricter |
| Pattern subscriptions are not offered. | Missing |
| A fetch response whose records hold no complete batch for a partition decodes without records for it, and the consumer fetches the same offset again. Kafka raises `Failed to make progress reading messages` from `poll` (its `testFetchRequestInternalError`). Kafka's broker returns at least one complete batch from Fetch version 3, so only a broker that misbehaves sends such a response. A cut last batch after complete ones decodes as Kafka reads it: the consumer keeps the complete batches. | Looser |
| The consumer decodes a whole batch at once, within a budget of `min(MAX_DECODED_BATCH_BYTES, 16 × max(max.partition.fetch.bytes, the size of the batch's record data, without its header))`. `MAX_DECODED_BATCH_BYTES` is the codec's limit of 100 MiB. It fails on a batch that decodes to more, as on a corrupt batch. Kafka decompresses a batch as a stream, and reads any batch. | Stricter |
| The consumer treats a broker of a Metadata response whose port is not a TCP port as unknown. | Stricter |
| The consumer and its member can each have a Metadata request in flight, and the consumer keeps the brokers and each topic of the latest request whose response it has read, so a late response to an earlier request changes nothing. Kafka's client sends one Metadata request at a time ([`hasFetchInProgress`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L1127-L1134)), so its responses never arrive out of order. | Not applicable by design |
| A Metadata update before the periodic refresh, such as one for a lost leader, leaves out each topic name that the broker refused as invalid, and only the periodic refresh, every `metadata.max.age.ms`, asks for it again and raises `InvalidTopics` again. Kafka asks for every subscribed topic in each update ([`ConsumerMetadata`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerMetadata.java#L68-L76)), and raises the error after each. The application sees the error less often. | Looser |
| With auto-commit on, Kafka commits what the application consumed before every JoinGroup request, and waits for the commit. The consumer commits only when the member gives up partitions in a rebalance, and passes on the revocation after the commit. A cooperative member that gives up no partition therefore rejoins without a commit. It keeps its partitions, so the next auto-commit covers them. | Looser |
| With auto-commit on, when a cooperative rebalance ends and moves a partition away, the consumer commits before the revocation, and Kafka does not commit. The member rejoins only after the revocation, so the next owner of the partition commits after it. | Looser |
| When the application does not acknowledge a revocation or a loss in time, within `max.poll.interval.ms` before a join, or the shorter of `close_timeout` and `request_timeout` before a leave, the member joins or leaves without it and raises `MemberEvent::RevocationTimedOut`. `ClassicConsumer` handles that event itself and raises no event of its own: it forgets the partitions' positions, so they leave `assignment()` and no later commit of the consumer's positions names them. Kafka runs its rebalance listener to its end before it joins or leaves ([`joinPrepareTimer`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L713-L763), [`close`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L976-L989)). The application handles a revocation outside the consumer, which cannot wait for it without a bound, so another member may start on partitions that the application still handles. | Looser |
| An asynchronous commit that waits for the coordinator fails as retriable after the request timeout. Kafka fails it when one lookup of the coordinator fails. | Looser |
| The auto-commit timer starts at the first `assign` or `poll`. Kafka starts it when it builds the consumer. Each assignment of the group restarts the timer in both. | Looser |
| `commitSync` and `committed` fail at once with a timeout whose deadline an `Instant` can't hold, such as `Duration::MAX`. Kafka converts the timeout to milliseconds, which throws `ArithmeticException` above `Long.MAX_VALUE` milliseconds (about 292 million years), and then caps the deadline at `Long.MAX_VALUE`. An `Instant` holds more than that on the platforms that Nisshi runs on, so Nisshi accepts some timeouts that Kafka refuses. An application passes such a timeout only to mean that it waits for ever. | Looser |
| An OffsetFetch response of version 8 or later without a result for the consumer's group, also one without any group results, fails the lookup with `GroupMissingFromResponse`. Kafka's lookup fails too, with a `NullPointerException` on the missing group's error ([`OffsetFetchResponse`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/OffsetFetchResponse.java#L319-L324), [`ConsumerCoordinator`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1456-L1458)), before it resets a position. | Matches |
| The consumer reports the outcome of a commit, and of `committed`, as an event, and reports the outcomes of commits in the order of the calls. Kafka calls the callback of an asynchronous commit inside the next call of the application, and blocks in `commitSync` and `committed`. | Not applicable by design |
| A commit that waits across a rebalance, for a backoff or for the coordinator, fails with `CommitFailed` instead of committing with the next generation. Kafka's commit cannot wait across a rebalance, because it blocks the `poll` that rebalances. | Not applicable by design |
| `nisshi_client::Consumer` sends a request for any broker to a bootstrap broker, and tries the next bootstrap broker after a failed connection. Kafka sends it to its least loaded known broker, from the brokers of its last Metadata response. A single-node broker is its own bootstrap broker. | Not applicable by design |
| `nisshi_client::Consumer` refuses a response frame larger than its limit, and reads none of it. Until a connection is set up, the limit is 64 KiB: for the responses of the SASL exchange, and for the ApiVersions response that follows the login. The TLS handshake has no Kafka frames. After it, the limit is the larger of `fetch.max.bytes` and `max.partition.fetch.bytes`, plus 100 MiB, for every response, Metadata included, not only Fetch. It logs the refusal with the broker, the size and the limit, and the next `poll` fails with it. Kafka reads a frame of any size. Any response over its limit can fail a poll. The client grows its buffer in chunks as it reads the response. | Stricter |
| `nisshi_client::Consumer` keeps at most 128 connections, and closes the least recently used idle one to open another. Kafka opens a connection to every broker that it sends to. | Stricter |
| Once the connection is ready, after the TLS handshake and the SASL login, both clients send their newest ApiVersions request. On `UNSUPPORTED_VERSION`, both send it again on the same connection, at the broker's advertised maximum, or version 0 if the broker omits it. `nisshi_client::Consumer` retries only once. Kafka retries again whenever a request above version 0 gets `UNSUPPORTED_VERSION` ([`NetworkClient`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L973-L996)), so it differs only with a broker that refuses the version it advertised. `nisshi_client::Consumer` fails the attempt on any other error. With SASL, Kafka's client also sends ApiVersions at version 0 before the SASL handshake, to choose the SaslHandshake and SaslAuthenticate versions ([`SaslClientAuthenticator`](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/security/authenticator/SaslClientAuthenticator.java#L246-L263)). `nisshi_client::Consumer` sends SaslHandshake and SaslAuthenticate at version 1, which brokers since Kafka 2.2 support, and needs no exchange before the handshake. | Not applicable by design |
| `nisshi_client::Consumer::commit_async` returns a future of the outcome. Kafka calls the commit's callback inside a later call of the application. Outcomes resolve in the order of the calls, as Kafka's callbacks run. | Not applicable by design |
| A `RebalanceListener` callback returns nothing, so it can't fail `poll`. Kafka rethrows an exception of the listener from `poll`, after the rebalance step. | Looser |
| `nisshi_client::Consumer::poll` waits for records until its timeout. Kafka's `poll` also returns an empty list early, when a fetch only moved a position past control records or an aborted transaction. | Looser |
| `nisshi_client::Consumer` joins the group, and rejoins after `enforce_rebalance`, as soon as its driver can send the request. Kafka joins inside `poll`. Kafka runs the listener's assignment callbacks only inside `poll`, and its revocation callbacks inside `poll`, `unsubscribe` and `close`. Nisshi can run both kinds of callback inside all three calls: when the driver finishes a join after a `poll` returns, the next `unsubscribe` or `close` runs the queued assignment callback before the revocation. | Looser |
| `nisshi_client::Consumer::subscribe` with no topics, and `assign` with no partitions, unsubscribe without running the listener: the listener of the subscription that ends runs inside the next `poll`, `unsubscribe` or `close`, because these calls are synchronous and the listener is asynchronous. Until then the member waits to leave, for at most the close timeout, and a later `subscribe` or `assign` fails with `MemberError::Leaving`. Kafka's run the listener before they return, and a later `subscribe` succeeds. `Consumer::unsubscribe` runs it before it returns, also after an auto-commit that holds back the revocation. | Looser |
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
| Nisshi returns each batch with the partition leader epoch that the producer wrote, -1, while its Metadata response gives the partition leader epoch 0. Kafka's leader sets the epoch of each batch that it appends to its own. A consumer commits the epoch of the last record that it read, so a Java consumer commits leader epoch -1 to Nisshi, and 0 to Kafka. | Differs |
| When a third member joins a stable group of two cooperative members, Nisshi ended the rebalance about 2 s later with only the new member, and logged the other two as "removed after its session timeout", although their session timeout of 45 s had not passed and they had sent their last request 3 s before. Their next heartbeat got `UNKNOWN_MEMBER_ID`, they lost their partitions without the commit of their rebalance listener, and the next owner read those records again. Kafka waits for every member to rejoin, up to the rebalance timeout. Seen once, on 2026-12-09; 18 later runs of `cooperative-join` against Nisshi did not reproduce it, with the broker of that commit and of later ones. The scenario runs against Nisshi, so a broker log of `removed after its session timeout` in it is this finding. | Not reproduced |
| Nisshi does not offer OffsetForLeaderEpoch, so a Java consumer does not validate a position against the log after it starts from a committed offset (KIP-320). Kafka offers versions 0 to 4, and a Java consumer that starts from a committed offset sends it. | Missing |
| Nisshi offers ListOffsets up to version 6, and Kafka up to version 9. Versions 7 to 9 add timestamps that Nisshi's storage does not look up. A Java consumer sends version 6 to Nisshi and version 9 to Kafka, with the same partitions and timestamps. | Missing |

## Facade

`nisshi-rdkafka` offers rust-rdkafka 0.38's consumer API over `nisshi_client::Consumer`. Where
librdkafka and Kafka's Java consumer differ, it follows Java. Each difference below is
deliberate, and the crate documentation of `nisshi-rdkafka` lists them with the configuration
and error mappings.

| rust-rdkafka | `nisshi-rdkafka` | Classification |
| --- | --- | --- |
| `fetch_metadata`, `fetch_watermarks`, `offsets_for_timestamp`, `offsets_for_times`: the first methods that an import swap fails to find. Also `fetch_group_list`, `group_metadata`, partition queues. | Left out. | Missing in `nisshi_client::Consumer`; `offsetsForTimes` and `listTopics` are outside the plan's scope |
| A poll serves librdkafka's message and event queue. | A poll is one step of Kafka's `poll` with `max.poll.records` 1, so positions, `commit_consumer_state` and auto-commits cover exactly the messages that the application received. `max.poll.records` is refused. | Java semantics |
| Rebalance callbacks run from librdkafka's rebalance event. | They run inside a poll, `unsubscribe` or the drop, on the calling thread (a drop on a current-thread runtime closes on a thread of its own, and runs them there), as Kafka's `ConsumerRebalanceListener` runs. `pre_rebalance(Revoke)` runs before the consumer gives up the partitions, so a synchronous commit in it can commit their offsets. The commit fails when the partitions are lost, and can fail for other reasons, such as a timeout or a rebalance that the coordinator started, so check `assignment_lost()` and handle the commit's error, whatever `assignment_lost()` returns. `pre_rebalance(Assign)` runs after the consumer owns the partitions, because Kafka assigns them before `onPartitionsAssigned`. Lost partitions arrive as `Revoke`, with `assignment_lost()` set. | Java semantics |
| `ConsumerContext::rebalance` can be overridden; `Rebalance::Error` reports a failed rebalance. | Left out; never passed, because a poll returns the error. | Not applicable: librdkafka's assign calls |
| `enable.auto.offset.store`, `store_offset*`. | Left out; `enable.auto.offset.store=false` is refused. | Not applicable: Kafka has no offset store |
| `position()` returns librdkafka's stored position. | Returns Kafka's position, or `Offset::Invalid` while the consumer does not know it, without waiting for a lookup. | Shape: the method has no timeout |
| `seek` to `Stored`, `Invalid` or `OffsetTail`; an assignment with `OffsetTail`. | Refused. An assignment that adds a partition with `Stored` or `Invalid` starts it at the committed offset. | Java can't express them |
| `assign` restarts a partition that stays assigned, with `Stored` or `Invalid`, at its committed offset. | The partition keeps its position; `Offset::Offset(n)` reads it again from `n`. | Java semantics |
| A synchronous commit takes no timeout, and waits without a bound. | Its request retries for at most `default.api.timeout.ms`. Meanwhile the call waits for the commits before it to end, and it returns once both ended and their callbacks and its own ran. | Java semantics |
| A commit list may name a partition twice. | Refused with `InvalidArgument`, without the callback. | Java's commits take a map |
| Asynchronous commits queue without a bound. | While 1,024 commits wait for their callbacks, an asynchronous commit waits for the commits before it, unless a commit callback makes it. | Bounds the queue behind a callback that blocks, without `QueueFull` |
| `committed` and `committed_offsets` with `Timeout::Never` wait without a bound. | Only `Timeout::Never` selects `default.api.timeout.ms`; a finite timeout waits that long. | Java semantics |
| `commit_callback` runs for auto-commits too. | Runs only for the facade's commits. | Java reports no auto-commit |
| `subscribe` with `^pattern`. | Refused. | Missing in `nisshi_client::Consumer` |
| `unassign` while subscribed clears only the assignment. | Gives up the subscription too, as Kafka's `assign` with an empty set. | Java semantics |
| librdkafka configuration keys. | Five renamed (`metadata.broker.list`, `fetch.wait.max.ms`, `fetch.message.max.bytes`, `sasl.mechanisms`, `auto.commit.enable`), `sasl.username`/`sasl.password` built into `sasl.jaas.config`, the PEM keys `ssl.ca.location` (a file), `ssl.ca.pem`, `ssl.certificate.*` and `ssl.key.*` turned into PEM trust and key stores, `ssl.endpoint.identification.algorithm=none` turned into the empty value, `enable.partition.eof=false`, `enable.auto.offset.store=true` and `enable.ssl.certificate.verification=true` dropped, every other librdkafka-only key refused by name, with a replacement key where one exists. Values follow Java (`auto.offset.reset` has no `smallest`/`largest`). | Java semantics |
| `group.protocol=consumer` (KIP-848). | Refused. | Out of scope |
| `TopicPartitionListElem` from `elements()` can change; `Message::payload_mut`; any `AsyncRuntime`; a context that borrows. | Read-only elements; `payload_mut` left out (unsafe); Tokio only; `'static` contexts. | Shape: safe Rust and `nisshi-client`'s runtime |
| Blocking calls block the calling thread. | The same: on a current-thread Tokio runtime a synchronous commit stops the runtime until its request, which takes at most `default.api.timeout.ms`, and the commits before it ended, and the callbacks ran; a lookup for up to its timeout, or `default.api.timeout.ms` for `Timeout::Never`; a rebalance callback for as long as it runs. Only the drop avoids it, by closing on a thread of its own. | Shape: rust-rdkafka's methods are synchronous |
| A `KafkaError` holds only its code. | The same; the cause is logged once where the error is made. Errors and `Debug` hide secret values. | Shape: rust-rdkafka's variants |
| A dropped `MessageStream` or `recv` future. | Safe: each step and its rebalance callbacks run without an await, so a drop can't leave a rebalance half done. | Matches |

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
