# Compatibility and feature status

This page describes the `main` branch. To read it for a release, open `docs/compatibility.md` at
that release's tag.

Nisshi implements the Apache Kafka® wire protocol. It answers the Kafka APIs that clients and
admin tools use, and it does not implement the APIs that Kafka brokers and KRaft controllers use
between themselves. Every Nisshi broker reports itself as the only broker in the cluster, with
node ID 111, and the storage engine holds all the state.

The tables compare the PostgreSQL, SQLite, in-memory and S3 storage engines. The in-memory and S3
engines share one implementation, so their columns are the same. The tables do not cover Turso,
which is experimental, or SlateDB, which is deprecated.

The [storage engine table](storage.md) gives each engine's status, and
[What CI tests on each storage engine](../CONTRIBUTING.md#what-ci-tests-on-each-storage-engine)
gives the checks that CI runs on each engine.

- [Kafka APIs](#kafka-apis)
- [Topic configuration](#topic-configuration)
- [Kafka clients tested](#kafka-clients-tested)

In the tables:

- **Yes**: the engine supports it as Apache Kafka does.
- **Partial**: the engine supports it, with the differences in the Notes column.
- **No**: the engine does not support it.

## Kafka APIs

The Versions column gives the versions that the broker advertises in its ApiVersions response. A
dash means that the broker does not advertise the API. If a client sends a request for an API
that the broker does not advertise, the broker closes the connection and does not answer. A
client that reads the ApiVersions response first does not send such a request.

### Produce and fetch

| API | Key | Versions | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --: | --- | --- | --- | --- | --- | --- |
| Produce | 0 | 3-11 | Yes | Yes | Yes | Yes | Versions 0-2 use the message set format, which Nisshi does not decode. Some topic configs do not apply, see [Topic configuration](#topic-configuration). The broker rejects a `CreateTime` record more than an hour ahead of its clock with INVALID_TIMESTAMP, as Kafka 4.0 does by default. Kafka 3.9.1 accepts any future timestamp, and Nisshi has no setting to change the limit. A request with `acks` of 1 or -1 has a deadline: the smaller of its `timeout_ms` and 20 s, where a `timeout_ms` of 0 or less means 20 s. The broker writes up to 4 partitions of a request at once (1 on the SQLite and Turso engines, which have one writer, and on the object store engines, where every idempotent produce rewrites one object for the cluster; on PostgreSQL each request writes its first partition without taking a permit from the shared pool, and the writes beyond the first share a process-wide pool of a quarter of the connection pool, set by `pool_max_size`, so raising `pool_max_size` raises it; a request that finds no free place in that pool writes its partitions one at a time, and a write that the deadline left running keeps its place until it ends; a partition takes its place right before its write starts, after it validated its batch and got its decoded-batch budget), the writes to one partition in the order of the request, and answers the partitions in the order of the request. Kafka answers them in the order of its own map, and a client matches each answer to its partition by name and index. At the deadline each partition that it has not started, including one that still waited for a write slot, answers `REQUEST_TIMED_OUT`, the partitions that it wrote keep their offsets, and a write in progress is not stopped. A partition whose write is in progress at the deadline, of which a request can have up to 4, also answers `REQUEST_TIMED_OUT`, and its batch can still be stored, as in Kafka after the acks time out. Until that write ends, the broker answers `REQUEST_TIMED_OUT` to an idempotent produce from the same producer to the same partition without starting it, so that a retry is not stored twice. A produce from another producer, and a batch with no producer ID, is not held. Kafka's `timeout_ms` only bounds the wait for replicas, and its append does not wait, so Kafka has no partition that was not started. The 20 s bound holds for each request from when the broker reads it. A client that pipelines requests on one connection (the Java producer sends up to 5) has the second one read only after the first is answered, so with a stalled engine the second answers about 20 s after the first, which can be past the client's own timeout. A request with `acks` of 0 has no deadline. |
| Fetch | 1 | 0-17 | Yes | Yes | Yes | Yes | Every fetch is a full fetch, because the broker does not keep incremental fetch sessions (KIP-227). |
| ListOffsets | 2 | 0-9 | Yes | Yes | Yes | Yes | Every version accepts latest (`-1`) and earliest (`-2`). Version 7 adds max timestamp (`-3`), version 8 earliest local (`-4`) and version 9 latest tiered (`-5`). Other negative timestamps and lookups that need a newer version return `UNSUPPORTED_VERSION`. Without tiered storage, `-4` answers the earliest offset and `-5` answers offset and leader epoch -1. SlateDB cannot answer `-3`, so its broker advertises versions 0-6. See [Maximum timestamp](#maximum-timestamp). |
| DeleteRecords | 21 | 0-2 | Yes | Yes | Yes | Yes | Removes records from the Kafka log only. A data lake table keeps its rows, see [Data lake](data-lake.md#removing-records-from-a-topic). |
| OffsetForLeaderEpoch | 23 | – | No | No | No | No | |

### Maximum timestamp

ListOffsets returns the lowest offset with the largest timestamp at or after the log start.
Kafka can still answer a deleted record while it remains in a log segment. Under
`read_committed`, both brokers return offset -1 if the winning offset is at or above the last
stable offset. Neither looks for an earlier match.

[Kafka 3.9.1](https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/record/MemoryRecords.java#L692-L695)
and Nisshi use the broker's clock to timestamp commit and abort markers. If a marker has the
largest timestamp, ListOffsets can return its offset.

PostgreSQL, SQLite and Turso read every record of the partition at or after the log start.
The memory and S3 engines first read every batch if they need to rebuild an incomplete time
index. With a complete index they scan from the newest entry to the first record with the
largest timestamp. If DeleteRecords removed that record, they can scan to the end of the
partition and check earlier entries.

All partitions in one request share a five-second deadline. Any partition still waiting at
the deadline gets `REQUEST_TIMED_OUT`, even if it was waiting behind another partition.

### Topics and configuration

| API | Key | Versions | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --: | --- | --- | --- | --- | --- | --- |
| Metadata | 3 | 0-12 | Yes | Yes | Yes | Yes | The broker creates a missing topic, with `--num-partitions` partitions (default 1), if the client allows automatic topic creation and `--auto-create-topics-enable` is `true` (the default). If the missing topics of one request would need more than 10,000 partitions in total, the broker creates none of them, as Kafka does. The broker does not auto-create `__consumer_offsets` or the other internal topic names, see the paragraph after this table. |
| CreateTopics | 19 | 0-7 | Yes | Yes | Yes | Yes | A topic with `num_partitions` of -1 gets `--num-partitions` partitions (default 1). The broker accepts a `replication_factor` above 1, where Kafka answers `INVALID_REPLICATION_FACTOR` when the factor is larger than the number of brokers. Metadata then lists node 111 once for each replica, all in sync, and lists at most 64 replicas. There is only one copy of the data. Nisshi accepts the factor so that a client or a tool that asks for three replicas of a single node keeps working, and one that reads a topic's replica count back sees the count that it asked for. |
| DeleteTopics | 20 | 0-6 | Yes | Yes | Yes | Yes | A storage failure on one topic answers that topic `REQUEST_TIMED_OUT` (it may clear on a retry) or `UNKNOWN_SERVER_ERROR`. The other topics are still deleted. If a topic fails in storage after the request's `timeout_ms` has passed, the topics not yet tried answer `REQUEST_TIMED_OUT` without a try, and the log has one `warn` line with their count. Kafka answers a timeout with one code for the whole request. librdkafka with an `operation_timeout` of 0 reports `REQUEST_TIMED_OUT` as success. |
| DescribeConfigs | 32 | 0-4 | Partial | Partial | Partial | Partial | Lists every Kafka 3.9.1 topic config: each config set on the topic, and Kafka's default for each other config, as [Topic configuration](#topic-configuration) describes. The list does not include synonyms. Describing a broker, for example with `kafka-configs --describe --entity-type brokers`, returns an empty list. Describing a broker logger, for example with `kafka-configs --describe --entity-type broker-loggers`, returns an empty list for the broker's node id, where Kafka lists its log4j loggers, and `INVALID_REQUEST` for any other name, including an empty one. Because that list is empty, `kafka-configs --alter --entity-type broker-loggers --entity-name 111`, with `--add-config` or `--delete-config`, fails with `Invalid broker logger(s)` and the logger names. `kafka-configs` describes the loggers first and finds none, so the request never reaches the broker. Nisshi has no log4j loggers, so set its log level with `RUST_LOG`. |
| AlterConfigs | 33 | – | No | No | No | No | Use IncrementalAlterConfigs. |
| CreatePartitions | 37 | – | No | No | No | No | You cannot add partitions to an existing topic. |
| IncrementalAlterConfigs | 44 | 0-1 | Partial | Partial | Partial | Partial | Changes topic configs, including APPEND and SUBTRACT on list configs. The broker accepts a change to a broker config, for example with `kafka-configs --alter --entity-type brokers`, and ignores it. |
| ListPartitionReassignments | 46 | 0 | Yes | Yes | Yes | Yes | Always answers an empty list of reassignments. |
| DescribeCluster | 60 | 0-1 | Yes | Yes | Yes | Yes | A storage failure answers `KAFKA_STORAGE_ERROR` (it may clear on a retry) or `UNKNOWN_SERVER_ERROR`, with no brokers, and the connection stays open. The Java admin client reports either code at once. |
| DescribeTopicPartitions | 75 | 0 | Partial | Partial | Partial | Partial | Does not return a cursor for the next page. |

DescribeLogDirs (35), AlterReplicaLogDirs (34), ElectLeaders (43), AlterPartitionReassignments
(45) and UpdateFeatures (57) manage replicas, log directories and features on Kafka brokers.
Nisshi does not implement them, because the storage engine holds all the state.

Nisshi keeps committed offsets, group state and producer IDs in its storage engine, not in topics,
so it has no `__consumer_offsets`, `__transaction_state` or `__share_group_state` topic. Metadata
answers UNKNOWN_TOPIC_OR_PARTITION for each of these names and does not auto-create them, where
Kafka 3.9.1 auto-creates `__consumer_offsets` with the group coordinator's settings, such as 50
partitions and `cleanup.policy=compact`. CreateTopics creates a topic with one of these names, as
Kafka does, and that topic is an ordinary topic that holds none of the broker's state. Nisshi
refuses to create `__cluster_metadata`, the name of Kafka's KRaft metadata log, as Kafka 3.9.1
does: CreateTopics answers INVALID_REQUEST with the message `Creation of internal topic
__cluster_metadata is prohibited.`, and Metadata answers UNKNOWN_TOPIC_OR_PARTITION and does not
auto-create it. A topic with one of these four names that an earlier version of Nisshi
auto-created stays until it is deleted, and Metadata keeps listing it with no error, while it holds
none of the broker's state.

### Consumer groups

[Consumer groups and offsets](consumer-groups.md) explains how groups and committed offsets work,
with an example and the limits of this build.

| API | Key | Versions | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --: | --- | --- | --- | --- | --- | --- |
| OffsetCommit | 8 | 0-9 | Yes | Yes | Yes | Yes | Answers OFFSET_METADATA_TOO_LARGE for a partition whose metadata is longer than 4096 characters, the default of Kafka's `offset.metadata.max.bytes`. Nisshi does not make the limit configurable. A version 1 commit with a negative `CommitTimestamp`, such as the default of -1, stores no commit time, as a version 2 or later commit does. Kafka stores the time of the commit for -1. |
| OffsetFetch | 9 | 0-9 | Yes | Yes | Yes | Yes | |
| FindCoordinator | 10 | 0-6 | Yes | Yes | Yes | Yes | Answers with the broker that receives the request. A storage failure answers `COORDINATOR_NOT_AVAILABLE` (it may clear on a retry, and clients retry it) or `UNKNOWN_SERVER_ERROR`, with no node, and the connection stays open. |
| JoinGroup | 11 | 0-9 | Partial | Partial | Partial | Partial | A consumer group cannot change to the `cooperative-sticky` assignor with a rolling restart ([#1051]). |
| Heartbeat | 12 | 0-4 | Yes | Yes | Yes | Yes | |
| LeaveGroup | 13 | 0-5 | Yes | Yes | Yes | Yes | |
| SyncGroup | 14 | 0-5 | Yes | Yes | Yes | Yes | |
| DescribeGroups | 15 | 0-5 | Yes | Yes | Yes | Yes | |
| ListGroups | 16 | 0-5 | Yes | Yes | Yes | Yes | |
| DeleteGroups | 42 | 0-2 | Yes | Yes | Yes | Yes | |
| OffsetDelete | 47 | – | No | No | No | No | [#964] |
| ConsumerGroupHeartbeat | 68 | – | No | No | No | No | Nisshi does not support the KIP-848 consumer group protocol. Consumers use the classic protocol. |
| ConsumerGroupDescribe | 69 | 0 | Yes | Yes | Yes | Yes | Answers GROUP_ID_NOT_FOUND for each group, as Kafka does for a classic group, because every Nisshi group uses the classic protocol. Clients then describe the group with DescribeGroups. |

A storage failure in JoinGroup, SyncGroup, Heartbeat, LeaveGroup, OffsetCommit or DeleteGroups
answers an error code in the response, and the connection stays open, as in Kafka.
`COORDINATOR_NOT_AVAILABLE` answers a failure that may clear on a retry, which clients retry
after they look up the coordinator again. `UNKNOWN_SERVER_ERROR` answers any other failure,
which clients report to the application. OffsetCommit puts the code on each partition, and
DeleteGroups on each group that it had not answered when the failure happened. Kafka answers
`NOT_COORDINATOR` when the log that holds the group fails. Nisshi answers
`COORDINATOR_NOT_AVAILABLE` instead, because its FindCoordinator names the same broker for every
group, and the Java consumer handles the two codes alike for these requests. OffsetFetch,
DescribeGroups and ListGroups answer a storage failure with the same codes.

### Transactions

Nisshi supports the idempotent producer, and does not support transactions. The broker answers
TRANSACTIONAL_ID_AUTHORIZATION_FAILED to an InitProducerId request with a `transactional.id`, so
a transactional producer fails at `initTransactions()` with
TransactionalIdAuthorizationException. A Kafka Streams application with `processing.guarantee`
set to `exactly_once_v2` uses a transactional producer, so it fails the same way. The broker still
advertises the other transaction APIs, but a client cannot start a transaction to use them.

An idempotent producer can bump its own epoch after an error and restart its sequence at 0
(KIP-360), and the broker keeps the epoch for each partition, as Kafka does. A batch at an epoch
older than its partition's gets INVALID_PRODUCER_EPOCH, as in Kafka. Every engine refuses such a
batch also when the broker received it before the bump and the newer epoch's batch reached the
partition first. The broker refuses a bump to epoch 32766 or above with INVALID_PRODUCER_EPOCH,
and Kafka accepts it. The Java producer then moves to a new producer ID and continues.

The in-memory and S3 engines answer a retry of one of an idempotent producer's last 5 batches to
a partition as Kafka does: with no error and the offset of the stored batch. They answer any
other batch that does not start at the producer's next sequence with
OUT_OF_ORDER_SEQUENCE_NUMBER. The PostgreSQL and SQLite engines answer every batch whose sequence
is below the next one with DUPLICATE_SEQUENCE_NUMBER and base offset -1, and do not store it. A
client counts that answer as delivered.

| API | Key | Versions | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --: | --- | --- | --- | --- | --- | --- |
| InitProducerId | 22 | 0-5 | Partial | Partial | Partial | Partial | Gives a producer ID to an idempotent producer. Refuses a request with a `transactional.id`. |
| AddPartitionsToTxn | 24 | 0-3 | No | No | No | No | |
| AddOffsetsToTxn | 25 | 0-4 | No | No | No | No | |
| EndTxn | 26 | 0-4 | No | No | No | No | |
| TxnOffsetCommit | 28 | 0-4 | No | No | No | No | |
| DescribeProducers | 61 | 0 | No | No | No | No | `ApiVersions` lists this API on every engine, but no engine in this repository keeps producer state yet, so each partition answers UNSUPPORTED_VERSION. `Admin.describeProducers`, `kafka-transactions describe-producers` and `find-hanging` therefore send the request and fail each partition, where they failed up front with `UnsupportedVersionException` before. Partitions are read 4 at a time, and a partition not answered within 5 seconds answers REQUEST_TIMED_OUT. |
| DescribeTransactions | 65 | – | No | No | No | No | |
| ListTransactions | 66 | – | No | No | No | No | |

### Security

| API | Key | Versions | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --: | --- | --- | --- | --- | --- | --- |
| SaslHandshake | 17 | 0-1 | Yes | Yes | No | No | Nisshi supports the SCRAM-SHA-256 and SCRAM-SHA-512 mechanisms. The broker starts with `--authentication` only on an engine that stores users. |
| ApiVersions | 18 | 0-4 | Yes | Yes | Yes | Yes | |
| DescribeAcls | 29 | 0-3 | No | No | No | No | Answers SECURITY_DISABLED, because Nisshi does not have an authorizer. |
| CreateAcls | 30 | 0-3 | No | No | No | No | Answers SECURITY_DISABLED. |
| DeleteAcls | 31 | 0-3 | No | No | No | No | Answers SECURITY_DISABLED. |
| SaslAuthenticate | 36 | 0-2 | Yes | Yes | No | No | |
| CreateDelegationToken, RenewDelegationToken, ExpireDelegationToken, DescribeDelegationToken | 38-41 | – | No | No | No | No | |
| DescribeClientQuotas | 48 | – | No | No | No | No | `kafka-configs` cannot describe a SCRAM user, because it also asks for the user's quotas ([#922]). |
| AlterClientQuotas | 49 | – | No | No | No | No | |
| DescribeUserScramCredentials | 50 | 0 | No | No | No | No | Answers an empty list of users. |
| AlterUserScramCredentials | 51 | 0 | Yes | Yes | No | No | The in-memory and S3 engines answer UNSUPPORTED_VERSION for each user. |

### Other APIs

| API | Key | Versions | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --: | --- | --- | --- | --- | --- | --- |
| GetTelemetrySubscriptions, PushTelemetry, ListClientMetricsResources | 71, 72, 74 | – | No | No | No | No | Nisshi does not support client telemetry (KIP-714). |
| ShareGroupHeartbeat, ShareGroupDescribe, ShareFetch, ShareAcknowledge and the share group state APIs | 76-79, 83-87 | – | No | No | No | No | Nisshi does not support share groups (KIP-932). |

Nisshi also does not implement the APIs between Kafka brokers and KRaft controllers, such as
LeaderAndIsr, Vote and BrokerRegistration.

## Topic configuration

The broker stores every topic config that a client sets, and returns it with DescribeConfigs.
For each Kafka topic config that a topic does not set, DescribeConfigs returns Kafka 3.9.1's
default, such as `retention.ms=604800000`, as `kafka-configs --describe --all` shows.
The broker applies only the configs that this table marks Yes. A default that DescribeConfigs
lists for a config marked No is Kafka's value, not what the broker does: an in-memory topic lists
`retention.ms=604800000`, and keeps every record. The broker applies
`cleanup.policy`, `retention.ms` and `retention.bytes` in a maintenance run, every 10 minutes by
default. The `maintenance_interval` option on the storage engine URL changes the interval.
Retention and compaction remove records from the Kafka log only, and a data lake table keeps its
rows, as [Data lake](data-lake.md#removing-records-from-a-topic) describes.

| Config | PostgreSQL | SQLite | In-memory | S3 | Notes |
| --- | --- | --- | --- | --- | --- |
| `cleanup.policy` | Yes | Yes | No | No | Applies `delete` and `compact`. The broker accepts a record without a key on a compacted topic, and Kafka rejects it with INVALID_RECORD. |
| `retention.ms` | Yes | Yes | No | No | |
| `retention.bytes` | Yes | Yes | No | No | |
| `max.message.bytes` | Yes | Yes | Yes | Yes | |
| `message.timestamp.type` | Yes | Yes | Yes | Yes | |
| Every other Kafka topic config | No | No | No | No | |

## Kafka clients tested

CI runs these suites against the broker.

| Suite | What runs | Version | Tests that pass |
| --- | --- | --- | --- |
| [librdkafka](../compat/librdkafka) | The librdkafka integration test suite | v2.14.2 and v2.3.0 | [tests.allow](../compat/librdkafka/tests.allow) for v2.14.2, [tests-v2.3.0.allow](../compat/librdkafka/tests-v2.3.0.allow) for v2.3.0 |
| [franz-go](../compat/franz-go) | The franz-go `kgo` integration test suite | v1.22.2 | [tests.allow](../compat/franz-go/tests.allow) |
| [Kafka CLI smoke tests](../nisshi-smoke-test) | The Apache Kafka command line tools | Kafka 3.7.2, 3.9.2 and 4.3.1 | Every test that is not marked `#[ignore]` |

The `tests.allow` lists of the librdkafka and franz-go suites leave out the tests of these
consumer group behaviours, because the tests fail:

- Consumer groups that rebalance at the same time. Members get UNKNOWN_MEMBER_ID.
- A consumer that exceeds `max.poll.interval.ms`. The group rebalances one more time than in
  Kafka.
- An offset commit during a rebalance. The broker answers different error codes than Kafka.

The `FINDINGS.md` file in each client suite's folder gives the test numbers and the cause of
each failure. The findings come from runs on the in-memory engine.

[#922]: https://github.com/nisshi-io/solace-nisshi/issues/922
[#964]: https://github.com/nisshi-io/solace-nisshi/issues/964
[#1051]: https://github.com/nisshi-io/solace-nisshi/issues/1051
