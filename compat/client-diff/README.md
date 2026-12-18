# Client diff

Compares `nisshi_client::Consumer` with Apache Kafka 3.9.1's Java `KafkaConsumer`. Each scenario
in `scenarios/` runs once with Java consumers, once with Nisshi consumers and, for a group
scenario, twice with a mixed group: once with a Java leader, once with a Nisshi leader. Every client connects through a recording `nisshi proxy`, so
the comparison sees both what each application received and what each client sent. The runs go
first against `apache/kafka:3.9.1`, then against a Nisshi broker.

[`FINDINGS.md`](FINDINGS.md) records each difference: `Consumer` for the client, `Broker` for a
Nisshi broker that answers otherwise than Kafka. `assignor/` holds the assignor oracle, which
`FINDINGS.md` also covers.

## Running

```shell
just compat-client-diff kafka     # against apache/kafka:3.9.1, about 2 minutes
just compat-client-diff nisshi    # against a Nisshi broker on the memory engine
```

The recipe builds `nisshi` and the Rust driver, then runs `run.sh`. Run `kafka` first: the
`nisshi` run also compares each of its runs with the same run against Kafka. To run some
scenarios only, after a build:

```shell
./compat/client-diff/run.sh kafka compat/client-diff/scenarios/static-restart.txt
```

`run.sh` needs Docker, Python 3 and curl. It fetches `kafka-clients` 3.9.1 and `slf4j-api` from
Maven Central into `target/compat/client-diff/` and checks them against pinned SHA-256s, pulls
the `apache/kafka` and `eclipse-temurin` images by digest, compiles the Java driver in an
`eclipse-temurin:17-jdk` container, and runs the Java driver there. Before the first run it
checks that a container reaches the Java driver's proxy, and names the setting to change when it
can't. Each worktree uses free ports and container names of its own, so two runs on one machine
don't meet. Its environment variables:

- `BROKER_HOST`: the address of this machine as the container sees it. On Linux the container
  shares the host network and the default is `127.0.0.1`. Under colima the default is
  192.168.5.2, and under Docker Desktop, set `BROKER_HOST=host.docker.internal`.
- `PROXY_BIND`: the address that the Java driver's proxy listens on (default `127.0.0.1`, which
  a container reaches through `BROKER_HOST` on Linux and under colima).
- `STORAGE_ENGINE`: the Nisshi broker's storage engine URL (default `memory://`).
- `RUN_SECONDS`: the time allowed for one run of one scenario (default 300).

The results go to `target/compat/client-diff/<target>/`, a folder per scenario and run, and
`report.txt`. `run.sh` exits with 1 when a difference is not in `expected-diffs.txt`, a line
there cites a row that `FINDINGS.md` lacks or, after a run of every scenario, matched nothing.

## CI

The `compat-client-diff` job in `ci.yml` runs both recipes on each pull request to `main` that
needs the Rust jobs (the `changes` job's `rust` output) and in the merge queue, `kafka` first,
then `nisshi`, in one job so that the `nisshi` run compares itself with the `kafka` run. The job is
experimental: it has `continue-on-error`, so it does not fail `ci-gate` and shows green in the
checks list, and it becomes a required check after 10 runs in a row whose step summary has a PASS
heading for both targets. Read its verdict in
the job's step summary: a PASS or FAIL heading for each target, the last line of its
`report.txt`, and each unexpected difference and each run without a Kafka baseline under its
scenario. When the `kafka` step fails, the `nisshi` heading says "no Kafka comparison". The job
sets `RUN_SECONDS=45`, the limit of each run. It must exceed the drivers' 30 s poll timeout and
static-restart's 30 s session timeout, and be small enough that a target whose every run hangs
ends inside its step's limit, so that each hang fails under its scenario. A warm-up run that
fails stops the target before any scenario runs, with no `report.txt`. The
`compat-client-diff-results` artifact holds `target/compat/client-diff/` without the jars and the
compiled driver: both targets' `report.txt` and run folders, which [Reading a
failure](#reading-a-failure) describes. To reproduce a failure, run the two recipes on a machine
with Docker.

## Reading a failure

`report.txt` names the folder of each run under its scenario. A difference of the requests in
order, or of a distinct Heartbeat, Metadata, FindCoordinator or Fetch request, gives the first
such request with its recording, connection and correlation id. A difference of the fetch
sessions, of the API versions or of the outcomes is a summary of the whole run, without them. A
run folder holds:

| File | Holds |
| --- | --- |
| `events.jsonl` | what every actor printed, in the format of [Output](#output) |
| `events-java.jsonl`, `events-rust.jsonl` | the same, from each driver |
| `java.log`, `rust.log` | each driver's errors: an exception, a barrier that timed out, a poll that did not hold |
| `status` | each driver's exit status |
| `trace-java.jsonl`, `trace-host.jsonl` | the recordings of the Java side's and the Rust side's proxy |
| `proxy-java.log`, `proxy-host.log` | the proxies' logs |
| `barriers/` | a file for each actor that reached each barrier, and `failed` when an actor failed |
| `suffix`, `consumers` | the run's name suffix, and its consumers |

`broker.log` beside the scenario folders is the broker's log. To find a request, search a
recording for its `connection` and `correlation_id`; its response has the same two. A
recording's first line names its format and its id, which the report shows shortened.

## How a run works

- Two proxies record a run: one for the Java driver in its container, and one for the Rust
  driver on this machine, because each proxy advertises an address that only its own side
  reaches. `run.sh` stops them with SIGTERM, on which each writes its last lines.
- `driver/ScenarioDriver.java` runs the producers of every run and the Java consumers.
  `nisshi-client/examples/consumer_scenario.rs` runs the Nisshi consumers. Each consumer is
  named by its `client.id`, which is its name in the scenario, so a recording tells the members
  apart. The drivers set `client.id` and `bootstrap.servers`, and refuse a scenario that sets
  either.
- Every run uses topics and groups of its own: the drivers add a suffix to topic names,
  `group.id`, `group.instance.id` and `transactional.id`, and print the names without it.
- A warm-up run first creates the broker's offsets topic, so that no scenario waits for it.

## Scenarios

A scenario declares its actors, then lists the steps of each actor. The actors run at once, and
wait for each other at barriers. `#` starts a comment, and `#!` a directive:

- `#! mixed` adds two runs with mixed groups, which give each consumer the opposite driver: in
  `mixed`, every other consumer in the order of declaration, starting with the first, is a
  Java consumer, and in `mixed-swapped` every other consumer starting with the second. The
  order of declaration does not decide which consumer leads the group: the scenario's barriers
  make the intended leader join first, so that one run has a Java leader and the other a
  Nisshi leader.
- `#! skip TARGET | SECTION: ROW` skips the scenario against `TARGET`, because of the row of
  `FINDINGS.md`, which the report prints.
- `#! group-records` compares the records of the whole group instead of each member's, for a
  scenario in which timing decides which member reads a record.

A key of a consumer's configuration that starts with `driver.` is for the driver:
`driver.commit-on-revoke=true` makes the rebalance listener commit before the consumer gives up
partitions.

```text
producer NAME [KEY=VALUE ...]     a Java producer with this configuration
consumer NAME [KEY=VALUE ...]     a consumer with this configuration
NAME STEP [ARGUMENT ...]          a step of the actor NAME
```

The name of an actor or a barrier holds only lowercase ASCII letters, digits, `-` and `_`,
because each barrier is a file named after both, and a volume that ignores case would give `M1`
and `m1` one file.

A partition is written `TOPIC:INDEX` in a step, and `TOPIC-INDEX` in the output.

| Step | Actor | Does |
| --- | --- | --- |
| `topic T N` | producer | creates topic `T` with `N` partitions |
| `produce T P N [commit\|abort]` | producer | sends `N` records to `T:P` and flushes them, in a transaction that it commits or aborts when given; the records make one batch unless they exceed `batch.size` |
| `start` | consumer | creates the consumer (again after a `close`) |
| `subscribe T[,T...]` | consumer | subscribes, with a listener that prints each callback |
| `assign P[,P...]` | consumer | assigns partitions by hand |
| `poll records=N\|assigned=N\|ms=N [timeout=MS]` | consumer | polls until the consumer received at least `N` records since `start`, owns exactly `N` partitions, or `N` ms passed; for `records` and `assigned` the timeout is 30 s, and `timeout=MS` replaces it; for `ms`, `timeout=MS` replaces `N` |
| `commit-sync [P=OFFSET,...]` | consumer | commits the positions, or the given offsets |
| `commit-async` | consumer | starts an asynchronous commit of the positions, waits for the result or the timeout before the next step, and prints the outcome |
| `position P`, `committed P[,P...]` | consumer | prints the position, or the committed offsets |
| `seek P OFFSET`, `seek-beginning P[,...]`, `seek-end P[,...]` | consumer | moves positions |
| `pause P[,...]`, `resume P[,...]` | consumer | stops and starts fetching |
| `enforce-rebalance`, `unsubscribe` | consumer | as the consumer methods of the same names |
| `assignment [LABEL]` | consumer | prints the owned partitions; a mixed run compares the labelled ones |
| `close` | consumer | closes the consumer |
| `barrier NAME [poll]` | both | waits for every actor with this barrier; `poll` keeps polling meanwhile, so that a rebalance of another member ends |
| `sleep MS` | both | waits |

Kafka's consumer calls the callback of `commitAsync` only inside a later call, so the Java driver
polls until the callback runs, and the Rust driver awaits the commit's future. A poll whose
`records=` or `assigned=` condition does not hold, or a barrier that times out, fails its
driver, and the other actors stop at their next barrier.

### Adding a scenario

1. Write `scenarios/<name>.txt`: declare the actors, create the topics and produce with a
   producer, and order the actors with barriers. A member that waits while another joins or
   leaves the group waits with `barrier NAME poll`, because a rebalance waits for every member
   to poll.
2. Make every outcome independent of timing: produce before the consumers poll for the records,
   poll for an exact number of records, and give each `assignment` step that a mixed run
   compares a label.
3. Run it against Kafka alone, `./compat/client-diff/run.sh kafka compat/client-diff/scenarios/<name>.txt`,
   then against Nisshi, and read each difference.

### Adding an expected difference

A difference is expected only when `FINDINGS.md` records it. Add the row to `Consumer` (a client
difference) or `Broker` (a Nisshi broker difference) first, then a line to `expected-diffs.txt`
that names the target, the scenarios and the key that the report printed, as narrow as the row:
a key ends with the entry that differs, such as
`trace:*:apis:only-java:OffsetForLeaderEpoch`. A failed run (`run:`) or a mixed group that
consumed a record twice (`mixed:`) is never expected.

## Output

Each consumer prints one JSON object per line, with `member` and `event`: `started`,
`assigned`, `revoked` and `lost` (the listener's callbacks), `record`, `poll` (the end of a
`poll` step), `commit`, `position`, `committed`, `assignment`, `error` (the step and the simple
name of the Java exception; the Rust driver prints the name of the corresponding Java exception
when it knows one, and the Rust error's debug form otherwise) and `closed`. A producer
prints `produced` for each record: its partition, its offset and the outcome of its transaction.

## What diff.py compares

For each consumer, between the Java run and the Nisshi run:

- **Outcomes**: the events other than records, in order, and the records of each partition in
  order, for each member or, with `#! group-records`, for the group. The order of records across partitions, and of records against `poll` events, depends on
  timing.
- **Requests**: JoinGroup (with the subscription decoded), SyncGroup (with the assignments
  decoded), LeaveGroup, OffsetCommit, OffsetFetch and ListOffsets in order, after a retry of the
  same request collapses into one. Member ids, the run's suffix and the `reason`
  fields are normalised, and topics and partitions sorted.
- **Heartbeat, Metadata and FindCoordinator**: the distinct requests, because each client sends
  the first two on a timer, and Kafka's consumer looks up its coordinator again whenever its
  connection to the coordinator drops, which happens at times in a rebalance of three members.
- **Fetch**: the distinct request settings, whether the client used fetch sessions, and each
  partition and offset that returned records. The comparison rebuilds the fetch session of each
  connection, because a Java fetch lists only the partitions that changed.
- **The APIs and API versions** that each client used.

A mixed run must consume each record that the producers committed exactly once, and at each
labelled `assignment` step its members must own disjoint partitions that cover what the Java
members owned. Against Nisshi, `diff.py` also compares each run with the same run against Kafka, under
keys that start with `broker:`. `run.sh` passes the Kafka results only when the `kafka` run
finished and wrote its `report.txt`. Only the runs that are not mixed are compared with Kafka:
the report lists under "no Kafka baseline" each of them whose Kafka run is missing or has a
driver that failed, and its last line counts them. Without the Kafka results, the report instead
has one line, "no Kafka baseline: no run is compared with a run against Kafka".

Each difference is printed with its key, such as `trace:m1:group:JoinGroup.session_timeout_ms`,
and the entries on both sides. `expected-diffs.txt` lists the keys of the differences that are
expected, each with the row of `FINDINGS.md` that records it.

The proxy records the length and SHA-256 of each batch's encoded record data, so a reader of a
recording can compare the bytes. Two batches of the same records can hash differently, such as
when they use different compression. The hash leaves out the batch header, such as its base
offset and base timestamp, which the recording holds as fields of their own. The comparison does not compare the hashes:
it checks which partitions of the Fetch requests returned batches, and compares the records
that the consumers printed. The proxy keeps the consumer protocol's JoinGroup and SyncGroup
bytes whole, to decode the subscriptions and assignments.

## Future work

- A table of the fields to compare for each API, so that the comparison covers producers and the
  admin client too.
- A proxy mode that only forwards, without rewriting Metadata, FindCoordinator and Produce.
- A `compat/lib.sh` that this script and `compat/kafka-java/run.sh` share, for the container
  address, the broker start and the clean-up.
