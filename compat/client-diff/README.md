# Client diff

Compares `nisshi_client::Consumer`, rust-rdkafka 0.38 over librdkafka, `nisshi-rdkafka` and
confluent-kafka-python 2.16.2 with Apache Kafka 3.9.1's Java `KafkaConsumer`. Each scenario in
`scenarios/` runs once with each client's consumers (the runs `java`, `rust`, `librdkafka`,
`nisshi-rdkafka` and `confluent`) and, for a group scenario, six times with a mixed group: `mixed`
and `mixed-swapped` with Java and Nisshi consumers, `mixed-librdkafka` and
`mixed-librdkafka-swapped` with Java and librdkafka consumers, `mixed-confluent` and
`mixed-confluent-swapped` with Java and confluent-kafka-python consumers, each once with a Java
leader and once with the other client's. Every client connects through a
recording `nisshi proxy`, so the comparison sees both what each application received and what
each client sent. The runs go first against `apache/kafka:3.9.1`, then against a Nisshi broker.

[`FINDINGS.md`](FINDINGS.md) records each difference: `Consumer` for the client, `librdkafka` for
librdkafka, `confluent-kafka-python` for its Python binding, `Facade` for `nisshi-rdkafka`, `Broker`
for a Nisshi broker that answers otherwise than Kafka. `assignor/` holds the assignor oracle, which
`FINDINGS.md` also covers.

## Running

```shell
just compat-client-diff kafka     # against apache/kafka:3.9.1, about 11 minutes
just compat-client-diff nisshi    # against a Nisshi broker on the memory engine
```

The recipe builds `nisshi`, the two drivers that run on this machine and `client-diff` (the crate
in [`tool/`](tool)), then runs `client-diff run`. Run
`kafka` first: the `nisshi` run also compares each of its runs with the same run against Kafka.
To run some scenarios only, after a build:

```shell
./target/debug/client-diff run kafka compat/client-diff/scenarios/static-restart.txt
```

`RUNS` selects runs by their names in [`drivers.json`](drivers.json); the comparison needs the
`java` run. To run only the librdkafka runs or the confluent-kafka-python runs, or to prepare
one driver alone, as a run does before its first scenario:

```shell
RUNS=java,librdkafka,mixed-librdkafka,mixed-librdkafka-swapped just compat-client-diff kafka
RUNS=java,confluent,mixed-confluent,mixed-confluent-swapped just compat-client-diff kafka
./target/debug/client-diff prepare librdkafka
./target/debug/client-diff prepare confluent
```

A driver's preparation keeps what it makes in `target/compat/client-diff/DRIVER/`. When it
breaks for a reason outside the driver's source (a cache from another toolchain, an interrupted
download), remove that folder and prepare again. A failure says "librdkafka driver build failed
(not a client difference)" or "confluent driver install failed (not a client difference)". The
confluent driver installs again only when `driver-confluent/requirements.txt` or the Python
image changes.

To read a report without the expected differences: `grep -v '^  expected' report.txt`, which
keeps each unexpected difference and the line after it.

`client-diff run` needs Docker and curl. It fetches `kafka-clients` 3.9.1 and `slf4j-api` from Maven
Central into `target/compat/client-diff/` and checks them against pinned SHA-256s, pulls the
`apache/kafka`, `eclipse-temurin`, `rust` and `python` images by digest, compiles the Java driver in
an `eclipse-temurin:17-jdk` container and runs it there, builds and runs the librdkafka driver in
the `rust` container, and installs confluent-kafka-python in the `python:3.13-slim` container and
runs its driver there. The librdkafka build keeps its target folder and Cargo's downloads in
`target/compat/client-diff/librdkafka/`, so only the first build compiles librdkafka (about 30 s).
pip installs confluent-kafka-python into `target/compat/client-diff/confluent/packages/` from the
manylinux wheels whose SHA-256s `driver-confluent/requirements.txt` pins (`--require-hashes
--only-binary :all:`), once for each version of that file, and the driver's container reads the
packages read-only. Before the first run it checks that a container reaches the Java driver's proxy,
and names the setting to change when it can't. Each worktree uses free ports and container names of
its own, so two runs on one machine don't meet. Its environment variables, which `client-diff run
--help` lists as options too, and of which an empty one means its default:

- `BROKER_HOST`: the address of this machine as the container sees it. On Linux the container
  shares the host network and the default is `127.0.0.1`. Under colima the default is
  192.168.5.2, and under Docker Desktop, set `BROKER_HOST=host.docker.internal`.
- `PROXY_BIND`: the address that the Java driver's proxy listens on (default `127.0.0.1`, which
  a container reaches through `BROKER_HOST` on Linux and under colima).
- `STORAGE_ENGINE`: the Nisshi broker's storage engine URL (default `memory://`).
- `RUN_SECONDS`: the time allowed for one run of one scenario (default 300).
- `RUNS`: the runs to run, comma-separated (default: every run of `drivers.json`).

The results go to `target/compat/client-diff/<target>/`, a folder per scenario and run, and
`report.txt`. `client-diff run` and `client-diff diff` exit with 1 when the report fails: a
difference is not in `expected-diffs.txt`, or the report lists a problem, such as a line there
that is malformed or cites a row that `FINDINGS.md` lacks or, after a run of every scenario, matched nothing. A
citation `SECTION: ROW` names a row when ROW starts the first cell of a row under the heading
`## SECTION`, in a table that has a `Classification` column. A `broker:` line fails the check for
a line that matched nothing only if a run that its run's glob matches was compared with its Kafka
run in a scenario that it names, or if it names no scenario, so a Kafka run that failed, is
missing or lacks a driver's exit status makes no line stale. Any other line fails it only if the
run that its key names was compared with the Java run. A report whose scenarios compare no run
with the Java run, such as one of `RUNS=rust`, fails. A run whose `status` lacks the exit status
of its driver, or of Java's driver in a mixed run, did not finish, and is a problem. They exit with 2 when no report is produced: a file such
as `drivers.json`, `FINDINGS.md` or `expected-diffs.txt` can't be read, `drivers.json` is
malformed, `report.txt` can't be written, or, for `client-diff run`, a step that is not a client's fails: a
broker that does not start, a driver that does not build, a container that can't reach the proxy.
When the cleanup after the report fails, such as a container that Docker can't remove,
`client-diff run` prints the report and the error, and exits with 2 if the report passed.

## CI

The `compat-client-diff` job in `ci.yml` runs the `java`, `rust`, `mixed` and `mixed-swapped`
runs (`RUNS`) of both recipes on each pull request to `main` that needs the Rust jobs (the `changes`
job's `rust` output) and in the merge queue, `kafka` first,
then `nisshi`, in one job so that the `nisshi` run compares itself with the `kafka` run. The job is
experimental: it has `continue-on-error`, so it does not fail `ci-gate` and shows green in the
checks list, and it becomes a required check after 10 runs in a row whose step summary has a PASS
heading for both targets. Read its verdict in
the job's step summary: a PASS or FAIL heading for each target, the last line of its
`report.txt`, and each unexpected difference and each run without a Kafka baseline under its
scenario. When some run of the `nisshi` report has no Kafka baseline, the `nisshi` heading says
"runs without a Kafka baseline"; the `kafka` heading gives the Kafka step's own verdict. The job
sets `RUN_SECONDS=45`, the limit of each run. It must exceed the drivers' 30 s poll timeout and
static-restart's 30 s session timeout, and be small enough that a target whose every run hangs
ends inside its step's limit, so that each hang fails under its scenario. A warm-up run that
fails stops the target before any scenario runs, with no `report.txt`. The `compat-client-diff-results` artifact holds
`target/compat/client-diff/` without the jars, the compiled drivers and Cargo's downloads: both
targets' `report.txt` and run folders, which [Reading a failure](#reading-a-failure) describes.
To reproduce a failure, run the two recipes on a machine with Docker, with the job's `RUNS`.

The `compat-client-diff-librdkafka` job runs the `java`, `librdkafka`, `nisshi-rdkafka`,
`mixed-librdkafka` and `mixed-librdkafka-swapped` runs, and the `compat-client-diff-confluent`
job the `java`, `confluent` and `mixed-confluent` runs, each experimental in the same way, with
its own step summary and its own artifact, `compat-client-diff-librdkafka-results` or
`compat-client-diff-confluent-results`. They prepare a driver in a container, so they run in the
merge queue, and on a pull request only when the pull request changes `compat/client-diff/`,
`nisshi-client/`, `nisshi-rdkafka/`, `nisshi-sans-io/src/consumer.rs` or
`nisshi-sans-io/src/consumer/`. The first step of each prepares its driver alone
(`client-diff prepare librdkafka` or `client-diff prepare confluent`), so that a change to the
driver's source that breaks its build against rust-rdkafka, or a wheel that pip refuses, fails
there, apart from the runs. The preparation is not cached: the jobs do not run on `main`, and
GitHub does not share a cache that a pull request or a merge queue entry saves with the next
one.

`driver-rdkafka/Cargo.lock` is a test-only lockfile: nothing from it ships, so `cargo-deny`,
`third-party-license` and `lock-downgrade` deliberately don't read it. Dependabot proposes its
updates; each needs a run of both jobs of its driver, because it changes the librdkafka that
`FINDINGS.md` describes. `driver-confluent/requirements.txt` is test-only in the same way, and
Dependabot proposes its updates too. A bump must replace the hashes with those of the new version's
manylinux wheels for the Python of `PYTHON_IMAGE` (in `tool/src/runner/settings.rs`), for x86_64 and
aarch64, and can change the bundled librdkafka, which `FINDINGS.md` names.

## Reading a failure

`report.txt` names the folder of each run under its scenario. A difference of the requests in
order, or of a distinct Heartbeat, Metadata, FindCoordinator or Fetch request, gives the first
such request with its recording, connection and correlation id. A difference of the fetch
sessions, of the API versions or of the outcomes is a summary of the whole run, without them. A
run folder holds:

| File | Holds |
| --- | --- |
| `events.jsonl` | what every actor printed, in the format of [Output](#output) |
| `events-DRIVER.jsonl` | the same, from each driver: `java`, `rust`, `librdkafka`, `nisshi-rdkafka` or `confluent` |
| `DRIVER.log` | each driver's errors: an exception, a barrier that timed out, a poll that did not hold; the librdkafka and confluent drivers add librdkafka's log and each commit callback |
| `status` | each driver's exit status; the report names 124 a timeout after `RUN_SECONDS` and 125 a container that did not start |
| `trace-java.jsonl`, `trace-host.jsonl` | the recordings of the containers' proxy (the Java, librdkafka and confluent drivers) and of this machine's proxy (the Rust drivers) |
| `proxies.log` | the proxies' log, at the level of `RUST_LOG` (default `warn`), each line naming its proxy as `proxy{side="java"}` or `proxy{side="host"}` |
| `barriers/` | a file for each actor that reached each barrier, and `failed` when an actor failed |
| `suffix`, `consumers` | the run's name suffix, and its consumers |

`broker.log` beside the scenario folders is the broker's log. To find a request, search a
recording for its `connection` and `correlation_id`; its response has the same two. A
recording's first line names its format and its id, which the report shows shortened.

## How a run works

- Two proxies record a run: one for the drivers in containers (Java, librdkafka and confluent), and
  one for the drivers on this machine (`nisshi_client` and `nisshi-rdkafka`), because each proxy
  advertises an address that only its own side reaches. Both run in the `client-diff` process, each
  on a port that the system picks, and write their last lines before a run ends.
- `driver/ScenarioDriver.java` runs the producers of every run and the Java consumers.
  `nisshi-client/examples/consumer_scenario.rs` runs the Nisshi consumers. Each consumer is
  named by its `client.id`, which is its name in the scenario, so a recording tells the members
  apart. The drivers set `client.id` and `bootstrap.servers`, and refuse a scenario that sets
  either.
- `driver-rdkafka/src/scenario.rs` runs the consumers with rust-rdkafka's `BaseConsumer`. It
  builds twice from one source: in `driver-rdkafka/`, a Cargo workspace of its own with a
  `Cargo.lock` that pins rdkafka 0.38.0 and `rdkafka-sys` 4.11.1, which bundles librdkafka
  2.16.0, built in the `rust` container so that neither reaches Nisshi's workspace; and as the
  `rdkafka_scenario` example of `nisshi-rdkafka`, which names itself `rdkafka`. For librdkafka
  the driver writes the two Java values that librdkafka spells otherwise: an assignor's class
  name in `partition.assignment.strategy` becomes its protocol name, and `auto.offset.reset=none`
  becomes `error`. It sets no other key, so each default that differs from Java's shows as a
  difference. librdkafka has no `enforceRebalance`, so the driver prints an `error` event with
  `Unsupported` for that step. librdkafka also returns errors from a poll that it recovers from
  by itself, such as a dropped connection, where Kafka's `poll` throws only errors that the
  application must handle: the driver prints those as `poll-error` events and polls on. Each
  callback event of this driver names the step that it ran `during`, which the comparison checks
  and otherwise ignores.
- `driver-confluent/scenario.py` runs the consumers with confluent-kafka-python's `Consumer`, and
  uses only the standard library besides it. `driver-confluent/requirements.txt` pins
  confluent-kafka 2.16.2, whose wheel bundles librdkafka 2.16.0
  (`confluent_kafka.libversion()`), by the SHA-256s of its manylinux wheels for Python 3.13. The
  driver behaves as the librdkafka driver does: it translates the same two values, prints
  `Unsupported` for `enforce-rebalance` and `poll-error` for an error that Kafka's `poll` does not
  throw, names the step of each callback, and polls with `consume`, up to 500 messages, Kafka's
  default `max.poll.records`. The binding returns `None` for empty metadata: the driver prints
  the empty string that Java prints, and names the partition in the `committed` event's
  `absent_metadata`. The binding reports a consumer error as a message whose `error()`
  is set: the driver prints every record of the batch, then raises the first error that Kafka's
  `poll` throws.
- [`drivers.json`](drivers.json) names each driver and each run. A run has a `driver` and, for a
  mixed group, `mixed`: `java-leads` or `other-leads`. A driver has a `place` (`container` or
  `host`); for a driver in a container other than Java's, the `image` that it runs in (`rust`
  or `python`, each pinned by digest in `tool/src/runner/settings.rs`) and, when it needs one,
  its preparation, `prepare` (`cargo-build` or `pip-install`), of its `source` folder; a
  `binary`; the `key_prefix` of its differences from the Java run (null for Java); and three
  traits of the comparison: `ordered_requests` (its group requests compare in order, or
  field by field and by number), `ordered_events` (its events compare in one order, or as three
  sequences: callbacks, `poll` events, the others), `own_assignors` (its assignors may give a
  member other partitions than Kafka's, so its events count partitions and its records compare
  for the group), and `broker_traced` (the comparison against Kafka holds its requests too).
- Every run uses topics and groups of its own: the drivers add a suffix to topic names,
  `group.id`, `group.instance.id` and `transactional.id`, and print the names without it.
- A warm-up run first creates the broker's offsets topic, so that no scenario waits for it.

## Scenarios

A scenario declares its actors, then lists the steps of each actor. The actors run at once, and
wait for each other at barriers. `#` starts a comment, and `#!` a directive:

- `#! mixed` also runs the scenario with mixed groups: in `mixed`, `mixed-librdkafka` and
  `mixed-confluent`, every other consumer in the order of declaration, starting with the first,
  is a Java consumer, and in the `-swapped` runs every other consumer starting with the second.
  The other consumers are Nisshi consumers in `mixed` and `mixed-swapped`, librdkafka consumers
  in the `mixed-librdkafka` runs, and confluent-kafka-python consumers in the `mixed-confluent`
  runs. The order of declaration does not decide which consumer leads the group: the scenario's
  barriers make the intended leader join first.
- `#! skip-run RUN | SECTION: ROW` skips the run `RUN` of the scenario, against both targets,
  because the client of that run can't express the scenario.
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
| `poll records=N\|assigned=N\|ms=N\|positioned=P[,P...] [timeout=MS]` | consumer | polls until the consumer received at least `N` records since `start`, owns exactly `N` partitions, `N` ms passed, or knows the position of each `P` (in the librdkafka and confluent drivers, whose `position` knows a position only after it returned a message: librdkafka's statistics report each `P`'s `fetch_state` as `active`, so it has the offset it fetches from); for `records`, `assigned` and `positioned` the timeout is 30 s, and `timeout=MS` replaces it; for `ms`, `timeout=MS` replaces `N` |
| `received N` | consumer | fails unless the consumer received exactly `N` records since `start` |
| `commit-sync [P=OFFSET,... [metadata=TEXT\|metadata-bytes=N]]` | consumer | commits the positions, or the given offsets with the metadata `TEXT` or `N` bytes of `m` (without either, the `java` and `rust` drivers pass an empty string, and the drivers over librdkafka none, which librdkafka sends as an empty string). Kafka limits the metadata's length in characters, so `N` is its length in both, as `m` is ASCII |
| `commit-async` | consumer | starts an asynchronous commit of the positions, waits for the result or the timeout before the next step, and prints the outcome |
| `position P`, `committed P[,P...]` | consumer | prints the position, or the committed offsets and their metadata |
| `seek P OFFSET`, `seek-beginning P[,...]`, `seek-end P[,...]` | consumer | moves positions |
| `pause P[,...]`, `resume P[,...]` | consumer | stops and starts fetching |
| `enforce-rebalance`, `unsubscribe` | consumer | as the consumer methods of the same names |
| `assignment [LABEL]` | consumer | prints the owned partitions; a mixed run compares the labelled ones |
| `close` | consumer | closes the consumer |
| `barrier NAME [poll]` | both | waits for every actor with this barrier; `poll` keeps polling meanwhile, so that a rebalance of another member ends |
| `sleep MS` | both | waits |

Kafka's consumer calls the callback of `commitAsync` only inside a later call, so the Java driver
polls until the callback runs, the confluent driver polls until `on_commit` runs, and the Rust
driver awaits the commit's future. A poll whose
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
3. Run it against Kafka alone, `./target/debug/client-diff run kafka compat/client-diff/scenarios/<name>.txt`,
   then against Nisshi, and read each difference.
4. If the scenario runs `rust`, [record it](#recordings). If it also runs against Nisshi,
   add it to `kafka_scenarios!` in `nisshi-broker/tests/it/consumer_scenario/kafka_recording.rs`.
   Until then, `every_scenario_is_compared` fails.

### Adding an expected difference

A difference is expected only when `FINDINGS.md` records it. Add the row to `Consumer` (a client
difference) or `Broker` (a Nisshi broker difference) first, then a line to `expected-diffs.txt`
that names the target, the scenarios and the key that the report printed, as narrow as the row:
a key ends with the entry that differs, such as
`trace:*:apis:only-java:OffsetForLeaderEpoch`. The key of an `error` event names its step and
its exception, such as `librdkafka:outcome:m1:events:only-librdkafka:error:seek:IllegalStateException`,
and the key of each repeat of the same error ends with its number, `:2` and so on, so that a
line without a trailing `*` accepts one error. A failed run (`run:`), a group that did not
consume each record once or did not print the Java run's assignments (`group:`), and a mixed
group that differs in any of the ways below (`mixed:`) are never expected.

## Recordings

`recordings/kafka-3.9.1/<scenario>/` holds the `rust` run of each scenario against Kafka 3.9.1,
as `client-diff run kafka` wrote it: `rust/` with the events, both recordings, `status`,
`suffix` and `consumers`. Its `RECORDED` file names the SHA-256 of the scenario's text, the
Kafka image, and the CI run and commit that recorded it. Every scenario has one, except one
with `#! skip-run rust`.

`nisshi-broker`'s `consumer_scenario` tests run each scenario that runs `rust` against Nisshi
in process on each group coordinator. They compare consumer events and records with Kafka
(`broker:rust:` keys). They do not compare request and response traces. Some tests check
requests or responses separately. A line of `expected-diffs.txt` for the `nisshi` target
accepts a difference here too. The tests run in the required `test` job without Docker.

For `cooperative-join` only, the in-process comparison checks callbacks, polls and other
steps as separate ordered sequences. A poll can finish before the second rebalance ends.
If a follower's sync fails with `REBALANCE_IN_PROGRESS` after another member starts to rejoin,
the comparison skips the follower's empty `assigned` callback for that generation in the
Kafka recording.
When m2 misses the revocation of `t-5` in generation 4, the group can need a sixth generation.
The comparison checks each member's sync responses for generations 4 to 6. If m3 syncs
in generation 5, it receives `t-2` then and `t-5` in generation 6. If the coordinator
refuses m3's sync in generation 5 when m2 rejoins, m3 receives both partitions together
in generation 6. In either case, m1 and m2 must each report an empty `assigned` callback
in generation 6.

Any edit to a recorded scenario, even a comment, changes its hash. The check
`kafka_recordings::every_scenario_has_a_current_recording` and the scenario's broker test,
if it has one, fail until you record it again. Changing the Kafka image has the same effect.
The check covers neither Kafka settings in `runner/broker.rs` nor changes to
`nisshi_client::Consumer` or `compat/client-diff/interpreter/`. Record affected scenarios
again when those changes can affect the output. Use a checkout or CI run that includes
the change. Never edit a recording by hand.

- With Docker: `just compat-client-diff-record [SCENARIO...]` runs `java` and `rust` against
  Kafka and records each scenario, or the ones named.
- Without Docker: download the `compat-client-diff-results` artifact of the pull request's CI
  run, which the `compat-client-diff` job uploads even when the tests fail, and run
  `./target/debug/client-diff record ARTIFACT/kafka [SCENARIO...] --ci-run RUN_ID --head SHA`.
  Record only from a run of the same `consumer_scenario` driver that the in-process tests use.

`client-diff run` writes its target and, for Kafka, the pinned image to `broker.txt` in
the results folder. `client-diff record` requires that file, so rerun older jobs before
recording. It refuses a different target, image or scenario text, missing or failed run
statuses and unmet polls. It checks all selected runs before replacing any recording.
With no names, it reports scenarios that lack a `rust` run and records the available ones.

## Output

Each consumer prints one JSON object per line, with `member` and `event`: `started`,
`assigned`, `revoked` and `lost` (the listener's callbacks), `record`, `poll` (the end of a
`poll` step), `commit`, `position`, `committed`, `assignment`, `error` (the step and the simple
name of the Java exception; the Rust driver prints the name of the corresponding Java exception
when it knows one, and the Rust error's debug form otherwise) and `closed`. A producer
prints `produced` for each record: its partition, its offset and the outcome of its transaction.

## What `client-diff diff` compares

For each consumer, between the Java run and each run of one other driver (`rust`, `librdkafka`,
`nisshi-rdkafka`, `confluent`):

- **Outcomes**: the events other than records, in order, and the records of each partition in
  order, for each member or, with `#! group-records`, for the group. The order of records across
  partitions, and of records against `poll` events, depends on timing. For a driver without
  `ordered_events` (`librdkafka`, `nisshi-rdkafka`, `confluent`), whose poll can return between
  the callbacks of one rebalance, three sequences instead, each in order: the callbacks, with the commits that the
  listener makes (keys `outcome:M:callbacks`); the `poll` events (`outcome:M:polls`); and the
  other events (`outcome:M:events`): a `poll assigned=N` step can end between the two rebalances
  of a cooperative one, and the second can end after the scenario's next steps. For a driver with
  `own_assignors` (`librdkafka`, `confluent`), an event names how many partitions it has, not which, and the
  records are compared for the group, by offset (`outcome:group:records`); the requests show
  which member read which partition.
- **Requests**: JoinGroup (with the subscription decoded), SyncGroup (with the assignments
  decoded), LeaveGroup, OffsetCommit, OffsetFetch and ListOffsets in order, after a retry of the
  same request collapses into one. Member ids, the run's suffix and the `reason` fields are
  normalised, and topics and partitions sorted. For a driver without `ordered_requests`
  (`librdkafka`, `confluent`), which sends these requests from threads of its own in an order that depends on
  timing, the comparison holds each field of each API instead, the distinct values that each
  client sent in it (keys such as `librdkafka:trace:m1:fields:JoinGroup.protocols[].name`), and
  the number of requests of each API, with both numbers in the key (such as
  `librdkafka:trace:m1:counts:OffsetCommit:java=2:librdkafka=1`).
- **Heartbeat, Metadata and FindCoordinator**: the distinct requests, because each client sends
  the first two on a timer, and Kafka's consumer looks up its coordinator again whenever its
  connection to the coordinator drops, which happens at times in a rebalance of three members.
- **Fetch**: the distinct request settings, whether the client used fetch sessions, and each
  partition and offset that returned a record that the member received. The comparison rebuilds the fetch session of each
  connection, because a Java fetch lists only the partitions that changed.
- **The APIs and API versions** that each client used.

In every run, each group of more than one consumer must consume each record that the producers
committed to its topics exactly once. At each label of an `assignment` step that the run or the
Java run printed, the same members must print an assignment in both runs, and they must own
disjoint partitions that cover what the Java run's members owned, or, for a driver with
`own_assignors`, as many partitions. In a mixed run, each member must fail the same steps, and
print the same failed commits, as in the unmixed run of its own driver: the Java run for a Java
member (`mixed:RUN:failures:MEMBER`). That unmixed run is itself compared with the Java run. When
the scenario has no unmixed run of a member's driver, as with `RUNS=mixed-librdkafka`, the report
names the member under "failures not checked", and its last line counts them. These
keys start with `mixed:` for a mixed run and `group:` for another, and no line of
`expected-diffs.txt` can accept them. For a driver without `ordered_events`, each callback must run
inside its member's session and during a step that polls (`run:RUN:MEMBER:callback-*`). Against
Nisshi, for each run that is not mixed and has a Kafka baseline, `client-diff diff` compares its
outcomes with the same run against Kafka, with `#! group-records` the group's records, and also its
requests if its driver sets `broker_traced`, under keys that start with `broker:` and the run's
name. `client-diff run` passes the Kafka results only when the `kafka` run finished and wrote its
`report.txt`. For each scenario, the report lists the runs that it
compared on a line "broker comparison of runs", and under "no Kafka baseline" each other run that
is not mixed, with the reason: the Kafka results lack the scenario, skipped it or ran another
version of its `scenario.txt` (any change to the file, comments and directives included), or the
Kafka run is missing, has a driver that failed or has a poll whose condition did not hold. The report's last line counts the runs without a baseline. Without
the Kafka results, the report instead has one line, "no Kafka baseline: no run is compared with a
run against Kafka".

Each difference is printed with its key, such as `trace:m1:group:JoinGroup.session_timeout_ms`,
and the entries on both sides. A difference of the `librdkafka`, `nisshi-rdkafka` or `confluent` run has a key
that starts with the run's name, such as `librdkafka:trace:m1:fields:JoinGroup.protocols[].name`. `expected-diffs.txt` lists the keys of the differences that are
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
- The broker start, the container address and the clean-up of `client-diff run`, shared with
  `compat/kafka-java/run.sh`.
