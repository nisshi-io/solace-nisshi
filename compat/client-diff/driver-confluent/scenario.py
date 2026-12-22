# Copyright (c) Solace Corporation
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Runs the consumers of a client-diff scenario with confluent-kafka-python's `Consumer`, and
prints what each one sees as JSON lines, as `driver/ScenarioDriver.java` does with Kafka's Java
consumer.

Usage: scenario.py SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...

`compat/client-diff/README.md` describes the scenario format and the output.
"""

import json
import os
import sys
import threading
import time
import traceback

from confluent_kafka import (
    OFFSET_BEGINNING,
    OFFSET_END,
    OFFSET_INVALID,
    OFFSET_STORED,
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)

DEFAULT_TIMEOUT = 30.0
BARRIER_TIMEOUT = 120.0

# How long the driver polls for the callback of an asynchronous commit, as long as the Java
# driver waits for its callback.
ASYNC_COMMIT_TIMEOUT = 30.0

# The largest batch of one `consume` call: Kafka's default `max.poll.records`, so that a poll
# returns as many records as a Java poll may.
MAX_POLL_RECORDS = 500

# How often librdkafka reports its statistics, in milliseconds. A poll for `positioned` reads each
# partition's fetch state from them, so it holds at most this long after librdkafka has the
# partition's fetch offset.
STATISTICS_INTERVAL_MS = 100

# The configuration keys whose values get the run's suffix, so that each run has its own group.
SUFFIXED_CONFIGS = ("group.id", "group.instance.id", "transactional.id")

# The simple name of the Java exception that Kafka's consumer throws where librdkafka reports
# each error code, so that the drivers print the same name. An error code without a Java
# exception prints as its librdkafka name.
JAVA_EXCEPTIONS = {
    KafkaError._AUTO_OFFSET_RESET: "NoOffsetForPartitionException",
    KafkaError.OFFSET_OUT_OF_RANGE: "OffsetOutOfRangeException",
    KafkaError.ILLEGAL_GENERATION: "CommitFailedException",
    KafkaError.UNKNOWN_MEMBER_ID: "CommitFailedException",
    # librdkafka refuses to commit the partitions of a member that lost them, where Kafka refuses a
    # commit of a member without a generation.
    KafkaError._ASSIGNMENT_LOST: "CommitFailedException",
    KafkaError.REBALANCE_IN_PROGRESS: "RebalanceInProgressException",
    KafkaError.FENCED_INSTANCE_ID: "FencedInstanceIdException",
    KafkaError._TIMED_OUT: "TimeoutException",
    KafkaError.TOPIC_AUTHORIZATION_FAILED: "TopicAuthorizationException",
    KafkaError.UNKNOWN_TOPIC_OR_PART: "UnknownTopicOrPartitionException",
    KafkaError._STATE: "IllegalStateException",
    KafkaError._INVALID_ARG: "IllegalArgumentException",
    KafkaError._UNKNOWN_GROUP: "InvalidGroupIdException",
    KafkaError.OFFSET_METADATA_TOO_LARGE: "OffsetMetadataTooLarge",
}

# The names that rust-rdkafka gives librdkafka's logical offsets, so that both librdkafka
# drivers print a position that the consumer does not know alike.
OFFSET_NAMES = {
    OFFSET_INVALID: "Invalid",
    OFFSET_BEGINNING: "Beginning",
    OFFSET_END: "End",
    OFFSET_STORED: "Stored",
}

PRINT_LOCK = threading.Lock()


class ScenarioError(Exception):
    """A scenario that can't go on: a barrier that timed out, or a poll that did not hold."""


def emit(member, event, **fields):
    """Prints one event of `member` as a JSON line."""
    line = json.dumps({"member": member, "event": event, **fields}, separators=(",", ":"))
    with PRINT_LOCK:
        sys.stdout.write(line + "\n")
        sys.stdout.flush()


def log(text):
    with PRINT_LOCK:
        sys.stderr.write(text + "\n")
        sys.stderr.flush()


def java_exception(error):
    """Returns the name that the driver prints for the `KafkaError` `error`: the Java
    exception's, or librdkafka's name of the error code."""
    return JAVA_EXCEPTIONS.get(error.code(), f"KafkaError.{error.name()}")


# The error codes of JAVA_EXCEPTIONS that only a commit returns, which a Java poll never throws.
COMMIT_ERRORS = (KafkaError._ASSIGNMENT_LOST, KafkaError.OFFSET_METADATA_TOO_LARGE)


def raised_by_java_poll(error):
    """Returns whether a Java consumer would raise `error` from its poll.

    librdkafka also returns errors from a poll that it recovers from by itself, such as a broker
    connection that dropped, and documents them as informational; the driver prints those as
    `poll-error`.
    """
    return error.fatal() or (error.code() in JAVA_EXCEPTIONS and error.code() not in COMMIT_ERRORS)


def librdkafka_value(key, value):
    """Returns the librdkafka value of the Java consumer setting `key=value`.

    The two clients name the scenarios' keys alike, and differ in the values of two of them. A
    key that only Java has goes to librdkafka unchanged, which refuses it.
    """
    # librdkafka calls Java's `none` `error`: a partition without a committed offset fails the
    # poll.
    if key == "auto.offset.reset" and value == "none":
        return "error"
    # Java takes class names, and librdkafka the assignors' protocol names.
    if key == "partition.assignment.strategy":
        names = {
            "RangeAssignor": "range",
            "RoundRobinAssignor": "roundrobin",
            "CooperativeStickyAssignor": "cooperative-sticky",
        }
        protocols = []
        for assignor in value.split(","):
            simple = assignor.rsplit(".", 1)[-1]
            if simple not in names:
                raise ScenarioError(f"librdkafka has no assignor for {simple}")
            protocols.append(names[simple])
        return ",".join(protocols)
    return value


class Actor:
    """An actor of the scenario: a consumer or a producer, its configuration and its steps."""

    def __init__(self, kind, name, config):
        self.kind = kind
        self.name = name
        self.config = config
        self.steps = []

    def commits_on_revoke(self):
        """Returns whether the rebalance listener commits before the consumer gives up
        partitions, so that their next owner starts after the records that this member read."""
        return self.config.get("driver.commit-on-revoke") == "true"


class Run:
    """The scenario, and the settings of this run that every actor shares."""

    def __init__(self, scenario, bootstrap, suffix, barriers):
        self.bootstrap = bootstrap
        self.suffix = suffix
        self.barriers = barriers
        self.actors = {}
        self.barrier_parties = {}
        for line in scenario.splitlines():
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            words = line.split()
            if len(words) < 2:
                raise ScenarioError(f"a line needs an actor and a step: {line}")
            if words[0] in ("consumer", "producer"):
                config = {}
                for setting in words[2:]:
                    key, equals, value = setting.partition("=")
                    if not equals:
                        raise ScenarioError(f"not key=value: {setting}")
                    config[key] = value
                self.actors[words[1]] = Actor(words[0], words[1], config)
                continue
            actor = self.actors.get(words[0])
            if actor is None:
                raise ScenarioError(f"step for an undeclared actor: {line}")
            if words[1] == "barrier":
                name = words[2] if len(words) > 2 else ""
                self.barrier_parties.setdefault(name, []).append(words[0])
            actor.steps.append(words[1:])

    def topic(self, name):
        return f"{name}-{self.suffix}"

    def logical_topic(self, topic):
        ending = f"-{self.suffix}"
        return topic[: -len(ending)] if topic.endswith(ending) else topic

    def partition_name(self, topic, partition):
        return f"{self.logical_topic(topic)}-{partition}"

    def partition_names(self, partitions):
        return sorted({self.partition_name(p.topic, p.partition) for p in partitions})

    def partition(self, name, offset=None, metadata=None):
        """Returns the `TopicPartition` of `name`, written `topic:index`, at `offset`, with
        `metadata`."""
        topic, colon, index = name.rpartition(":")
        if not colon:
            raise ScenarioError(f"not topic:partition: {name}")
        try:
            index = int(index)
        except ValueError:
            raise ScenarioError(f"not a partition index: {name}") from None
        if offset is None:
            return TopicPartition(self.topic(topic), index)
        if metadata is None:
            # The binding takes no metadata as an absent argument, and refuses None.
            return TopicPartition(self.topic(topic), index, offset)
        return TopicPartition(self.topic(topic), index, offset, metadata)

    def partitions(self, names, offset=None):
        return [self.partition(name, offset) for name in names.split(",")]

    def consumer_config(self, actor, member):
        """Returns the client configuration of `actor`, without the driver's own `driver.`
        options, in librdkafka's keys and values, with the driver's callbacks."""
        config = {
            "bootstrap.servers": self.bootstrap,
            "client.id": actor.name,
            "error_cb": member.on_error,
            "on_commit": member.on_commit,
            "statistics.interval.ms": STATISTICS_INTERVAL_MS,
            "stats_cb": member.on_statistics,
        }
        for key, value in actor.config.items():
            if key.startswith("driver."):
                continue
            if key in SUFFIXED_CONFIGS:
                config[key] = f"{value}-{self.suffix}"
            else:
                config[key] = librdkafka_value(key, value)
        return config

    def mark_failed(self):
        """Tells every actor, in this process and in the other drivers, that an actor failed."""
        try:
            os.makedirs(self.barriers, exist_ok=True)
            open(os.path.join(self.barriers, "failed"), "w").close()
        except OSError as error:
            log(f"confluent_scenario: marking the failure: {error}")

    def failed(self):
        return os.path.exists(os.path.join(self.barriers, "failed"))

    def reach_barrier(self, actor, name):
        os.makedirs(self.barriers, exist_ok=True)
        open(os.path.join(self.barriers, f"{name}.{actor}"), "w").close()

    def barrier_passed(self, name):
        """Returns whether every actor with a step `barrier NAME` reached it."""
        return all(
            os.path.exists(os.path.join(self.barriers, f"{name}.{party}"))
            for party in self.barrier_parties.get(name, [])
        )


class ConsumerActor:
    """A consumer of the scenario, its rebalance listener and commit callback, and the records
    that it received since its last start."""

    def __init__(self, run, actor):
        self.run = run
        self.actor = actor
        self.consumer = None
        self.received = 0
        # The step that the member runs, which each callback prints as `during`, so that a
        # comparison can check that a callback ran inside a call that polls.
        self.step_name = None
        # The outcome of the asynchronous commit that the driver waits for: None until its
        # callback runs, then a list that holds the error, if any.
        self.async_commit = None
        # The fetch state of each partition, keyed by (topic, partition), from librdkafka's last
        # statistics. A rebalance empties it.
        self.fetch_states = {}

    def emit(self, event, **fields):
        emit(self.actor.name, event, **fields)

    def emit_callback(self, event, **fields):
        """Prints a callback's event, with the step that it ran during."""
        self.emit(event, **fields, during=self.step_name)

    def on_assign(self, consumer, partitions):
        self.fetch_states = {}
        self.emit_callback("assigned", partitions=self.run.partition_names(partitions))

    def on_revoke(self, consumer, partitions):
        self.fetch_states = {}
        self.emit_callback("revoked", partitions=self.run.partition_names(partitions))
        if self.actor.commits_on_revoke():
            try:
                consumer.commit(asynchronous=False)
                error = None
            except KafkaException as exception:
                error = java_exception(exception.args[0])
            self.emit_callback("commit", mode="on-revoke", error=error)

    def on_lost(self, consumer, partitions):
        self.fetch_states = {}
        self.emit_callback("lost", partitions=self.run.partition_names(partitions))

    def on_statistics(self, statistics):
        """Keeps the fetch state of each partition from librdkafka's statistics."""
        topics = json.loads(statistics).get("topics", {})
        self.fetch_states = {
            (topic, int(index)): partition["fetch_state"]
            for topic, entry in topics.items()
            for index, partition in entry.get("partitions", {}).items()
        }

    def on_commit(self, error, partitions):
        # The log shows which commits reach the callback: auto-commits do too.
        log(f"{self.actor.name}: commit callback: {error}, {len(partitions)} partitions")
        self.async_commit = [None if error is None else java_exception(error)]

    def on_error(self, error):
        log(f"{self.actor.name}: error {error}")

    def run_steps(self):
        for step in self.actor.steps:
            try:
                self.step(step)
            except KafkaException as exception:
                self.emit("error", step=step[0], error=java_exception(exception.args[0]))
        if self.consumer is not None:
            self.step_name = "close"
            self.consumer.close()
            self.consumer = None
            self.emit("closed")

    def require_consumer(self):
        if self.consumer is None:
            raise ScenarioError(f"{self.actor.name}: a step before start")
        return self.consumer

    def step(self, step):
        self.step_name = step[0]

        def argument(index):
            if index >= len(step):
                raise ScenarioError(f"{step} needs argument {index}")
            return step[index]

        name = argument(0)
        if name == "start":
            self.consumer = Consumer(self.run.consumer_config(self.actor, self))
            self.received = 0
            self.emit("started")
        elif name == "subscribe":
            topics = [self.run.topic(topic) for topic in argument(1).split(",")]
            self.require_consumer().subscribe(
                topics, on_assign=self.on_assign, on_revoke=self.on_revoke, on_lost=self.on_lost
            )
        elif name == "assign":
            self.require_consumer().assign(self.run.partitions(argument(1)))
        elif name == "unsubscribe":
            self.require_consumer().unsubscribe()
        elif name == "poll":
            self.poll(step)
        elif name == "received":
            self.check_received(int(argument(1)))
        elif name == "commit-sync":
            if len(step) > 1:
                metadata = commit_metadata(step)
                offsets = []
                for entry in step[1].split(","):
                    partition, equals, offset = entry.partition("=")
                    if not equals:
                        raise ScenarioError(f"not partition=offset: {entry}")
                    try:
                        offset = int(offset)
                    except ValueError:
                        raise ScenarioError(f"not an offset: {entry}") from None
                    offsets.append(self.run.partition(partition, offset, metadata))
                self.require_consumer().commit(offsets=offsets, asynchronous=False)
            else:
                self.require_consumer().commit(asynchronous=False)
            self.emit("commit", mode="sync", error=None)
        elif name == "commit-async":
            self.commit_async()
        elif name == "position":
            partition = self.run.partition(argument(1))
            positions = self.require_consumer().position([partition])
            offset = offset_value(positions[0].offset) if positions else None
            self.emit(
                "position",
                partition=self.run.partition_name(partition.topic, partition.partition),
                offset=offset,
            )
        elif name == "committed":
            partitions = self.run.partitions(argument(1))
            committed = self.require_consumer().committed(partitions, timeout=DEFAULT_TIMEOUT)
            offsets = {}
            metadata = {}
            absent = []
            for p in committed:
                name = self.run.partition_name(p.topic, p.partition)
                # A partition without a committed offset has no metadata either.
                offsets[name] = p.offset if p.offset >= 0 else None
                metadata[name] = p.metadata if p.offset >= 0 else None
                # The binding returns None for an empty metadata. The driver prints the empty
                # string that Kafka returns, and names the partition in `absent_metadata`, so
                # that the comparison still checks every other value.
                if p.offset >= 0 and p.metadata is None:
                    metadata[name] = ""
                    absent.append(name)
            fields = {
                "offsets": dict(sorted(offsets.items())),
                "metadata": dict(sorted(metadata.items())),
            }
            if absent:
                fields["absent_metadata"] = sorted(absent)
            self.emit("committed", **fields)
        elif name == "seek":
            try:
                offset = int(argument(2))
            except ValueError:
                raise ScenarioError(f"not an offset: {step}") from None
            self.require_consumer().seek(self.run.partition(argument(1), offset))
        elif name == "seek-beginning":
            self.seek_all(argument(1), OFFSET_BEGINNING)
        elif name == "seek-end":
            self.seek_all(argument(1), OFFSET_END)
        elif name == "pause":
            self.require_consumer().pause(self.run.partitions(argument(1)))
        elif name == "resume":
            self.require_consumer().resume(self.run.partitions(argument(1)))
        elif name == "enforce-rebalance":
            # confluent-kafka-python and librdkafka have no call that asks for a rebalance.
            self.require_consumer()
            self.emit("error", step="enforce-rebalance", error="Unsupported")
        elif name == "assignment":
            assignment = self.require_consumer().assignment()
            self.emit(
                "assignment",
                label=step[1] if len(step) > 1 else None,
                partitions=self.run.partition_names(assignment),
            )
        elif name == "close":
            # The rebalance listener runs inside close.
            consumer = self.require_consumer()
            self.consumer = None
            consumer.close()
            self.emit("closed")
        elif name == "barrier":
            self.barrier(argument(1), len(step) > 2 and step[2] == "poll")
        elif name == "sleep":
            try:
                time.sleep(int(argument(1)) / 1000)
            except ValueError:
                raise ScenarioError(f"not milliseconds: {step}") from None
        else:
            raise ScenarioError(f"unknown consumer step {name} in {step}")

    def seek_all(self, names, offset):
        for partition in self.run.partitions(names, offset):
            self.require_consumer().seek(partition)

    def commit_async(self):
        """Commits the consumer's state without waiting, then polls until the commit's
        callback runs, which librdkafka calls only inside a later poll."""
        consumer = self.require_consumer()
        self.async_commit = None
        try:
            consumer.commit(asynchronous=True)
        except KafkaException as exception:
            # A commit that fails before it is sent reports its outcome as the commit's, as
            # Kafka's `commitAsync` passes it to the callback.
            self.emit("commit", mode="async", error=java_exception(exception.args[0]))
            return
        deadline = time.monotonic() + ASYNC_COMMIT_TIMEOUT
        while self.async_commit is None and time.monotonic() < deadline:
            self.poll_once(0.05)
        error = "TimeoutException" if self.async_commit is None else self.async_commit[0]
        self.emit("commit", mode="async", error=error)

    def barrier(self, name, polling):
        """Waits until every actor with this barrier reached it. A member that polls while it
        waits rejoins when another member joins or leaves, so the rebalance of the other member
        ends."""
        self.run.reach_barrier(self.actor.name, name)
        deadline = time.monotonic() + BARRIER_TIMEOUT
        while not self.run.barrier_passed(name):
            if self.run.failed():
                raise ScenarioError(f"{self.actor.name}: barrier {name}: another actor failed")
            if time.monotonic() > deadline:
                raise ScenarioError(f"{self.actor.name}: barrier {name} timed out")
            if polling:
                self.poll_once(0.1)
            else:
                time.sleep(0.02)

    def check_received(self, expected):
        """Fails unless the consumer received exactly `expected` records since start."""
        if self.received != expected:
            raise ScenarioError(
                f"{self.actor.name}: received {self.received} records, not {expected}"
            )

    def poll(self, step):
        """Polls until the condition of `poll records=N|assigned=N|ms=N|positioned=P,...
        [timeout=MS]` holds: N records received since start, N partitions assigned, N
        milliseconds passed, or each partition P positioned.

        librdkafka's `position` knows a position only after it returned a message of the
        partition, so the condition `positioned` holds once librdkafka's statistics report each
        partition P as fetching (`fetch_state` `active`): librdkafka then has the offset that it
        fetches from, after any lookup that `auto.offset.reset` makes, as in the librdkafka
        driver.
        """
        if len(step) < 2:
            raise ScenarioError("poll needs a condition")
        until = step[1]
        condition, equals, target = until.partition("=")
        if not equals:
            raise ScenarioError(f"not condition=N: {until}")
        positioned = None
        if condition == "positioned":
            positioned = [(p.topic, p.partition) for p in self.run.partitions(target)]
            target = 0
        else:
            try:
                target = int(target)
            except ValueError:
                raise ScenarioError(f"not a number: {until}") from None
        timeout = target / 1000 if condition == "ms" else DEFAULT_TIMEOUT
        if len(step) > 2 and step[2].startswith("timeout="):
            try:
                timeout = int(step[2][len("timeout=") :]) / 1000
            except ValueError:
                raise ScenarioError(f"not milliseconds: {step[2]}") from None

        deadline = time.monotonic() + timeout
        while True:
            if condition == "records":
                met = self.received >= target
            elif condition == "assigned":
                met = len(self.require_consumer().assignment()) == target
            elif condition == "ms":
                met = False
            elif condition == "positioned":
                met = all(
                    self.fetch_states.get(partition) == "active" for partition in positioned
                )
            else:
                raise ScenarioError(f"unknown poll condition {condition}")
            remaining = deadline - time.monotonic()
            if met or remaining <= 0:
                break
            # A poll for records asks for no more than it still needs, as the librdkafka
            # driver's poll returns one record at a time, so that both stop at the same record.
            limit = (
                min(target - self.received, MAX_POLL_RECORDS)
                if condition == "records"
                else MAX_POLL_RECORDS
            )
            self.poll_once(min(remaining, 0.1), limit)

        self.emit("poll", until=until, met=condition == "ms" or met)
        if condition != "ms" and not met:
            raise ScenarioError(f"{self.actor.name}: poll {until} did not hold")

    def poll_once(self, timeout, limit=MAX_POLL_RECORDS):
        """Polls once, for at most `timeout` seconds and `limit` records, and prints each record
        that it returns.

        `consume` returns a list of messages, and a message may hold an error instead of a
        record. The application receives every record of the list, so the driver prints each
        one, then raises the first error that a Java poll would.
        """
        messages = self.require_consumer().consume(
            num_messages=limit, timeout=timeout
        )
        raised = None
        for message in messages:
            error = message.error()
            if error is None:
                self.emit("record", **self.record(message))
                self.received += 1
            elif raised_by_java_poll(error):
                raised = raised or error
            else:
                # An error that the client recovers from by itself, which Kafka's poll does not
                # raise: the driver prints it and polls on.
                self.emit("poll-error", error=java_exception(error))
        if raised is not None:
            raise KafkaException(raised)

    def record(self, message):
        headers = [[key, text(value)] for key, value in (message.headers() or [])]
        return {
            "partition": self.run.partition_name(message.topic(), message.partition()),
            "offset": message.offset(),
            "key": text(message.key()),
            "value": text(message.value()),
            "headers": headers,
        }


def commit_metadata(step):
    """Returns the metadata of `commit-sync P=OFFSET[,...] [metadata=TEXT|metadata-bytes=N]`:
    TEXT, N bytes of `m`, or none, which Kafka's consumer sends as an empty string and this
    driver passes to librdkafka as no metadata."""
    if len(step) < 3:
        return None
    option = step[2]
    if option.startswith("metadata="):
        return option[len("metadata=") :]
    if option.startswith("metadata-bytes="):
        try:
            return "m" * int(option[len("metadata-bytes=") :])
        except ValueError:
            raise ScenarioError(f"not a number of bytes: {option}") from None
    raise ScenarioError(f"unknown commit-sync option {option}")


def offset_value(offset):
    """Returns the offset that librdkafka reports, as a number, or its name for a logical
    offset, such as `Invalid` for a position that the consumer does not know."""
    return OFFSET_NAMES.get(offset, offset)


def text(value):
    return None if value is None else value.decode("utf-8", errors="replace")


def run_member(run, actor, outcomes):
    """Runs the consumer `actor`, and marks the run failed when its scenario can't go on."""
    member = ConsumerActor(run, actor)
    try:
        member.run_steps()
        outcomes[actor.name] = True
    except Exception:  # noqa: BLE001: any failure of a member fails the run.
        log(
            f"confluent_scenario: {actor.name} failed during {member.step_name}:\n"
            + traceback.format_exc()
        )
        # The other actors stop at their next barrier, instead of waiting for its timeout.
        run.mark_failed()
        outcomes[actor.name] = False


def main(arguments):
    if len(arguments) < 5:
        log("usage: scenario.py SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...")
        return 2
    scenario, bootstrap, suffix, barriers, members = (*arguments[:4], arguments[4:])
    try:
        with open(scenario, encoding="utf-8") as file:
            run = Run(file.read(), bootstrap, suffix, barriers)
    except (OSError, ScenarioError) as error:
        log(f"confluent_scenario: reading {scenario}: {error}")
        return 1

    threads = []
    outcomes = {}
    for member in members:
        actor = run.actors.get(member)
        if actor is None:
            log(f"confluent_scenario: no actor {member} in {scenario}")
            return 1
        if actor.kind != "consumer":
            log(f"confluent_scenario: {member} is a {actor.kind}: this driver runs only consumers")
            return 1
        thread = threading.Thread(target=run_member, args=(run, actor, outcomes), name=member)
        thread.start()
        threads.append(thread)
    for thread in threads:
        thread.join()

    if all(outcomes.get(member, False) for member in members):
        return 0
    run.mark_failed()
    return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
