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

"""Compares the runs of client-diff scenarios, and reports every difference.

Usage: python3 -I diff.py [--complete] RESULTS EXPECTED FINDINGS [BASELINE]

RESULTS holds one folder per scenario, with one folder per run (java, rust, librdkafka,
nisshi-rdkafka, and the mixed runs) that run.sh wrote, or a file `skipped` that names the FINDINGS
row for which run.sh skipped the scenario. A file RUN.skipped names the row for which run.sh
skipped one run of the scenario. Each difference has a key, such as
`trace:m1:apis:only-java:OffsetForLeaderEpoch`. The key of a difference between the Java run and
the run of another client than nisshi_client::Consumer starts with that run's name, such as
`librdkafka:trace:m1:apis:only-java:OffsetForLeaderEpoch`. A difference whose key matches a line of
EXPECTED is reported as expected; any other fails the comparison. A key that starts with `run:`
or `mixed:` is never expected: it means that a run failed, or that a mixed group did not consume
each record once. BASELINE is the RESULTS folder of a run against Kafka: given one, the script
also compares each run with the same run against Kafka, under keys that start with `broker:`,
and lists each run that it can't compare, because the Kafka run is missing or one of its drivers
failed, under "no Kafka baseline".
With --complete, which run.sh passes when it ran every scenario, a line of EXPECTED for this
target that matched no difference fails the comparison too.

Exits with 1 when a difference is unexpected, a line of EXPECTED or a skip cites a row that
FINDINGS does not hold, or a recording lacks a field that the comparison reads.
"""

import difflib
import fnmatch
import json
import os
import sys

API_NAMES = {
    0: "Produce", 1: "Fetch", 2: "ListOffsets", 3: "Metadata", 8: "OffsetCommit",
    9: "OffsetFetch", 10: "FindCoordinator", 11: "JoinGroup", 12: "Heartbeat",
    13: "LeaveGroup", 14: "SyncGroup", 18: "ApiVersions", 22: "InitProducerId",
    23: "OffsetForLeaderEpoch",
}

# The version of the proxy's recording format that this script reads.
RECORDING_FORMAT = 1

# The requests whose order the comparison keeps. Heartbeat and Metadata requests go out on a
# timer, and Kafka's consumer looks up its coordinator again whenever its connection to it
# drops, so the comparison keeps only the distinct requests of each, and Fetch has its own.
SEQUENCED = {"JoinGroup", "SyncGroup", "LeaveGroup", "OffsetCommit", "OffsetFetch",
             "ListOffsets"}

# Free text that each client words in its own way.
IGNORED_FIELDS = {"tag_buffer", "reason"}

# The drivers and the runs, with each driver's traits, which run.sh reads too. README.md
# describes each trait.
TABLE = json.load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "drivers.json"),
                       encoding="utf-8"))
DRIVERS, RUNS = TABLE["drivers"], TABLE["runs"]

# The tolerance of the comparison of how many requests of each API a member of a run of a driver
# without `ordered_requests` sent: librdkafka retries and repeats some on its own timers.
REQUEST_COUNT_TOLERANCE = {}

# The steps during which a client polls, the only ones in which a rebalance callback may run.
POLLING_STEPS = {"poll", "barrier", "close", "commit-async", "unsubscribe"}

# The keys of differences that no line of the expected-differences file may accept.
NEVER_EXPECTED = ("run:", "mixed:", "group:")

# What a driver's exit status means, beyond a failure of its own.
EXIT_CAUSES = {124: "it timed out after RUN_SECONDS", 125: "docker could not start its container"}


def driver_of(run_name):
    return DRIVERS[RUNS[run_name]["driver"]]


class FormatError(Exception):
    """A recording or an output that lacks a field that the comparison reads."""


class Reader:
    """Reads the consumer protocol's subscription and assignment (ConsumerProtocol*.json)."""

    def __init__(self, data):
        self.data = data
        self.at = 0

    def take(self, count):
        if self.at + count > len(self.data):
            raise ValueError("short")
        chunk = self.data[self.at:self.at + count]
        self.at += count
        return chunk

    def int(self, size):
        return int.from_bytes(self.take(size), "big", signed=True)

    def string(self):
        length = self.int(2)
        return None if length < 0 else self.take(length).decode("utf-8", "replace")

    def bytes(self):
        length = self.int(4)
        return None if length < 0 else self.take(length).hex()

    def array(self, item):
        length = self.int(4)
        return None if length < 0 else [item() for _ in range(length)]

    def partitions(self):
        return {"topic": self.string(), "partitions": self.array(lambda: self.int(4))}


def recorded_bytes(field):
    """Returns the bytes of a byte field that the proxy recorded whole, as {len, hex}."""
    if not isinstance(field, dict) or "hex" not in field:
        raise FormatError(f"a consumer protocol field without its bytes: {field!r}")
    return bytes.fromhex(field["hex"])


def subscription(field):
    data = recorded_bytes(field)
    try:
        reader = Reader(data)
        version = reader.int(2)
        decoded = {"version": version, "topics": reader.array(reader.string),
                   "user_data": reader.bytes()}
        if version >= 1:
            decoded["owned_partitions"] = reader.array(reader.partitions)
        if version >= 2:
            decoded["generation_id"] = reader.int(4)
        if version >= 3:
            decoded["rack_id"] = reader.string()
        return decoded
    except ValueError:
        return {"undecodable": data.hex()}


def assignment(field):
    data = recorded_bytes(field)
    try:
        reader = Reader(data)
        return {"version": reader.int(2), "assigned_partitions": reader.array(reader.partitions),
                "user_data": reader.bytes()}
    except ValueError:
        return {"undecodable": data.hex()}


class Run:
    """One run of a scenario: what its actors printed, and what its consumers sent."""

    def __init__(self, folder):
        self.folder = folder
        self.name = os.path.basename(folder)
        self.failed = []
        for line in read_lines(os.path.join(folder, "status")):
            driver, status = line.split()
            if status != "0":
                self.failed.append((driver, int(status)))
        self.suffix = read_text(os.path.join(folder, "suffix")).strip()
        self.members = read_text(os.path.join(folder, "consumers")).split()
        self.events = [json.loads(line) for line in read_lines(os.path.join(folder, "events.jsonl"))
                       if line.startswith("{")]
        self.trace = []
        for name in ("trace-java.jsonl", "trace-host.jsonl"):
            self.trace += read_recording(os.path.join(folder, name))
        self.trace.sort(key=lambda line: line["time_us"])
        self.member_ids = {}
        self.topic_ids = {}
        for line in self.trace:
            if line["direction"] != "response":
                continue
            body = line["body"].get("JoinGroupResponse")
            if body and body["member_id"]:
                self.member_ids[body["member_id"]] = line["client_id"]
            for topic in (line["body"].get("MetadataResponse") or {"topics": None})["topics"] or []:
                if topic["topic_id"] and topic["name"]:
                    self.topic_ids[str(topic["topic_id"])] = topic["name"]

    def normal(self, value):
        """Returns `value` without this run's suffix, member ids and free text."""
        if isinstance(value, dict):
            return {key: self.normal(item) for key, item in value.items()
                    if key not in IGNORED_FIELDS}
        if isinstance(value, list):
            return [self.normal(item) for item in value]
        if isinstance(value, str):
            if value in self.member_ids:
                return "<" + self.member_ids[value] + ">"
            return value.replace("-" + self.suffix, "")
        return value

    def topic_name(self, topic):
        """Returns the name of a topic in a Fetch request or response, without the suffix."""
        return self.normal(topic["topic"] or self.topic_ids.get(str(topic["topic_id"]))
                           or str(topic["topic_id"]))

    def member_events(self, member):
        """Returns the events of `member`, without the member and the step that a callback ran
        during, which only some drivers print."""
        return [{key: value for key, value in event.items() if key not in ("member", "during")}
                for event in self.events if event.get("member") == member]

    def requests(self, member):
        """Yields each request of `member`: its API, version, where it went, its body, the
        body of its response."""
        responses = {(line["recording"], line["connection"], line["correlation_id"]): line
                     for line in self.trace if line["direction"] != "request"}
        for line in self.trace:
            if line["client_id"] == member and line["direction"] == "request":
                (body_name, body), = line["body"].items()
                where = (line["recording"], line["connection"], line["correlation_id"])
                response = responses.get(where)
                response_body = None
                if response and response["direction"] == "response":
                    response_body = next(iter(response["body"].values()))
                yield (API_NAMES.get(line["api_key"], body_name), line["api_version"], where,
                       body, response_body)


def read_recording(path):
    """Returns the lines of a proxy recording, each with the id of its recording."""
    lines = read_lines(path)
    if not lines:
        return []
    header = json.loads(lines[0])
    if header.get("format") != RECORDING_FORMAT or "recording" not in header:
        raise FormatError(f"{path}: not a recording of format {RECORDING_FORMAT}: {lines[0]}")
    recorded = []
    for line in lines[1:]:
        entry = json.loads(line)
        for field in ("connection", "direction", "time_us", "api_key", "api_version",
                      "correlation_id", "client_id"):
            if field not in entry:
                raise FormatError(f"{path}: a line without {field}: {line[:200]}")
        if entry["direction"] != "error" and "body" not in entry:
            raise FormatError(f"{path}: a line without its body: {line[:200]}")
        entry["recording"] = header["recording"][:8]
        recorded.append(entry)
    return recorded


def read_lines(path):
    return read_text(path).splitlines() if os.path.exists(path) else []


def read_text(path):
    with open(path, encoding="utf-8") as file:
        return file.read()


def leaf_differences(left, right, path=""):
    """Returns the path of each field in which `left` and `right` differ."""
    if isinstance(left, dict) and isinstance(right, dict):
        found = []
        for key in sorted(set(left) | set(right)):
            found += leaf_differences(left.get(key), right.get(key), f"{path}.{key}" if path else key)
        return found
    if isinstance(left, list) and isinstance(right, list) and len(left) == len(right):
        found = []
        for index, (one, other) in enumerate(zip(left, right)):
            found += leaf_differences(one, other, f"{path}[{index}]")
        return found
    return [] if left == right else [path]


def without_indexes(path):
    out, depth = [], 0
    for character in path:
        if character == "[":
            depth += 1
            out.append("[]")
        elif character == "]":
            depth -= 1
        elif depth == 0:
            out.append(character)
    return "".join(out)


def brief(value, limit=300):
    text = json.dumps(value, sort_keys=True)
    return text if len(text) <= limit else text[:limit] + "..."


def label_of(value):
    """Returns a short label of a flat request or a value, for the key of a difference."""
    if isinstance(value, dict):
        return ",".join(f"{key}={label_of(item)}" for key, item in sorted(value.items()))
    if isinstance(value, list):
        return "+".join(label_of(item) for item in value)
    return json.dumps(value) if not isinstance(value, str) else value


def located(name, index, where):
    """Returns where an entry of a sequence is: its side, its index and, for a request, its
    recording, connection and correlation id."""
    if where is None:
        return f"{name}[{index}]"
    recording, connection, correlation_id = where
    return f"{name}[{index}] ({recording} connection {connection} correlation {correlation_id})"


def compare_sequences(differences, key, left_name, left, right_name, right, label,
                      left_where=None, right_where=None):
    """Reports each block of `left` and `right` that differs, field by field where both sides
    hold an entry of the same kind."""
    left_where = left_where or [None] * len(left)
    right_where = right_where or [None] * len(right)
    encoded_left = [json.dumps(item, sort_keys=True) for item in left]
    encoded_right = [json.dumps(item, sort_keys=True) for item in right]
    matcher = difflib.SequenceMatcher(None, encoded_left, encoded_right, autojunk=False)
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal":
            continue
        pairs = list(zip(range(i1, i2), range(j1, j2)))
        for i, j in pairs:
            one, other = left[i], right[j]
            here = located(left_name, i, left_where[i])
            there = located(right_name, j, right_where[j])
            if label(one) != label(other):
                differences.append((f"{key}:{label(one)}/{label(other)}",
                                    f"{here} {brief(one)}\n    {there} {brief(other)}"))
                continue
            for path in leaf_differences(one, other):
                differences.append((f"{key}:{label(one)}.{without_indexes(path)}",
                                    f"{here} vs {there} at {path}: "
                                    f"{brief(pick(one, path))} vs {brief(pick(other, path))}"))
        for i in range(i1 + len(pairs), i2):
            differences.append((f"{key}:only-{left_name}:{label(left[i])}",
                                f"{located(left_name, i, left_where[i])} {brief(left[i])}"))
        for j in range(j1 + len(pairs), j2):
            differences.append((f"{key}:only-{right_name}:{label(right[j])}",
                                f"{located(right_name, j, right_where[j])} {brief(right[j])}"))


def pick(value, path):
    """Returns the field of `value` at `path`, as `leaf_differences` writes it."""
    for part in path.replace("[", ".[").split("."):
        if not part:
            continue
        if part.startswith("["):
            index = int(part[1:-1])
            value = value[index] if isinstance(value, list) and index < len(value) else None
        else:
            value = value.get(part) if isinstance(value, dict) else None
    return value


def collapse(entries, locations):
    """Drops each entry that repeats the one before it, such as a retried request, and keeps
    where the first of each run of repeats went."""
    kept, kept_locations = [], []
    for index, entry in enumerate(entries):
        if index == 0 or entries[index - 1] != entry:
            kept.append(entry)
            kept_locations.append(locations[index])
    return kept, kept_locations


class Trace:
    """What one member sent, reduced to what both clients must send alike."""

    def __init__(self, run, member):
        self.group = []
        self.group_locations = []
        self.heartbeats = {}
        self.coordinators = {}
        self.metadata = {}
        self.fetch_shapes = {}
        self.fetch_partitions = {}
        self.fetch_sessions = False
        self.sessions = {}
        self.versions = {}
        self.apis = {}

        self.received = {(event["partition"], event["offset"])
                          for event in run.member_events(member) if event["event"] == "record"}
        for api, version, where, body, response in run.requests(member):
            self.apis.setdefault(api, where)
            self.versions.setdefault(api, set()).add(version)
            if api == "Fetch":
                self.add_fetch(run, where, body, response)
                continue
            body = run.normal(sequenced(api, body))
            if api in SEQUENCED:
                self.group.append(dict(body, api=api))
                self.group_locations.append(where)
            elif api == "Heartbeat":
                # The JoinGroup and SyncGroup requests carry each generation, and a member
                # that closes soon after a rebalance may or may not heartbeat in the new one.
                body = {key: value for key, value in body.items() if key != "generation_id"}
                self.heartbeats.setdefault(label_of(body), where)
            elif api == "FindCoordinator":
                self.coordinators.setdefault(label_of(body), where)
            elif api == "Metadata":
                topics = sorted(topic["name"] for topic in body["topics"] or [])
                self.metadata.setdefault(label_of(dict(body, topics=topics)), where)
        self.group, self.group_locations = collapse(self.group, self.group_locations)

    def add_fetch(self, run, where, body, response):
        if body["session_id"] != 0 or body["session_epoch"] != -1:
            self.fetch_sessions = True
        # A tag buffer is [[count], [[tag], [size], byte, ...], ...].
        tags = [entry[0][0] for entry in (body["tag_buffer"] or [[0]])[1:]]
        shape = {key: value for key, value in body.items()
                 if key not in ("topics", "forgotten_topics_data", "session_id", "session_epoch",
                                "tag_buffer")}
        shape["tagged_fields"] = tags
        self.fetch_shapes.setdefault(label_of(shape), where)

        # Kafka's consumer lists only the partitions that changed in a fetch of a session, so
        # the fetch session of each connection is rebuilt to know what each fetch asked for.
        session = self.sessions.setdefault(where[:2], {})
        if body["session_epoch"] in (0, -1):
            session.clear()
        for topic in body["forgotten_topics_data"] or []:
            for index in topic["partitions"] or []:
                session.pop((topic_key(topic), index), None)
        for topic in body["topics"] or []:
            for partition in topic["partitions"]:
                fields = {key: value for key, value in partition.items() if key != "tag_buffer"}
                fields["partition"] = f"{run.topic_name(topic)}-{partition['partition']}"
                session[(topic_key(topic), partition["partition"])] = fields

        # A fetch that returned no records, or records that the application never received,
        # depends on timing: Kafka sends the next fetch before its poll returns, a consumer that
        # closes or gives up the partition drops the records of a fetch that was still waiting,
        # and one that closes at once never reads the response. So the comparison keeps the
        # partitions that returned a record that the member received.
        for topic in (response or {"responses": None})["responses"] or []:
            for partition in topic["partitions"] or []:
                records = partition["records"]
                fields = session.get((topic_key(topic), partition["partition_index"]))
                if fields and isinstance(records, dict) and any(
                        (fields["partition"], offset) in self.received
                        for batch in records["batches"] or []
                        for offset in range(batch["base_offset"],
                                            batch["base_offset"] + batch["last_offset_delta"] + 1)):
                    self.fetch_partitions.setdefault(label_of(fields), where)


def topic_key(topic):
    """Returns the name or the id of a topic in a Fetch request or response."""
    return topic["topic"] or str(topic["topic_id"])


def sorted_partitions(value):
    """Returns `value` with each list of topics or partitions in order. Kafka's consumer lists
    them in the order of a `HashMap`, which does not mean anything."""
    if isinstance(value, dict):
        return {key: sorted_partitions(item) for key, item in value.items()}
    if isinstance(value, list):
        items = [sorted_partitions(item) for item in value]
        if all(isinstance(item, int) for item in items):
            return sorted(items)
        for field in ("name", "topic", "partition_index", "partition"):
            if items and all(isinstance(item, dict) and field in item for item in items):
                return sorted(items, key=lambda item: json.dumps(item[field]))
        return items
    return value


def sequenced(api, body):
    """Returns `body` with the consumer protocol's bytes decoded, and its topics and partitions
    in order."""
    if api in ("OffsetCommit", "OffsetFetch", "ListOffsets"):
        return sorted_partitions(body)
    if api == "JoinGroup":
        body = dict(body)
        body["protocols"] = [dict(protocol, metadata=subscription(protocol["metadata"]))
                             for protocol in body["protocols"] or []]
    elif api == "SyncGroup":
        body = dict(body)
        body["assignments"] = sorted(
            (dict(entry, assignment=assignment(entry["assignment"]))
             for entry in body["assignments"] or []),
            key=lambda entry: entry["member_id"])
    return body


def compare_sets(differences, key, left_name, left, right_name, right):
    """Reports each entry of `left` or `right` that the other lacks, with the entry in the key."""
    for only, name, other in ((left, left_name, right), (right, right_name, left)):
        for entry in sorted(set(only) - set(other)):
            differences.append((f"{key}:only-{name}:{entry}",
                                f"{located(name, 0, only[entry])} {entry}"))


def field_values(entries):
    """Returns each field of the requests in `entries`, named API.PATH without indexes, with the
    distinct values that it held."""
    values = {}

    def walk(path, value):
        if isinstance(value, dict):
            for key, item in value.items():
                walk(f"{path}.{key}", item)
        elif isinstance(value, list) and value:
            for item in value:
                walk(f"{path}[]", item)
        else:
            values.setdefault(path, set()).add(json.dumps(value, sort_keys=True))

    for entry in entries:
        walk(entry["api"], {key: item for key, item in entry.items() if key != "api"})
    return values


def compare_fields(differences, key, left_name, left, right_name, right):
    """Reports each field of an API that both sides sent with other values. The key names the
    field, as a key of `compare_sequences` does, and the detail both sets of values."""
    apis = {entry["api"] for entry in left} & {entry["api"] for entry in right}
    left_values = field_values(entry for entry in left if entry["api"] in apis)
    right_values = field_values(entry for entry in right if entry["api"] in apis)
    for path in sorted(left_values.keys() | right_values.keys()):
        one, other = left_values.get(path, {"absent"}), right_values.get(path, {"absent"})
        if one != other:
            differences.append((f"{key}:{path}",
                                f"{left_name} {brief(sorted(one))}\n    {right_name} {brief(sorted(other))}"))


def compare_counts(differences, key, left_name, left, right_name, right):
    """Reports each API of which the two sides sent a number of requests that differs by more
    than its REQUEST_COUNT_TOLERANCE, after a retry of the same request collapses into one, with
    both numbers in the key."""
    counts = {}
    for side, entries in ((0, left), (1, right)):
        for entry in entries:
            counts.setdefault(entry["api"], [0, 0])[side] += 1
    for api, (one, other) in sorted(counts.items()):
        if abs(one - other) > REQUEST_COUNT_TOLERANCE.get(api, 0):
            differences.append((f"{key}:{api}:{left_name}={one}:{right_name}={other}",
                                f"{left_name} sent {one} {api} requests, {right_name} {other}"))


def compare_traces(differences, prefix, member, left_name, left_run, right_name, right_run,
                   in_order=True):
    """Compares the requests of `member` in two runs. With `in_order` false, the group requests
    are compared field by field and by their number for each API, without their order:
    librdkafka sends them from threads of its own, so their order depends on timing."""
    left, right = Trace(left_run, member), Trace(right_run, member)
    key = f"{prefix}trace:{member}"
    if in_order:
        compare_sequences(differences, f"{key}:group", left_name, left.group, right_name,
                          right.group, lambda entry: entry["api"], left.group_locations,
                          right.group_locations)
    else:
        compare_fields(differences, f"{key}:fields", left_name, left.group, right_name, right.group)
        compare_counts(differences, f"{key}:counts", left_name, left.group, right_name, right.group)
    compare_sets(differences, f"{key}:heartbeat", left_name, left.heartbeats, right_name, right.heartbeats)
    compare_sets(differences, f"{key}:metadata", left_name, left.metadata, right_name, right.metadata)
    compare_sets(differences, f"{key}:coordinator", left_name, left.coordinators, right_name,
                 right.coordinators)
    compare_sets(differences, f"{key}:fetch:shape", left_name, left.fetch_shapes, right_name, right.fetch_shapes)
    compare_sets(differences, f"{key}:fetch:partitions", left_name, left.fetch_partitions,
                 right_name, right.fetch_partitions)
    if left.fetch_sessions != right.fetch_sessions:
        differences.append((f"{key}:fetch:sessions",
                            f"{left_name} {left.fetch_sessions}, {right_name} {right.fetch_sessions}"))
    compare_sets(differences, f"{key}:apis", left_name, left.apis, right_name, right.apis)
    for api in sorted(left.versions.keys() & right.versions.keys()):
        if left.versions[api] != right.versions[api]:
            one = "+".join(str(version) for version in sorted(left.versions[api]))
            other = "+".join(str(version) for version in sorted(right.versions[api]))
            differences.append((f"{key}:versions:{api}:{left_name}={one}:{right_name}={other}",
                                f"{left_name} {one}, {right_name} {other}"))


def records_by_partition(events, in_order=True):
    """Returns the records of `events` by partition, in the order of `events`, or by offset."""
    partitions = {}
    for event in events:
        if event["event"] == "record":
            partitions.setdefault(event["partition"], []).append(
                {key: value for key, value in event.items()
                 if key not in ("event", "partition", "member")})
    if not in_order:
        for records in partitions.values():
            records.sort(key=lambda record: record["offset"])
    return partitions


def compare_records(differences, key, left_name, left, right_name, right, in_order=True):
    left_records = records_by_partition(left, in_order)
    right_records = records_by_partition(right, in_order)
    for partition in sorted(left_records.keys() | right_records.keys()):
        one, other = left_records.get(partition, []), right_records.get(partition, [])
        if one != other:
            offsets = ([record["offset"] for record in one], [record["offset"] for record in other])
            differences.append((f"{key}:records:{partition}",
                                f"{left_name} offsets {offsets[0]}, {right_name} offsets {offsets[1]}"
                                + ("" if offsets[0] != offsets[1]
                                   else f": {brief(one)} vs {brief(other)}")))


CALLBACK_EVENTS = ("assigned", "revoked", "lost")


def is_callback(event):
    """Returns whether `event` comes from the rebalance listener: a callback, or its commit."""
    return event["event"] in CALLBACK_EVENTS or event.get("mode") == "on-revoke"


def event_kind(event):
    """Returns which sequence of a member's outcome `event` belongs to, for a driver without
    `ordered_events`: `callbacks` for the rebalance listener's, `polls` for the end of a `poll`
    step, `events` for the other steps', or None for a record."""
    if is_callback(event):
        return "callbacks"
    if event["event"] == "poll":
        return "polls"
    return None if event["event"] == "record" else "events"


def counted_partitions(event):
    """Returns `event` with the number of its partitions in place of their names."""
    if "partitions" not in event:
        return event
    return dict(event, partitions=len(event["partitions"]))


def compare_outcomes(differences, prefix, member, left_name, left_run, right_name, right_run,
                     records_by_group, driver):
    """Compares the outcomes of `member` in two runs, the right one of a run of `driver`.

    For a driver without `ordered_events`, the callbacks, the `poll` events and the other events
    are compared each in their own order: its poll returns after each callback, so a `poll` step
    can end between the callbacks of one cooperative rebalance, and the second rebalance of one
    can end after the scenario's next steps. `check_callbacks` checks where its callbacks ran.
    For a driver with `own_assignors`, the events name how many partitions they have, not which,
    and the records are compared for the group, by offset: the records and the requests still
    show which member read which partition."""
    left, right = left_run.member_events(member), right_run.member_events(member)
    if driver["own_assignors"]:
        left = [counted_partitions(event) for event in left]
        right = [counted_partitions(event) for event in right]
    key = f"{prefix}outcome:{member}"
    if driver["ordered_events"]:
        kinds = (("events", lambda event: event["event"] != "record"),)
    else:
        kinds = tuple((kind, lambda event, kind=kind: event_kind(event) == kind)
                      for kind in ("callbacks", "polls", "events"))
    for name, selected in kinds:
        compare_sequences(differences, f"{key}:{name}", left_name,
                          [event for event in left if selected(event)], right_name,
                          [event for event in right if selected(event)],
                          lambda event: event["event"])
    if not records_by_group and not driver["own_assignors"]:
        compare_records(differences, key, left_name, left, right_name, right)


def check_callbacks(differences, run):
    """Checks, for a run of a driver without `ordered_events`, that each callback ran inside a
    session of its member (after `started`, before `closed`) and during a step that polls."""
    open_members = set()
    for event in run.events:
        member = event.get("member")
        if event.get("event") == "started":
            open_members.add(member)
        elif event.get("event") == "closed":
            open_members.discard(member)
        elif event.get("event") in CALLBACK_EVENTS or event.get("mode") == "on-revoke":
            if member not in open_members:
                differences.append((f"run:{run.name}:{member}:callback-outside-session",
                                    f"{member} printed {brief(event)} outside a session"))
            if "during" in event and event["during"] not in POLLING_STEPS:
                differences.append((f"run:{run.name}:{member}:callback-during-{event['during']}",
                                    f"{member} printed {brief(event)} during a step that does "
                                    "not poll"))


def check_run(differences, run):
    """Reports a driver that failed, and a poll whose condition the run did not meet."""
    for driver, status in run.failed:
        cause = EXIT_CAUSES.get(status, f"it exited with {status}")
        differences.append((f"run:{run.name}:{driver}:failed",
                            f"{cause}; see {run.folder}/{driver}.log"))
    for event in run.events:
        if event.get("event") == "poll" and not event.get("met"):
            differences.append((f"run:{run.name}:{event['member']}:unmet",
                                f"{event['member']} poll {event['until']} did not hold"))


def produced(run, topics):
    """Returns the records of `topics` that the producers committed, by partition and offset."""
    return {(event["partition"], event["offset"]) for event in run.events
            if event.get("event") == "produced" and event["transaction"] != "abort"
            and event["partition"].rsplit("-", 1)[0] in topics}


def consumed(run, members):
    counts = {}
    for event in run.events:
        if event.get("event") == "record" and event.get("member") in members:
            entry = (event["partition"], event["offset"])
            counts[entry] = counts.get(entry, 0) + 1
    return counts


def labelled_assignments(run, members):
    """Returns the assignment that each of `members` printed at each label."""
    labelled = {}
    for event in run.events:
        if (event.get("event") == "assignment" and event.get("label")
                and event.get("member") in members):
            labelled.setdefault(event["label"], {})[event["member"]] = set(event["partitions"])
    return labelled


def scenario_groups(folder):
    """Returns each group of the scenario that run.sh copied into `folder` that has more than one
    consumer: its group id, its members, and the topics that they subscribe to."""
    groups, topics = {}, {}
    for line in read_lines(os.path.join(folder, "scenario.txt")):
        words = line.split()
        if line.startswith("#") or len(words) < 2:
            continue
        if words[0] == "consumer":
            config = dict(word.split("=", 1) for word in words[2:] if "=" in word)
            if "group.id" in config:
                groups.setdefault(config["group.id"], []).append(words[1])
        elif len(words) > 2 and words[1] == "subscribe":
            topics.setdefault(words[0], set()).update(words[2].split(","))
    return [(group, members, set().union(*(topics.get(member, set()) for member in members)))
            for group, members in sorted(groups.items()) if len(members) > 1]


def check_group(differences, run, java, groups, driver):
    """Checks that the members of each group of the run consume each committed record of the
    group's topics exactly once, and at each labelled `assignment` step own disjoint partitions
    that cover the partitions of the Java run's members, or as many partitions for a driver with
    `own_assignors`."""
    key = f"{'mixed' if RUNS[run.name]['mixed'] else 'group'}:{run.name}"
    for group, members, topics in groups:
        expected, found = produced(run, topics), consumed(run, members)
        missing = sorted(expected - set(found))
        duplicated = sorted(entry for entry, count in found.items() if count > 1)
        unknown = sorted(set(found) - expected)
        if missing or duplicated or unknown:
            differences.append((f"{key}:records",
                                f"group {group}: not consumed {missing[:20]}, consumed more than "
                                f"once {duplicated[:20]}, never produced {unknown[:20]}"))
        java_labelled = labelled_assignments(java, members) if java else {}
        for label, assignments in sorted(labelled_assignments(run, members).items()):
            owned = [partition for partitions in assignments.values() for partition in partitions]
            if len(owned) != len(set(owned)):
                differences.append((f"{key}:assignment:{label}", f"not disjoint: {assignments}"))
            if run.name == "java" or label not in java_labelled:
                continue
            java_owned = set().union(*java_labelled[label].values())
            covered = (len(set(owned)) == len(java_owned) if driver["own_assignors"]
                       else set(owned) == java_owned)
            if not covered:
                differences.append((f"{key}:assignment:{label}",
                                    f"the members own {sorted(owned)}, Java members own "
                                    f"{sorted(java_owned)}"))


def directives(folder):
    """Returns the `#!` directives of the scenario that run.sh copied into `folder`."""
    return [line[2:].split() for line in read_lines(os.path.join(folder, "scenario.txt"))
            if line.startswith("#!")]


def compare_scenario(scenario_folder, baseline_folder):
    """Returns the runs of a scenario, their differences, and why each run that has no Kafka run
    to compare with has none."""
    differences, unbased = [], []
    runs = {name: Run(os.path.join(scenario_folder, name)) for name in sorted(os.listdir(scenario_folder))
            if os.path.isdir(os.path.join(scenario_folder, name))}
    unknown = sorted(set(runs) - set(RUNS))
    if unknown:
        raise FormatError(f"runs that drivers.json does not name: {unknown}")
    records_by_group = ["group-records"] in directives(scenario_folder)
    groups = scenario_groups(scenario_folder)
    for run in runs.values():
        check_run(differences, run)
        if not driver_of(run.name)["ordered_events"]:
            check_callbacks(differences, run)

    java = runs.get("java")
    for run in runs.values():
        check_group(differences, run, java, groups, driver_of(run.name))
    for name, other in runs.items():
        driver = driver_of(name)
        if not java or RUNS[name]["mixed"] or driver["key_prefix"] is None:
            continue
        prefix = driver["key_prefix"]
        for member in java.members:
            compare_outcomes(differences, prefix, member, "java", java, name, other,
                             records_by_group, driver)
            compare_traces(differences, prefix, member, "java", java, name, other,
                           in_order=driver["ordered_requests"])
        if records_by_group or driver["own_assignors"]:
            compare_records(differences, f"{prefix}outcome:group", "java", java.events, name,
                            other.events, in_order=not driver["own_assignors"])

    if baseline_folder:
        for name in runs:
            driver = driver_of(name)
            if RUNS[name]["mixed"]:
                continue
            folder = os.path.join(baseline_folder, name)
            if not os.path.isdir(folder):
                unbased.append(f"{name}: the Kafka run has no folder {folder}")
                continue
            kafka = Run(folder)
            if kafka.failed:
                drivers = ", ".join(failed for failed, _ in kafka.failed)
                unbased.append(f"{name}: the Kafka run failed ({drivers}), see {folder}")
                continue
            # Both runs are of one client, so only the order of its events may differ.
            same_client = dict(driver, own_assignors=False)
            for member in kafka.members:
                compare_outcomes(differences, f"broker:{name}:", member, "kafka", kafka,
                                 "nisshi", runs[name], records_by_group, same_client)
                if driver["broker_traced"]:
                    compare_traces(differences, f"broker:{name}:", member, "kafka", kafka,
                                   "nisshi", runs[name], in_order=driver["ordered_requests"])
    return runs, differences, unbased


def findings_sections(findings_path):
    sections, section = {}, None
    for line in read_text(findings_path).splitlines():
        if line.startswith("## "):
            section = line[3:].strip()
        elif section:
            sections[section] = sections.get(section, "") + line + "\n"
    return sections


def check_citation(sections, citation):
    """Returns why `citation`, written `SECTION: ROW`, names no row of FINDINGS, or None."""
    cited_section, _, row = citation.strip().partition(":")
    row = row.strip()
    if not row or row not in sections.get(cited_section.strip(), ""):
        return f"FINDINGS.md has no row \"{row}\" in \"{cited_section.strip()}\""
    return None


def read_expected(path, sections):
    """Returns the lines of the expected-differences file, and the lines that are wrong."""
    expected, broken = [], []
    for number, line in enumerate(read_lines(path), 1):
        if not line.strip() or line.startswith("#"):
            continue
        patterns, _, citation = line.partition("|")
        fields = patterns.split()
        if len(fields) != 3 or ":" not in citation:
            broken.append(f"{path}:{number}: needs TARGET SCENARIO KEY | SECTION: ROW")
            continue
        if fields[2].startswith(NEVER_EXPECTED):
            broken.append(f"{path}:{number}: a key that starts with {NEVER_EXPECTED} can't be expected")
            continue
        problem = check_citation(sections, citation)
        if problem:
            broken.append(f"{path}:{number}: {problem}")
        expected.append({"target": fields[0], "scenario": fields[1], "key": fields[2],
                         "citation": citation.strip(), "used": False, "line": number})
    return expected, broken


def run_of_key(key):
    """Returns the run whose comparison makes a difference with `key`."""
    if key.startswith("broker:"):
        return key.split(":")[1]
    for name, run in RUNS.items():
        prefix = DRIVERS[run["driver"]]["key_prefix"]
        if not run["mixed"] and prefix and key.startswith(prefix):
            return name
    return "rust"


def main():
    arguments = sys.argv[1:]
    complete = "--complete" in arguments
    arguments = [argument for argument in arguments if argument != "--complete"]
    if len(arguments) not in (3, 4):
        sys.exit(__doc__)
    results, expected_path, findings_path = arguments[:3]
    baseline = arguments[3] if len(arguments) == 4 else None
    target = os.path.basename(os.path.normpath(results))
    sections = findings_sections(findings_path)
    expected, broken = read_expected(expected_path, sections)

    report, unexpected, unbased_runs, compared_runs = [], 0, 0, set()
    if target == "nisshi" and not baseline:
        report.append("no Kafka baseline: no run is compared with a run against Kafka")
    for scenario in sorted(os.listdir(results)):
        folder = os.path.join(results, scenario)
        if not os.path.isdir(folder):
            continue
        skipped = os.path.join(folder, "skipped")
        if os.path.exists(skipped):
            citation = read_text(skipped).strip()
            report.append(f"== {scenario}: skipped: {citation}")
            problem = check_citation(sections, citation)
            if problem:
                broken.append(f"{scenario}: the skip cites a row that is wrong: {problem}")
            continue
        try:
            runs, differences, unbased = compare_scenario(
                folder, os.path.join(baseline, scenario) if baseline else None)
        except (FormatError, KeyError, TypeError) as error:
            broken.append(f"{scenario}: a recording or an output lacks a field: {error!r}")
            continue
        report.append(f"== {scenario}: {len(differences)} differences")
        compared_runs.update(runs)
        for run in runs.values():
            report.append(f"   run {run.name}: {run.folder}")
        # run.sh writes RUN.skipped for a run that a `#! skip-run RUN | SECTION: ROW` skips.
        for name in sorted(os.listdir(folder)):
            if name.endswith(".skipped"):
                citation = read_text(os.path.join(folder, name)).strip()
                report.append(f"   run {name[:-len('.skipped')]}: skipped: {citation}")
                problem = check_citation(sections, citation)
                if problem:
                    broken.append(f"{scenario}: the skip of {name} cites a row that is wrong: {problem}")
        unbased_runs += len(unbased)
        for reason in unbased:
            report.append(f"  no Kafka baseline for {reason}")
        for key, detail in differences:
            match = None
            if not key.startswith(NEVER_EXPECTED):
                match = next((entry for entry in expected
                              if fnmatch.fnmatchcase(target, entry["target"])
                              and fnmatch.fnmatchcase(scenario, entry["scenario"])
                              and fnmatch.fnmatchcase(key, entry["key"])), None)
            if match:
                match["used"] = True
                report.append(f"  expected   {key}  [{match['citation']}]\n    {detail}")
            else:
                unexpected += 1
                report.append(f"  UNEXPECTED {key}\n    {detail}")

    for entry in expected:
        if entry["used"] or not fnmatch.fnmatchcase(target, entry["target"]):
            continue
        # Without a baseline no `broker:` difference can occur, and without the run that a key
        # names none of its, so their lines are not stale.
        if not baseline and entry["key"].startswith("broker:"):
            continue
        if run_of_key(entry["key"]) not in compared_runs:
            continue
        note = (f"expected-diffs.txt:{entry['line']} matched no difference "
                f"({entry['scenario']} {entry['key']})")
        if complete:
            broken.append(note)
        else:
            report.append(f"note: {note}")
    report += broken
    last = f"{target}: {unexpected} unexpected differences, {len(broken)} other problems"
    if target == "nisshi":
        last += (f", {unbased_runs} runs without a Kafka baseline" if baseline
                 else ", no Kafka baseline")
    report.append(last)
    print("\n".join(report))
    with open(os.path.join(results, "report.txt"), "w", encoding="utf-8") as file:
        file.write("\n".join(report) + "\n")
    sys.exit(1 if unexpected or broken else 0)


if __name__ == "__main__":
    main()
