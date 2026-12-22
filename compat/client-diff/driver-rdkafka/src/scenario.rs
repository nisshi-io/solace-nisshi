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

//! Runs the consumers of a client-diff scenario with rust-rdkafka 0.38's `BaseConsumer`, and
//! prints what each one sees as JSON lines, as `compat/client-diff/driver/ScenarioDriver.java`
//! does with Kafka's Java consumer.
//!
//! The source names the crate `rdkafka`, and builds twice: against rust-rdkafka with its
//! bundled librdkafka (`compat/client-diff/driver-rdkafka/`), and against `nisshi-rdkafka`
//! (its example `rdkafka_scenario`), which names itself `rdkafka` with `extern crate`.
//!
//! Usage: `DRIVER SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...`
//!
//! `compat/client-diff/README.md` describes the scenario format and the output.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env, fmt, fs,
    io::{self, Write as _},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{Arc, Mutex, PoisonError},
    thread,
    time::{Duration, Instant},
};

use rdkafka::{
    ClientConfig, ClientContext, Message as _, Offset, TopicPartitionList,
    config::RDKafkaLogLevel,
    consumer::{BaseConsumer, CommitMode, Consumer as _, ConsumerContext, Rebalance},
    error::{KafkaError, RDKafkaErrorCode},
    message::{BorrowedMessage, Headers as _},
};
use serde_json::{Value, json};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const BARRIER_TIMEOUT: Duration = Duration::from_secs(120);

/// How long the driver polls for the callback of an asynchronous commit. A callback comes within
/// milliseconds when it comes, and rust-rdkafka 0.38 never calls it over librdkafka, so a longer
/// wait would only make that run slower.
const ASYNC_COMMIT_TIMEOUT: Duration = Duration::from_secs(5);

/// The configuration keys that the driver sets and a scenario may not: another
/// `bootstrap.servers`, or `metadata.broker.list`, which librdkafka takes as its alias, would
/// bypass the recording proxy, and another `client.id` would hide the consumer's requests from
/// the comparison.
const RESERVED_CONFIGS: [&str; 3] = ["bootstrap.servers", "metadata.broker.list", "client.id"];

/// How often librdkafka reports its statistics, in milliseconds. A poll for `positioned` reads each
/// partition's fetch state from them, so it holds at most this long after librdkafka has the
/// partition's fetch offset.
const STATISTICS_INTERVAL_MS: &str = "100";

/// The configuration keys whose values get the run's suffix, so that each run has its own group.
const SUFFIXED_CONFIGS: [&str; 3] = ["group.id", "group.instance.id", "transactional.id"];

/// A partition of a scenario's topic, with the run's suffix on the topic's name.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Partition {
    topic: String,
    index: i32,
}

/// The library under the `rdkafka` name of this build.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[allow(dead_code, reason = "each build constructs one variant")]
pub(crate) enum Library {
    /// rust-rdkafka over librdkafka, which takes librdkafka's configuration keys and values.
    Librdkafka,
    /// `nisshi-rdkafka`, which takes Kafka's Java keys and values, as the scenarios write them.
    NisshiRdkafka,
}

/// Why a step did not run: an error of the consumer, which the driver prints and the scenario
/// goes on after, or a scenario that can't go on.
#[derive(Debug)]
enum StepError {
    Kafka(KafkaError),
    Scenario(String),
}

impl From<KafkaError> for StepError {
    fn from(error: KafkaError) -> Self {
        Self::Kafka(error)
    }
}

impl fmt::Display for StepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Kafka(error) => write!(f, "{error}"),
            Self::Scenario(reason) => f.write_str(reason),
        }
    }
}

type StepResult<T = ()> = Result<T, StepError>;

/// Fails unless `name`, the name of an actor or a barrier, holds only lowercase ASCII letters,
/// digits, `-` and `_`. A barrier file is named `BARRIER.ACTOR`, so such a name keeps the file
/// in the barrier folder and names one pair, also on a volume that ignores case, where `M1`
/// and `m1` would name one file.
fn check_name(kind: &str, name: &str, line: &str) -> StepResult {
    if name.is_empty()
        || !name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
        })
    {
        return Err(scenario_error(format!(
            "the {kind} name {name:?} may hold only lowercase ASCII letters, digits, - and _: \
             {line}"
        )));
    }
    Ok(())
}

/// Returns the argument at `index` of `step`, or an error that names the step.
fn argument(step: &[String], index: usize) -> StepResult<&str> {
    step.get(index)
        .map(String::as_str)
        .ok_or_else(|| scenario_error(format!("{step:?} needs argument {index}")))
}

fn scenario_error(reason: impl Into<String>) -> StepError {
    StepError::Scenario(reason.into())
}

/// An actor of the scenario: a consumer or a producer, its configuration and its steps.
#[derive(Clone, Debug)]
struct Actor {
    kind: String,
    name: String,
    config: Vec<(String, String)>,
    steps: Vec<Vec<String>>,
}

impl Actor {
    /// Returns whether the rebalance listener commits before the consumer gives up partitions,
    /// so that their next owner starts after the records that this member read.
    fn commits_on_revoke(&self) -> bool {
        self.config
            .iter()
            .any(|(key, value)| key == "driver.commit-on-revoke" && value == "true")
    }
}

/// The scenario, and the settings of this run that every actor shares.
#[derive(Debug)]
struct Run {
    library: Library,
    bootstrap: String,
    suffix: String,
    barriers: PathBuf,
    actors: BTreeMap<String, Actor>,
    barrier_parties: HashMap<String, Vec<String>>,
}

impl Run {
    fn parse(
        library: Library,
        scenario: &str,
        bootstrap: String,
        suffix: String,
        barriers: PathBuf,
    ) -> StepResult<Self> {
        let mut actors = BTreeMap::new();
        let mut barrier_parties: HashMap<String, Vec<String>> = HashMap::new();

        for line in scenario.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let words = line
                .split_whitespace()
                .map(String::from)
                .collect::<Vec<_>>();
            let [first, second, rest @ ..] = words.as_slice() else {
                return Err(scenario_error(format!(
                    "a line needs an actor and a step: {line}"
                )));
            };

            if first == "consumer" || first == "producer" {
                check_name("actor", second, line)?;
                let config = rest
                    .iter()
                    .map(|setting| {
                        let (key, value) = setting
                            .split_once('=')
                            .ok_or_else(|| scenario_error(format!("not key=value: {setting}")))?;
                        if RESERVED_CONFIGS.contains(&key) {
                            return Err(scenario_error(format!("the driver sets {key}: {line}")));
                        }
                        Ok((key.to_owned(), value.to_owned()))
                    })
                    .collect::<StepResult<Vec<_>>>()?;
                _ = actors.insert(
                    second.clone(),
                    Actor {
                        kind: first.clone(),
                        name: second.clone(),
                        config,
                        steps: Vec::new(),
                    },
                );
                continue;
            }

            let actor = actors
                .get_mut(first)
                .ok_or_else(|| scenario_error(format!("step for an undeclared actor: {line}")))?;
            if second == "barrier" {
                let name = rest.first().map(String::as_str).unwrap_or_default();
                check_name("barrier", name, line)?;
                barrier_parties
                    .entry(name.to_owned())
                    .or_default()
                    .push(first.clone());
            }
            actor.steps.push(words[1..].to_vec());
        }

        Ok(Self {
            library,
            bootstrap,
            suffix,
            barriers,
            actors,
            barrier_parties,
        })
    }

    fn topic(&self, name: &str) -> String {
        format!("{name}-{}", self.suffix)
    }

    fn logical_topic<'a>(&self, topic: &'a str) -> &'a str {
        topic
            .strip_suffix(&format!("-{}", self.suffix))
            .unwrap_or(topic)
    }

    fn partition_name(&self, topic: &str, partition: i32) -> String {
        format!("{}-{partition}", self.logical_topic(topic))
    }

    fn partition_names(&self, partitions: &TopicPartitionList) -> Value {
        json!(
            partitions
                .elements()
                .iter()
                .map(|element| self.partition_name(element.topic(), element.partition()))
                .collect::<BTreeSet<_>>()
        )
    }

    /// Returns the topic and index of the partition `name`, written `topic:index`.
    fn partition(&self, name: &str) -> StepResult<Partition> {
        let (topic, index) = name
            .rsplit_once(':')
            .ok_or_else(|| scenario_error(format!("not topic:partition: {name}")))?;
        let index = index
            .parse()
            .map_err(|_| scenario_error(format!("not a partition index: {name}")))?;
        Ok(Partition {
            topic: self.topic(topic),
            index,
        })
    }

    fn partitions(&self, names: &str) -> StepResult<Vec<Partition>> {
        names.split(',').map(|name| self.partition(name)).collect()
    }

    fn partition_list(&self, names: &str) -> StepResult<TopicPartitionList> {
        let mut list = TopicPartitionList::new();
        for Partition { topic, index } in self.partitions(names)? {
            _ = list.add_partition(&topic, index);
        }
        Ok(list)
    }

    /// Returns the client configuration of `actor`, without the driver's own `driver.` options,
    /// in the keys and values of this build's library.
    fn consumer_config(&self, actor: &Actor) -> StepResult<ClientConfig> {
        let mut config = ClientConfig::new();
        _ = config
            .set("bootstrap.servers", &self.bootstrap)
            .set("client.id", &actor.name);
        for (key, value) in &actor.config {
            if key.starts_with("driver.") {
                continue;
            }
            let value = if SUFFIXED_CONFIGS.contains(&key.as_str()) {
                format!("{value}-{}", self.suffix)
            } else if self.library == Library::Librdkafka {
                librdkafka_value(key, value)?
            } else {
                value.clone()
            };
            _ = config.set(key, value);
        }
        if self.library == Library::Librdkafka {
            _ = config.set("statistics.interval.ms", STATISTICS_INTERVAL_MS);
        }
        Ok(config)
    }

    /// Tells every actor, in this process and in the other drivers, that an actor failed.
    fn mark_failed(&self) {
        if let Err(error) = fs::create_dir_all(&self.barriers)
            .and_then(|()| fs::File::create(self.barriers.join("failed")).map(drop))
        {
            eprintln!("rdkafka_scenario: marking the failure: {error}");
        }
    }

    /// Returns whether an actor of this run failed.
    fn failed(&self) -> bool {
        Path::exists(&self.barriers.join("failed"))
    }

    /// Marks that `actor` reached the barrier `name`.
    fn reach_barrier(&self, actor: &str, name: &str) -> StepResult {
        fs::create_dir_all(&self.barriers)
            .and_then(|()| fs::File::create(self.barriers.join(format!("{name}.{actor}"))))
            .map(drop)
            .map_err(|error| scenario_error(format!("barrier {name}: {error}")))
    }

    /// Returns whether every actor with a step `barrier NAME` reached it.
    fn barrier_passed(&self, name: &str) -> bool {
        self.barrier_parties
            .get(name)
            .into_iter()
            .flatten()
            .all(|party| Path::exists(&self.barriers.join(format!("{name}.{party}"))))
    }
}

/// Returns the librdkafka value of the Java consumer setting `key=value`. The two clients name
/// the scenarios' keys alike, and differ in the values of two of them. A key that only Java has
/// goes to librdkafka unchanged, which refuses it.
fn librdkafka_value(key: &str, value: &str) -> StepResult<String> {
    match key {
        // librdkafka calls Java's `none` `error`: a partition without a committed offset fails
        // the poll.
        "auto.offset.reset" if value == "none" => Ok("error".to_owned()),
        // Java takes class names, and librdkafka the assignors' protocol names.
        "partition.assignment.strategy" => value
            .split(',')
            .map(|class| match class.rsplit('.').next().unwrap_or(class) {
                "RangeAssignor" => Ok("range"),
                "RoundRobinAssignor" => Ok("roundrobin"),
                "CooperativeStickyAssignor" => Ok("cooperative-sticky"),
                other => Err(scenario_error(format!(
                    "librdkafka has no assignor for {other}"
                ))),
            })
            .collect::<StepResult<Vec<_>>>()
            .map(|names| names.join(",")),
        _ => Ok(value.to_owned()),
    }
}

/// Prints one event of `member` as a JSON line.
fn emit(member: &str, event: &str, fields: Value) {
    let mut line = json!({ "member": member, "event": event });
    if let (Some(line), Value::Object(fields)) = (line.as_object_mut(), fields) {
        line.extend(fields);
    }
    let mut stdout = io::stdout().lock();
    _ = writeln!(stdout, "{line}");
    _ = stdout.flush();
}

/// Returns the simple name of the Java exception that Kafka's consumer throws where rdkafka
/// returns `error`, so that the drivers print the same name, or `None` for an error that has no
/// such exception.
fn java_exception_name(error: &KafkaError) -> Option<&'static str> {
    Some(match error.rdkafka_error_code()? {
        RDKafkaErrorCode::AutoOffsetReset => "NoOffsetForPartitionException",
        RDKafkaErrorCode::OffsetOutOfRange => "OffsetOutOfRangeException",
        // librdkafka refuses to commit the partitions of a member that lost them, where Kafka
        // refuses a commit of a member without a generation.
        RDKafkaErrorCode::IllegalGeneration
        | RDKafkaErrorCode::UnknownMemberId
        | RDKafkaErrorCode::AssignmentLost => "CommitFailedException",
        RDKafkaErrorCode::RebalanceInProgress => "RebalanceInProgressException",
        RDKafkaErrorCode::FencedInstanceId => "FencedInstanceIdException",
        RDKafkaErrorCode::OperationTimedOut => "TimeoutException",
        RDKafkaErrorCode::TopicAuthorizationFailed => "TopicAuthorizationException",
        RDKafkaErrorCode::UnknownTopicOrPartition => "UnknownTopicOrPartitionException",
        RDKafkaErrorCode::State => "IllegalStateException",
        RDKafkaErrorCode::InvalidArgument => "IllegalArgumentException",
        RDKafkaErrorCode::UnknownGroup => "InvalidGroupIdException",
        RDKafkaErrorCode::OffsetMetadataTooLarge => "OffsetMetadataTooLarge",
        _ => return None,
    })
}

/// Returns the name that the driver prints for `error`: the Java exception's, or rdkafka's
/// error code for an error that has no Java exception. One error has neither: librdkafka
/// refuses a seek of a partition that it has not started to fetch with an error that
/// rust-rdkafka gives only as text, which the driver renames to `IllegalStateException`,
/// because Kafka's consumer throws that for a seek of a partition that is not assigned or has
/// no position.
fn java_exception(error: &KafkaError) -> String {
    match (java_exception_name(error), error.rdkafka_error_code()) {
        (Some(name), _) => name.to_owned(),
        (None, Some(code)) => format!("RDKafkaErrorCode::{code:?}"),
        (None, None) if is_seek_in_wrong_state(error) => "IllegalStateException".to_owned(),
        (None, None) => format!("KafkaError: {error}"),
    }
}

/// Returns whether `error` is a seek of a partition that librdkafka has not started to fetch,
/// which Kafka's consumer refuses with `IllegalStateException`. rust-rdkafka's `seek` gives
/// only librdkafka's text for the error code, not the code itself.
fn is_seek_in_wrong_state(error: &KafkaError) -> bool {
    // The code's `Display` is its name and, in brackets, librdkafka's text for it.
    matches!(error, KafkaError::Seek(message)
        if RDKafkaErrorCode::State.to_string() == format!("{:?} ({message})", RDKafkaErrorCode::State))
}

/// Returns whether a Java consumer would raise `error` from its poll. librdkafka also returns
/// errors from a poll that it recovers from by itself, such as a broker connection that
/// dropped, and documents them as informational; the driver prints those as `poll-error`.
fn raised_by_java_poll(error: &KafkaError) -> bool {
    // Only a commit returns these, and a Java poll never throws their exceptions.
    let commit_error = matches!(
        error.rdkafka_error_code(),
        Some(RDKafkaErrorCode::AssignmentLost | RDKafkaErrorCode::OffsetMetadataTooLarge)
    );
    matches!(error, KafkaError::MessageConsumptionFatal(_))
        || (java_exception_name(error).is_some() && !commit_error)
}

/// Returns the metadata of `commit-sync P=OFFSET[,...] [metadata=TEXT|metadata-bytes=N]`: TEXT,
/// N bytes of `m`, or none, which Kafka's consumer sends as an empty string and this driver
/// leaves unset, as an application that sets no metadata does.
fn commit_metadata(step: &[String]) -> StepResult<Option<String>> {
    let Some(option) = step.get(2) else {
        return Ok(None);
    };
    if let Some(text) = option.strip_prefix("metadata=") {
        return Ok(Some(text.to_owned()));
    }
    if let Some(bytes) = option.strip_prefix("metadata-bytes=") {
        let bytes = bytes
            .parse()
            .map_err(|_| scenario_error(format!("not a number of bytes: {option}")))?;
        return Ok(Some("m".repeat(bytes)));
    }
    Err(scenario_error(format!(
        "unknown commit-sync option {option}"
    )))
}

/// Returns the offset that rdkafka reports, as a number, or its name for an offset without one,
/// such as `Invalid` for a position that the consumer does not know.
fn offset_value(offset: Offset) -> Value {
    match offset {
        Offset::Offset(offset) => json!(offset),
        other => json!(format!("{other:?}")),
    }
}

/// The member's rebalance listener and commit callback: prints each callback, and keeps the
/// outcome of the last asynchronous commit.
struct ScenarioContext {
    run: Arc<Run>,
    member: String,
    commit_on_revoke: bool,
    /// The outcome of the asynchronous commit that the driver waits for: `None` until its
    /// callback runs, then the error, if any.
    async_commit: Mutex<Option<Option<String>>>,
    /// The step that the member runs, which each callback prints as `during`, so that a
    /// comparison can check that a callback ran inside a call that polls.
    step: Mutex<String>,
    /// The fetch state of each partition, keyed by topic and index, from librdkafka's last
    /// statistics. A rebalance empties it. Always empty over `nisshi-rdkafka`.
    fetch_states: Mutex<HashMap<(String, i32), String>>,
}

impl ScenarioContext {
    /// Prints a callback's event, with the step that it ran during.
    fn emit_callback(&self, event: &str, mut fields: Value) {
        if let Value::Object(fields) = &mut fields {
            let step = self
                .step
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            _ = fields.insert("during".to_owned(), json!(step));
        }
        emit(&self.member, event, fields);
    }

    fn set_step(&self, step: &str) {
        step.clone_into(&mut self.step.lock().unwrap_or_else(PoisonError::into_inner));
    }

    /// Replaces the fetch state of each partition with `states`.
    fn set_fetch_states(&self, states: impl IntoIterator<Item = ((String, i32), String)>) {
        *self
            .fetch_states
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = states.into_iter().collect();
    }

    /// Returns whether librdkafka's statistics report `partition` as fetching: librdkafka then
    /// has the offset that it fetches from.
    fn fetching(&self, partition: &Partition) -> bool {
        self.fetch_states
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&(partition.topic.clone(), partition.index))
            .is_some_and(|state| state == "active")
    }

    fn take_async_commit(&self) -> Option<Option<String>> {
        self.async_commit
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

impl ClientContext for ScenarioContext {
    fn log(&self, level: RDKafkaLogLevel, fac: &str, log_message: &str) {
        eprintln!("{}: {level:?} {fac}: {log_message}", self.member);
    }

    fn error(&self, error: KafkaError, reason: &str) {
        eprintln!("{}: error {error:?}: {reason}", self.member);
    }

    librdkafka_client_context!();
}

impl ConsumerContext for ScenarioContext {
    fn pre_rebalance(&self, base_consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        self.set_fetch_states([]);
        match rebalance {
            Rebalance::Revoke(partitions) if base_consumer.assignment_lost() => self.emit_callback(
                "lost",
                json!({ "partitions": self.run.partition_names(partitions) }),
            ),
            Rebalance::Revoke(partitions) => {
                self.emit_callback(
                    "revoked",
                    json!({ "partitions": self.run.partition_names(partitions) }),
                );
                if self.commit_on_revoke {
                    let outcome = base_consumer.commit_consumer_state(CommitMode::Sync);
                    self.emit_callback(
                        "commit",
                        json!({
                            "mode": "on-revoke",
                            "error": outcome.err().map(|error| java_exception(&error)),
                        }),
                    );
                }
            }
            Rebalance::Assign(_) => {}
            Rebalance::Error(error) => emit(
                &self.member,
                "error",
                json!({ "step": "rebalance", "error": java_exception(error) }),
            ),
        }
    }

    // Kafka calls `onPartitionsAssigned` after the consumer owns the partitions, and librdkafka
    // assigns them between `pre_rebalance` and `post_rebalance`.
    fn post_rebalance(&self, _base_consumer: &BaseConsumer<Self>, rebalance: &Rebalance<'_>) {
        if let Rebalance::Assign(partitions) = rebalance {
            self.emit_callback(
                "assigned",
                json!({ "partitions": self.run.partition_names(partitions) }),
            );
        }
    }

    fn commit_callback(
        &self,
        result: rdkafka::error::KafkaResult<()>,
        offsets: &TopicPartitionList,
    ) {
        // The log shows which commits reach the callback: auto-commits do over librdkafka.
        eprintln!(
            "{}: commit callback: {result:?}, {} partitions",
            self.member,
            offsets.count()
        );
        let mut outcome = self
            .async_commit
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *outcome = Some(result.err().map(|error| java_exception(&error)));
    }
}

/// A consumer of the scenario, with the records that it received since its last start.
struct ConsumerActor {
    run: Arc<Run>,
    actor: Actor,
    consumer: Option<BaseConsumer<ScenarioContext>>,
    received: u64,
}

impl ConsumerActor {
    fn emit(&self, event: &str, fields: Value) {
        emit(&self.actor.name, event, fields);
    }

    fn run(mut self) -> StepResult {
        for step in self.actor.steps.clone() {
            match self.step(&step) {
                Ok(()) => {}
                Err(StepError::Kafka(error)) => self.emit(
                    "error",
                    json!({ "step": step[0], "error": java_exception(&error) }),
                ),
                Err(error) => return Err(error),
            }
        }

        if let Some(consumer) = self.consumer.take() {
            consumer.context().set_step("close");
            drop(consumer);
            self.emit("closed", json!({}));
        }
        Ok(())
    }

    fn consumer(&self) -> StepResult<&BaseConsumer<ScenarioContext>> {
        self.consumer
            .as_ref()
            .ok_or_else(|| scenario_error(format!("{}: a step before start", self.actor.name)))
    }

    fn step(&mut self, step: &[String]) -> StepResult {
        if let (Some(consumer), Some(name)) = (&self.consumer, step.first()) {
            consumer.context().set_step(name);
        }
        match argument(step, 0)? {
            "start" => {
                let context = ScenarioContext {
                    run: Arc::clone(&self.run),
                    member: self.actor.name.clone(),
                    commit_on_revoke: self.actor.commits_on_revoke(),
                    async_commit: Mutex::new(None),
                    step: Mutex::new("start".to_owned()),
                    fetch_states: Mutex::new(HashMap::new()),
                };
                self.consumer = Some(
                    self.run
                        .consumer_config(&self.actor)?
                        .create_with_context(context)?,
                );
                self.received = 0;
                self.emit("started", json!({}));
            }
            "subscribe" => {
                let topics = argument(step, 1)?
                    .split(',')
                    .map(|topic| self.run.topic(topic))
                    .collect::<Vec<_>>();
                self.consumer()?
                    .subscribe(&topics.iter().map(String::as_str).collect::<Vec<_>>())?;
            }
            "assign" => self
                .consumer()?
                .assign(&self.run.partition_list(argument(step, 1)?)?)?,
            "unsubscribe" => self.consumer()?.unsubscribe(),
            "poll" => self.poll(step)?,
            "received" => self.received(argument(step, 1)?)?,
            "commit-sync" => {
                match step.get(1) {
                    Some(offsets) => {
                        let metadata = commit_metadata(step)?;
                        let mut list = TopicPartitionList::new();
                        for entry in offsets.split(',') {
                            let (partition, offset) = entry.split_once('=').ok_or_else(|| {
                                scenario_error(format!("not partition=offset: {entry}"))
                            })?;
                            let Partition { topic, index } = self.run.partition(partition)?;
                            let offset = offset
                                .parse()
                                .map_err(|_| scenario_error(format!("not an offset: {entry}")))?;
                            let mut element = list.add_partition(&topic, index);
                            element.set_offset(Offset::Offset(offset))?;
                            if let Some(metadata) = &metadata {
                                element.set_metadata(metadata);
                            }
                        }
                        self.consumer()?.commit(&list, CommitMode::Sync)?;
                    }
                    None => self.consumer()?.commit_consumer_state(CommitMode::Sync)?,
                }
                self.emit("commit", json!({ "mode": "sync", "error": null }));
            }
            "commit-async" => self.commit_async()?,
            "position" => {
                let Partition { topic, index } = self.run.partition(argument(step, 1)?)?;
                let positions = self.consumer()?.position()?;
                let offset = positions
                    .find_partition(&topic, index)
                    .map_or(Value::Null, |element| offset_value(element.offset()));
                self.emit(
                    "position",
                    json!({ "partition": self.run.partition_name(&topic, index), "offset": offset }),
                );
            }
            "committed" => {
                let partitions = self.run.partition_list(argument(step, 1)?)?;
                let committed = self
                    .consumer()?
                    .committed_offsets(partitions.clone(), DEFAULT_TIMEOUT)?;
                let mut offsets = BTreeMap::new();
                let mut metadata = BTreeMap::new();
                for element in partitions.elements() {
                    let name = self
                        .run
                        .partition_name(element.topic(), element.partition());
                    // A partition without a committed offset has no metadata either.
                    let committed = committed
                        .find_partition(element.topic(), element.partition())
                        .and_then(|element| {
                            let offset = element.offset().to_raw().filter(|offset| *offset >= 0)?;
                            Some((offset, element.metadata().to_owned()))
                        });
                    _ = offsets.insert(name.clone(), committed.as_ref().map(|(offset, _)| *offset));
                    _ = metadata.insert(name, committed.map(|(_, metadata)| metadata));
                }
                self.emit(
                    "committed",
                    json!({ "offsets": offsets, "metadata": metadata }),
                );
            }
            "seek" => {
                let Partition { topic, index } = self.run.partition(argument(step, 1)?)?;
                let offset = argument(step, 2)?
                    .parse()
                    .map_err(|_| scenario_error(format!("not an offset: {step:?}")))?;
                self.consumer()?
                    .seek(&topic, index, Offset::Offset(offset), DEFAULT_TIMEOUT)?;
            }
            "seek-beginning" => self.seek_all(argument(step, 1)?, Offset::Beginning)?,
            "seek-end" => self.seek_all(argument(step, 1)?, Offset::End)?,
            "pause" => self
                .consumer()?
                .pause(&self.run.partition_list(argument(step, 1)?)?)?,
            "resume" => self
                .consumer()?
                .resume(&self.run.partition_list(argument(step, 1)?)?)?,
            // rust-rdkafka and librdkafka have no call that asks for a rebalance.
            "enforce-rebalance" => {
                _ = self.consumer()?;
                self.emit(
                    "error",
                    json!({ "step": "enforce-rebalance", "error": "Unsupported" }),
                );
            }
            "assignment" => {
                let assignment = self.consumer()?.assignment()?;
                self.emit(
                    "assignment",
                    json!({
                        "label": step.get(1),
                        "partitions": self.run.partition_names(&assignment),
                    }),
                );
            }
            // Dropping the consumer closes it, and runs the rebalance listener.
            "close" => {
                drop(self.consumer.take());
                self.emit("closed", json!({}));
            }
            "barrier" => self.barrier(
                argument(step, 1)?,
                step.get(2).is_some_and(|word| word == "poll"),
            )?,
            "sleep" => thread::sleep(Duration::from_millis(
                argument(step, 1)?
                    .parse()
                    .map_err(|_| scenario_error(format!("not milliseconds: {step:?}")))?,
            )),
            unknown => {
                return Err(scenario_error(format!(
                    "unknown consumer step {unknown} in {step:?}"
                )));
            }
        }
        Ok(())
    }

    /// Fails unless the consumer received exactly `expected` records since `start`.
    fn received(&self, expected: &str) -> StepResult {
        let expected = expected
            .parse::<u64>()
            .map_err(|_| scenario_error(format!("not a number: {expected}")))?;
        if self.received != expected {
            return Err(scenario_error(format!(
                "{}: received {} records, not {expected}",
                self.actor.name, self.received
            )));
        }
        Ok(())
    }

    fn seek_all(&self, names: &str, offset: Offset) -> StepResult {
        for Partition { topic, index } in self.run.partitions(names)? {
            self.consumer()?
                .seek(&topic, index, offset, DEFAULT_TIMEOUT)?;
        }
        Ok(())
    }

    /// Commits the consumer's state without waiting, then polls until the commit's callback
    /// runs, which rdkafka calls only inside a later poll.
    fn commit_async(&mut self) -> StepResult {
        let consumer = self.consumer()?;
        _ = consumer.context().take_async_commit();
        let error = match consumer.commit_consumer_state(CommitMode::Async) {
            Err(error) => Some(java_exception(&error)),
            Ok(()) => {
                let deadline = Instant::now() + ASYNC_COMMIT_TIMEOUT;
                let mut polls = 0_u32;
                loop {
                    if let Some(outcome) = self.consumer()?.context().take_async_commit() {
                        break outcome;
                    }
                    if Instant::now() >= deadline {
                        eprintln!(
                            "{}: no commit callback after {polls} polls in {ASYNC_COMMIT_TIMEOUT:?}",
                            self.actor.name
                        );
                        break Some("TimeoutException".to_owned());
                    }
                    self.poll_once(Duration::from_millis(50))?;
                    polls += 1;
                }
            }
        };
        self.emit("commit", json!({ "mode": "async", "error": error }));
        Ok(())
    }

    /// Waits until every actor with this barrier reached it. A member that polls while it waits
    /// rejoins when another member joins or leaves, so the rebalance of the other member ends.
    fn barrier(&mut self, name: &str, polling: bool) -> StepResult {
        self.run.reach_barrier(&self.actor.name, name)?;
        let deadline = Instant::now() + BARRIER_TIMEOUT;
        while !self.run.barrier_passed(name) {
            if self.run.failed() {
                return Err(scenario_error(format!(
                    "{}: barrier {name}: another actor failed",
                    self.actor.name
                )));
            }
            if Instant::now() > deadline {
                return Err(scenario_error(format!(
                    "{}: barrier {name} timed out",
                    self.actor.name
                )));
            }
            if polling {
                self.poll_once(Duration::from_millis(100))?;
            } else {
                thread::sleep(Duration::from_millis(20));
            }
        }
        Ok(())
    }

    /// Polls until the condition of `poll records=N|assigned=N|ms=N|positioned=P,... [timeout=MS]`
    /// holds: N records received since start, N partitions assigned, N milliseconds passed, or the
    /// position of each partition P known. Over librdkafka, whose `position` knows a position
    /// only after it returned a message of the partition, `positioned` holds once librdkafka's
    /// statistics report each P as fetching.
    fn poll(&mut self, step: &[String]) -> StepResult {
        let until = argument(step, 1)?;
        let (condition, target) = until
            .split_once('=')
            .ok_or_else(|| scenario_error(format!("not condition=N: {until}")))?;
        let positioned = (condition == "positioned")
            .then(|| self.run.partitions(target))
            .transpose()?;
        let target = if positioned.is_some() {
            0
        } else {
            target
                .parse::<u64>()
                .map_err(|_| scenario_error(format!("not a number: {until}")))?
        };
        let mut timeout = if condition == "ms" {
            Duration::from_millis(target)
        } else {
            DEFAULT_TIMEOUT
        };
        if let Some(milliseconds) = step.get(2).and_then(|word| word.strip_prefix("timeout=")) {
            timeout = Duration::from_millis(
                milliseconds
                    .parse()
                    .map_err(|_| scenario_error(format!("not milliseconds: {milliseconds}")))?,
            );
        }

        let deadline = Instant::now() + timeout;
        let met = loop {
            let met = match condition {
                "records" => self.received >= target,
                "assigned" => {
                    u64::try_from(self.consumer()?.assignment()?.count()).ok() == Some(target)
                }
                "ms" => false,
                "positioned" => self.positioned(positioned.as_deref().unwrap_or_default())?,
                unknown => return Err(scenario_error(format!("unknown poll condition {unknown}"))),
            };
            let now = Instant::now();
            if met || now >= deadline {
                break met;
            }
            self.poll_once((deadline - now).min(Duration::from_millis(100)))?;
        };

        self.emit(
            "poll",
            json!({ "until": until, "met": condition == "ms" || met }),
        );
        if condition != "ms" && !met {
            return Err(scenario_error(format!(
                "{}: poll {until} did not hold",
                self.actor.name
            )));
        }
        Ok(())
    }

    /// Returns whether the consumer knows the position of each of `partitions`. librdkafka's
    /// `position` knows a position only after it returned a message of the partition, so over
    /// librdkafka the condition holds once its statistics report each partition's `fetch_state`
    /// as `active`: librdkafka then has the offset that it fetches from, after any lookup that
    /// `auto.offset.reset` makes.
    fn positioned(&self, partitions: &[Partition]) -> StepResult<bool> {
        let consumer = self.consumer()?;
        if self.run.library == Library::Librdkafka {
            let context = consumer.context();
            return Ok(partitions
                .iter()
                .all(|partition| context.fetching(partition)));
        }
        let positions = consumer.position()?;
        Ok(partitions.iter().all(|partition| {
            positions
                .find_partition(&partition.topic, partition.index)
                .is_some_and(|element| matches!(element.offset(), Offset::Offset(_)))
        }))
    }

    /// Polls once, for at most `timeout`. An rdkafka poll returns at most one message.
    fn poll_once(&mut self, timeout: Duration) -> StepResult {
        let record = match self.consumer()?.poll(timeout) {
            None => return Ok(()),
            Some(Ok(message)) => self.record(&message),
            Some(Err(error)) if raised_by_java_poll(&error) => return Err(error.into()),
            // An error that the client recovers from by itself, which Kafka's poll does not
            // raise: the driver prints it and polls on.
            Some(Err(error)) => {
                self.emit("poll-error", json!({ "error": java_exception(&error) }));
                return Ok(());
            }
        };
        self.emit("record", record);
        self.received += 1;
        Ok(())
    }

    fn record(&self, message: &BorrowedMessage<'_>) -> Value {
        let text =
            |bytes: Option<&[u8]>| bytes.map(|bytes| String::from_utf8_lossy(bytes).into_owned());
        let headers = message.headers().map_or_else(Vec::new, |headers| {
            headers
                .iter()
                .map(|header| json!([header.key, text(header.value)]))
                .collect()
        });
        json!({
            "partition": self.run.partition_name(message.topic(), message.partition()),
            "offset": message.offset(),
            "key": text(message.key()),
            "value": text(message.payload()),
            "headers": headers,
        })
    }
}

/// Runs the members of the command line, each on a thread of its own, and fails when one of
/// them fails.
pub(crate) fn main(library: Library) -> ExitCode {
    let arguments = env::args().collect::<Vec<_>>();
    let [_, scenario, bootstrap, suffix, barriers, members @ ..] = arguments.as_slice() else {
        eprintln!("usage: rdkafka_scenario SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...");
        return ExitCode::from(2);
    };

    let run = fs::read_to_string(scenario)
        .map_err(|error| scenario_error(format!("reading {scenario}: {error}")))
        .and_then(|text| {
            Run::parse(
                library,
                &text,
                bootstrap.clone(),
                suffix.clone(),
                PathBuf::from(barriers),
            )
        });
    let run = match run {
        Ok(run) => Arc::new(run),
        Err(error) => {
            eprintln!("rdkafka_scenario: {error}");
            return ExitCode::FAILURE;
        }
    };

    let mut threads = Vec::new();
    for member in members {
        let Some(actor) = run.actors.get(member).cloned() else {
            eprintln!("rdkafka_scenario: no actor {member} in {scenario}");
            return ExitCode::FAILURE;
        };
        if actor.kind != "consumer" {
            eprintln!(
                "rdkafka_scenario: {member} is a {}: this driver runs only consumers",
                actor.kind
            );
            return ExitCode::FAILURE;
        }
        let actor = ConsumerActor {
            run: Arc::clone(&run),
            actor,
            consumer: None,
            received: 0,
        };
        let run = Arc::clone(&run);
        threads.push(thread::spawn(move || {
            // The other actors stop at their next barrier, instead of waiting for its timeout.
            let outcome = actor.run();
            if let Err(error) = &outcome {
                eprintln!("rdkafka_scenario: {error}");
                run.mark_failed();
            }
            outcome.is_ok()
        }));
    }

    let mut succeeded = true;
    for thread in threads {
        if !thread.join().unwrap_or(false) {
            run.mark_failed();
            succeeded = false;
        }
    }

    if succeeded {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    fn parse(scenario: &str) -> StepResult<Run> {
        Run::parse(
            Library::NisshiRdkafka,
            scenario,
            String::from("localhost:9092"),
            String::from("suffix"),
            PathBuf::from("barriers"),
        )
    }

    #[test]
    fn a_seek_in_the_wrong_state_is_an_illegal_state_exception() {
        let display = RDKafkaErrorCode::State.to_string();
        let text = display
            .strip_prefix("State (")
            .and_then(|text| text.strip_suffix(')'))
            .unwrap();
        assert_eq!(
            java_exception(&KafkaError::Seek(text.to_owned())),
            "IllegalStateException"
        );
        assert_eq!(
            java_exception(&KafkaError::Seek(
                "Local: Unrepresentable offset".to_owned()
            )),
            "KafkaError: Seek error: Local: Unrepresentable offset"
        );
    }

    #[test]
    fn lowercase_names_and_other_settings_are_accepted() {
        assert_matches!(
            parse("consumer m-1_a group.id=g\nm-1_a barrier ready-2_b\n"),
            Ok(_)
        );
    }

    #[test]
    fn a_scenario_that_sets_the_bootstrap_servers_is_refused() {
        for key in ["bootstrap.servers", "metadata.broker.list"] {
            assert_matches!(
                parse(&format!("consumer m1 {key}=localhost:9093\n")),
                Err(StepError::Scenario(_)),
                "{key}"
            );
        }
    }

    #[test]
    fn a_scenario_that_sets_the_client_id_is_refused() {
        assert_matches!(
            parse("consumer m1 client.id=m2\n"),
            Err(StepError::Scenario(_))
        );
    }

    #[test]
    fn an_uppercase_actor_name_is_refused() {
        assert_matches!(parse("consumer M1\n"), Err(StepError::Scenario(_)));
    }

    #[test]
    fn an_uppercase_barrier_name_is_refused() {
        assert_matches!(
            parse("consumer m1\nm1 barrier Ready\n"),
            Err(StepError::Scenario(_))
        );
    }
}
