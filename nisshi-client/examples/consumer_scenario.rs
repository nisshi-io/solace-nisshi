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

//! Runs the consumers of a client-diff scenario with [`Consumer`], and prints what each one sees
//! as JSON lines, as `compat/client-diff/driver/ScenarioDriver.java` does with Kafka's Java
//! consumer.
//!
//! Usage: `consumer_scenario SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...`
//!
//! `compat/client-diff/README.md` describes the scenario format and the output.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env, fs,
    io::{self, Write as _},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context as _, Result, anyhow, bail};
use async_trait::async_trait;
use nisshi_client::{
    Consumer, Error,
    consumer::{ConsumerRecord, OffsetAndMetadata, Partition, RebalanceListener},
};
use nisshi_sans_io::{ErrorCode, consumer::classic::ConsumerError};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
const BARRIER_TIMEOUT: Duration = Duration::from_secs(120);

/// The configuration keys whose values get the run's suffix, so that each run has its own group.
const SUFFIXED_CONFIGS: [&str; 3] = ["group.id", "group.instance.id", "transactional.id"];

/// The configuration keys that the driver sets for each consumer. A scenario that changed them
/// would bypass the recording proxy, or hide the consumer's requests from the comparison.
const RESERVED_CONFIGS: [&str; 2] = ["bootstrap.servers", "client.id"];

/// Fails unless `name`, the name of an actor or a barrier, holds only lowercase ASCII letters,
/// digits, `-` and `_`. A barrier file is named `BARRIER.ACTOR`, so such a name keeps the file
/// in the barrier folder and names one pair, also on a volume that ignores case, where `M1`
/// and `m1` would name one file.
fn check_name(kind: &str, name: &str, line: &str) -> Result<()> {
    if name.is_empty()
        || !name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-' || byte == b'_'
        })
    {
        bail!(
            "the {kind} name {name:?} may hold only lowercase ASCII letters, digits, - and _: \
             {line}"
        );
    }
    Ok(())
}

/// An actor of the scenario: a consumer or a producer, its configuration and its steps.
#[derive(Clone, Debug)]
struct Actor {
    kind: String,
    name: String,
    config: Vec<(String, String)>,
    steps: Vec<Vec<String>>,
}

/// The scenario, and the settings of this run that every actor shares.
#[derive(Debug)]
struct Run {
    bootstrap: String,
    suffix: String,
    barriers: PathBuf,
    actors: BTreeMap<String, Actor>,
    barrier_parties: HashMap<String, Vec<String>>,
}

impl Run {
    fn parse(scenario: &str, bootstrap: String, suffix: String, barriers: PathBuf) -> Result<Self> {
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
                bail!("a line needs an actor and a step: {line}");
            };

            if first == "consumer" || first == "producer" {
                check_name("actor", second, line)?;
                let config = rest
                    .iter()
                    .map(|setting| {
                        let (key, value) = setting
                            .split_once('=')
                            .ok_or_else(|| anyhow!("not key=value: {setting}"))?;
                        if RESERVED_CONFIGS.contains(&key) {
                            bail!("the driver sets {key}: {line}");
                        }
                        Ok((key.to_owned(), value.to_owned()))
                    })
                    .collect::<Result<Vec<_>>>()?;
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
                .ok_or_else(|| anyhow!("step for an undeclared actor: {line}"))?;
            let step = words[1..].to_vec();
            if second == "barrier" {
                let name = rest.first().map(String::as_str).unwrap_or_default();
                check_name("barrier", name, line)?;
                barrier_parties
                    .entry(name.to_owned())
                    .or_default()
                    .push(first.clone());
            }
            actor.steps.push(step);
        }

        Ok(Self {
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

    fn partition_name(&self, partition: &Partition) -> String {
        format!(
            "{}-{}",
            self.logical_topic(&partition.topic),
            partition.index
        )
    }

    fn partition_names<'a>(&self, partitions: impl IntoIterator<Item = &'a Partition>) -> Value {
        json!(
            partitions
                .into_iter()
                .map(|partition| self.partition_name(partition))
                .collect::<BTreeSet<_>>()
        )
    }

    /// Returns the partition of `name`, written `topic:index`.
    fn partition(&self, name: &str) -> Result<Partition> {
        let (topic, index) = name
            .rsplit_once(':')
            .ok_or_else(|| anyhow!("not topic:partition: {name}"))?;
        Ok(Partition::new(self.topic(topic), index.parse()?))
    }

    fn partitions(&self, names: &str) -> Result<Vec<Partition>> {
        names.split(',').map(|name| self.partition(name)).collect()
    }

    /// Returns the client configuration of `actor`, without the driver's own `driver.` options.
    fn consumer_config(&self, actor: &Actor) -> Vec<(String, String)> {
        let mut config = vec![
            ("bootstrap.servers".to_owned(), self.bootstrap.clone()),
            ("client.id".to_owned(), actor.name.clone()),
        ];
        config.extend(
            actor
                .config
                .iter()
                .filter(|(key, _)| !key.starts_with("driver."))
                .map(|(key, value)| {
                    if SUFFIXED_CONFIGS.contains(&key.as_str()) {
                        (key.clone(), format!("{value}-{}", self.suffix))
                    } else {
                        (key.clone(), value.clone())
                    }
                }),
        );
        config
    }

    /// Tells every actor, in this process and in the other driver, that an actor failed.
    fn mark_failed(&self) {
        if let Err(error) = fs::create_dir_all(&self.barriers)
            .and_then(|()| fs::File::create(self.barriers.join("failed")).map(drop))
        {
            eprintln!("consumer_scenario: marking the failure: {error}");
        }
    }

    /// Returns whether an actor of this run failed.
    fn failed(&self) -> bool {
        Path::exists(&self.barriers.join("failed"))
    }

    /// Marks that `actor` reached the barrier `name`.
    fn reach_barrier(&self, actor: &str, name: &str) -> Result<()> {
        fs::create_dir_all(&self.barriers)?;
        _ = fs::File::create(self.barriers.join(format!("{name}.{actor}")))?;
        Ok(())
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

/// Returns the simple name of the Java exception that Kafka's consumer throws for `error`, so
/// that the two drivers print the same name, or the debug form of `error` when no Java
/// exception corresponds to it.
fn java_exception(error: &Error) -> String {
    match error {
        Error::Protocol(nisshi_sans_io::Error::Consumer(error)) => match error {
            ConsumerError::NoOffsetForPartition(_) => "NoOffsetForPartitionException",
            ConsumerError::OffsetOutOfRange(_) => "OffsetOutOfRangeException",
            ConsumerError::CommitFailed => "CommitFailedException",
            ConsumerError::RebalanceInProgress => "RebalanceInProgressException",
            ConsumerError::FencedInstanceId => "FencedInstanceIdException",
            ConsumerError::RetriableCommitFailed(_) => "RetriableCommitFailedException",
            ConsumerError::TimedOut { .. } => "TimeoutException",
            ConsumerError::TopicAuthorization(_) => "TopicAuthorizationException",
            ConsumerError::UnknownTopicOrPartition(_) => "UnknownTopicOrPartitionException",
            ConsumerError::NotSubscribed
            | ConsumerError::NotAssigned(_)
            | ConsumerError::Closed => "IllegalStateException",
            ConsumerError::NegativeOffset(_) | ConsumerError::BlankTopic => {
                "IllegalArgumentException"
            }
            ConsumerError::NoGroupId => "InvalidGroupIdException",
            ConsumerError::Response {
                error: ErrorCode::OffsetMetadataTooLarge,
                ..
            } => "OffsetMetadataTooLarge",
            error => return format!("ConsumerError::{error:?}"),
        }
        .to_owned(),
        Error::ConcurrentPoll => "ConcurrentModificationException".to_owned(),
        error => format!("Error::{error:?}"),
    }
}

/// Returns the metadata of `commit-sync P=OFFSET[,...] [metadata=TEXT|metadata-bytes=N]`: TEXT,
/// N bytes of `m`, or none, which Kafka's consumer sends as an empty string.
fn commit_metadata(step: &[String]) -> Result<String> {
    let Some(option) = step.get(2) else {
        return Ok(String::new());
    };
    if let Some(text) = option.strip_prefix("metadata=") {
        return Ok(text.to_owned());
    }
    if let Some(bytes) = option.strip_prefix("metadata-bytes=") {
        return Ok("m".repeat(bytes.parse()?));
    }
    bail!("unknown commit-sync option {option}")
}

/// Prints each rebalance callback of a member.
struct PrintingListener {
    run: Arc<Run>,
    member: String,
    /// Whether the listener commits before the consumer gives up partitions, so that their
    /// next owner starts after the records that this member read.
    commit_on_revoke: bool,
}

#[async_trait]
impl RebalanceListener for PrintingListener {
    async fn on_partitions_revoked(&self, consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        emit(
            &self.member,
            "revoked",
            json!({ "partitions": self.run.partition_names(partitions) }),
        );
        if self.commit_on_revoke {
            let outcome = consumer.commit_sync(None, None).await;
            emit(
                &self.member,
                "commit",
                json!({
                    "mode": "on-revoke",
                    "error": outcome.err().map(|error| java_exception(&error)),
                }),
            );
        }
    }

    async fn on_partitions_assigned(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        emit(
            &self.member,
            "assigned",
            json!({ "partitions": self.run.partition_names(partitions) }),
        );
    }

    async fn on_partitions_lost(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        emit(
            &self.member,
            "lost",
            json!({ "partitions": self.run.partition_names(partitions) }),
        );
    }
}

/// A consumer of the scenario, with the records that it received since its last start.
struct ConsumerActor {
    run: Arc<Run>,
    actor: Actor,
    consumer: Option<Consumer>,
    received: u64,
}

impl ConsumerActor {
    fn emit(&self, event: &str, fields: Value) {
        emit(&self.actor.name, event, fields);
    }

    async fn run(mut self) -> Result<()> {
        for step in self.actor.steps.clone() {
            if let Err(error) = self.step(&step).await {
                match error.downcast_ref::<Error>() {
                    Some(error) => self.emit(
                        "error",
                        json!({ "step": step[0], "error": java_exception(error) }),
                    ),
                    None => return Err(error),
                }
            }
        }

        if let Some(consumer) = self.consumer.take() {
            consumer.close(DEFAULT_TIMEOUT).await?;
            self.emit("closed", json!({}));
        }
        Ok(())
    }

    fn consumer(&self) -> Result<&Consumer> {
        self.consumer
            .as_ref()
            .ok_or_else(|| anyhow!("{}: a step before start", self.actor.name))
    }

    async fn step(&mut self, step: &[String]) -> Result<()> {
        let argument = |index: usize| {
            step.get(index)
                .map(String::as_str)
                .ok_or_else(|| anyhow!("{step:?} needs argument {index}"))
        };

        match argument(0)? {
            "start" => {
                self.consumer = Some(Consumer::new(self.run.consumer_config(&self.actor))?);
                self.received = 0;
                self.emit("started", json!({}));
            }
            "subscribe" => {
                let topics = argument(1)?
                    .split(',')
                    .map(|topic| self.run.topic(topic))
                    .collect::<Vec<_>>();
                self.consumer()?.subscribe(
                    topics,
                    PrintingListener {
                        run: Arc::clone(&self.run),
                        member: self.actor.name.clone(),
                        commit_on_revoke: self.actor.config.iter().any(|(key, value)| {
                            key == "driver.commit-on-revoke" && value == "true"
                        }),
                    },
                )?;
            }
            "assign" => self
                .consumer()?
                .assign(self.run.partitions(argument(1)?)?)?,
            "unsubscribe" => self.consumer()?.unsubscribe().await?,
            "poll" => self.poll(step).await?,
            "received" => self.received(argument(1)?.parse()?)?,
            "commit-sync" => {
                let metadata = commit_metadata(step)?;
                let offsets = match step.get(1) {
                    Some(offsets) => Some(
                        offsets
                            .split(',')
                            .map(|entry| {
                                let (partition, offset) = entry
                                    .split_once('=')
                                    .ok_or_else(|| anyhow!("not partition=offset: {entry}"))?;
                                Ok((
                                    self.run.partition(partition)?,
                                    OffsetAndMetadata {
                                        metadata: metadata.clone(),
                                        ..OffsetAndMetadata::new(offset.parse()?)
                                    },
                                ))
                            })
                            .collect::<Result<BTreeMap<_, _>>>()?,
                    ),
                    None => None,
                };
                self.consumer()?.commit_sync(offsets, None).await?;
                self.emit("commit", json!({ "mode": "sync", "error": null }));
            }
            "commit-async" => {
                let outcome = self.consumer()?.commit_async(None)?.await;
                self.emit(
                    "commit",
                    json!({
                        "mode": "async",
                        "error": outcome.err().map(|error| java_exception(&error)),
                    }),
                );
            }
            "position" => {
                let partition = self.run.partition(argument(1)?)?;
                let offset = self.consumer()?.position(&partition, None).await?;
                self.emit(
                    "position",
                    json!({ "partition": self.run.partition_name(&partition), "offset": offset }),
                );
            }
            "committed" => {
                let partitions = self.run.partitions(argument(1)?)?;
                let committed = self
                    .consumer()?
                    .committed(partitions.iter().cloned(), None)
                    .await?;
                let mut offsets = BTreeMap::new();
                let mut metadata = BTreeMap::new();
                for partition in &partitions {
                    let name = self.run.partition_name(partition);
                    let offset = committed.get(partition).and_then(Option::as_ref);
                    _ = offsets.insert(name.clone(), offset.map(|offset| offset.offset));
                    _ = metadata.insert(name, offset.map(|offset| offset.metadata.clone()));
                }
                self.emit(
                    "committed",
                    json!({ "offsets": offsets, "metadata": metadata }),
                );
            }
            "seek" => self
                .consumer()?
                .seek(&self.run.partition(argument(1)?)?, argument(2)?.parse()?)?,
            "seek-beginning" => self
                .consumer()?
                .seek_to_beginning(self.run.partitions(argument(1)?)?)?,
            "seek-end" => self
                .consumer()?
                .seek_to_end(self.run.partitions(argument(1)?)?)?,
            "pause" => self.consumer()?.pause(self.run.partitions(argument(1)?)?)?,
            "resume" => self
                .consumer()?
                .resume(self.run.partitions(argument(1)?)?)?,
            "enforce-rebalance" => self.consumer()?.enforce_rebalance(None)?,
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
            "close" => {
                if let Some(consumer) = self.consumer.take() {
                    consumer.close(DEFAULT_TIMEOUT).await?;
                }
                self.emit("closed", json!({}));
            }
            "barrier" => {
                let name = argument(1)?;
                self.run.reach_barrier(&self.actor.name, name)?;
                let deadline = Instant::now() + BARRIER_TIMEOUT;
                // A member that polls while it waits rejoins when another member joins or
                // leaves, so the rebalance of the other member ends.
                let polling = step.get(2).is_some_and(|word| word == "poll");

                while !self.run.barrier_passed(name) {
                    if self.run.failed() {
                        bail!("{}: barrier {name}: another actor failed", self.actor.name);
                    }
                    if Instant::now() > deadline {
                        bail!("{}: barrier {name} timed out", self.actor.name);
                    }
                    if polling {
                        self.poll_once(Duration::from_millis(100)).await?;
                    } else {
                        sleep(Duration::from_millis(20)).await;
                    }
                }
            }
            "sleep" => sleep(Duration::from_millis(argument(1)?.parse()?)).await,
            unknown => bail!("unknown consumer step {unknown} in {step:?}"),
        }
        Ok(())
    }

    /// Polls until the condition of `poll records=N|assigned=N|ms=N|positioned=P,... [timeout=MS]`
    /// holds: N records received since start, N partitions assigned, N milliseconds passed, or the
    /// position of each partition P known.
    async fn poll(&mut self, step: &[String]) -> Result<()> {
        let until = step
            .get(1)
            .ok_or_else(|| anyhow!("poll needs a condition"))?;
        let (condition, target) = until
            .split_once('=')
            .ok_or_else(|| anyhow!("not condition=N: {until}"))?;
        let target = if condition == "positioned" {
            0
        } else {
            target.parse::<u64>()?
        };
        let mut timeout = if condition == "ms" {
            Duration::from_millis(target)
        } else {
            DEFAULT_TIMEOUT
        };
        if let Some(milliseconds) = step.get(2).and_then(|word| word.strip_prefix("timeout=")) {
            timeout = Duration::from_millis(milliseconds.parse()?);
        }

        let deadline = Instant::now() + timeout;
        let met = loop {
            let met = match condition {
                "records" => self.received >= target,
                "assigned" => u64::try_from(self.consumer()?.assignment()?.len())? == target,
                "ms" => false,
                "positioned" => {
                    self.positioned(until.trim_start_matches("positioned="))
                        .await?
                }
                unknown => bail!("unknown poll condition {unknown}"),
            };
            let now = Instant::now();
            if met || now >= deadline {
                break met;
            }
            self.poll_once((deadline - now).min(Duration::from_millis(100)))
                .await?;
        };

        self.emit(
            "poll",
            json!({ "until": until, "met": condition == "ms" || met }),
        );
        if condition != "ms" && !met {
            bail!("{}: poll {until} did not hold", self.actor.name);
        }
        Ok(())
    }

    /// Fails unless the consumer received exactly `expected` records since `start`.
    fn received(&self, expected: u64) -> Result<()> {
        if self.received != expected {
            bail!(
                "{}: received {} records, not {expected}",
                self.actor.name,
                self.received
            );
        }
        Ok(())
    }

    /// Returns whether the consumer knows the position of each partition of `names`. Only a
    /// timeout means that it does not know one yet, as in the Java driver: any other error of
    /// the lookup fails the step, and the actor prints it.
    async fn positioned(&self, names: &str) -> Result<bool> {
        for partition in self.run.partitions(names)? {
            match self
                .consumer()?
                .position(&partition, Some(Duration::ZERO))
                .await
            {
                Ok(_) => {}
                Err(error) if java_exception(&error) == "TimeoutException" => return Ok(false),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(true)
    }

    async fn poll_once(&mut self, timeout: Duration) -> Result<()> {
        for record in self.consumer()?.poll(timeout).await? {
            self.print_record(&record);
            self.received += 1;
        }
        Ok(())
    }

    fn print_record(&self, record: &ConsumerRecord) {
        let text = |bytes: &Option<bytes::Bytes>| {
            bytes
                .as_ref()
                .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
        };
        self.emit(
            "record",
            json!({
                "partition": format!("{}-{}", self.run.logical_topic(&record.topic), record.partition),
                "offset": record.offset,
                "key": text(&record.key),
                "value": text(&record.value),
                "headers": record
                    .headers
                    .iter()
                    .map(|(key, value)| json!([key, text(value)]))
                    .collect::<Vec<_>>(),
            }),
        );
    }
}

#[tokio::main]
async fn main() -> Result<ExitCode> {
    let arguments = env::args().collect::<Vec<_>>();
    let [_, scenario, bootstrap, suffix, barriers, members @ ..] = arguments.as_slice() else {
        bail!("usage: consumer_scenario SCENARIO BOOTSTRAP SUFFIX BARRIER_DIR MEMBER...");
    };

    let run = Arc::new(Run::parse(
        &fs::read_to_string(scenario).with_context(|| format!("reading {scenario}"))?,
        bootstrap.clone(),
        suffix.clone(),
        PathBuf::from(barriers),
    )?);

    let mut tasks = tokio::task::JoinSet::new();
    for member in members {
        let actor = run
            .actors
            .get(member)
            .cloned()
            .ok_or_else(|| anyhow!("no actor {member} in {scenario}"))?;
        if actor.kind != "consumer" {
            bail!(
                "{member} is a {}: this driver runs only consumers",
                actor.kind
            );
        }
        _ = tasks.spawn(
            ConsumerActor {
                run: Arc::clone(&run),
                actor,
                consumer: None,
                received: 0,
            }
            .run(),
        );
    }

    let mut succeeded = true;
    while let Some(outcome) = tasks.join_next().await {
        if let Err(error) = outcome.map_err(anyhow::Error::from).and_then(|ran| ran) {
            eprintln!("consumer_scenario: {error:#}");
            run.mark_failed();
            succeeded = false;
        }
    }

    Ok(if succeeded {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    fn parse(scenario: &str) -> Result<Run> {
        Run::parse(
            scenario,
            String::from("localhost:9092"),
            String::from("suffix"),
            PathBuf::from("barriers"),
        )
    }

    #[test]
    fn lowercase_names_are_accepted() {
        assert_matches!(parse("consumer m-1_a\nm-1_a barrier ready-2_b\n"), Ok(_));
    }

    #[test]
    fn an_uppercase_actor_name_is_refused() {
        assert_matches!(parse("consumer M1\n"), Err(_));
    }

    #[test]
    fn an_uppercase_barrier_name_is_refused() {
        assert_matches!(parse("consumer m1\nm1 barrier Ready\n"), Err(_));
    }
}
