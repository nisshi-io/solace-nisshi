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

//! Runs the actors of a client-diff scenario: each consumer with [`Consumer`], as
//! `compat/client-diff/driver/ScenarioDriver.java` does with Kafka's Java consumer, and each
//! producer through the caller's [`Producer`].
//!
//! Actors meet at barriers in memory or in a shared folder across processes.
//!
//! `compat/client-diff/README.md` describes the scenario format and the events.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use nisshi_client::{
    Consumer, Error,
    consumer::{ConsumerRecord, OffsetAndMetadata, Partition, RebalanceListener},
};
use nisshi_sans_io::{ErrorCode, consumer::classic::ConsumerError};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

mod barriers;
mod events;
mod producer;

pub use barriers::{Barriers, FileBarriers, MemoryBarriers};
pub use events::{CollectedEvents, Events, StdoutEvents};
pub use producer::{ProducedRecord, Producer};

/// How long a `poll records=N`, `poll assigned=N` or `poll positioned=P` step waits for its
/// condition, unless the step gives a `timeout=MS` of its own.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// How long an actor waits at a barrier for the other actors.
pub const BARRIER_TIMEOUT: Duration = Duration::from_secs(120);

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

/// What an actor of a scenario is.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ActorKind {
    Consumer,
    Producer,
}

/// An actor of the scenario: a consumer or a producer, its configuration and its steps.
#[derive(Clone, Debug)]
struct Actor {
    kind: ActorKind,
    name: String,
    config: Vec<(String, String)>,
    steps: Vec<Vec<String>>,
}

/// The scenario, and the settings of this run that every actor shares.
#[derive(Debug)]
pub struct Run {
    bootstrap: String,
    suffix: String,
    barriers: Arc<dyn Barriers>,
    events: Arc<dyn Events>,
    actors: BTreeMap<String, Actor>,
    barrier_parties: HashMap<String, Vec<String>>,
}

impl Run {
    /// Parses `scenario` for a run whose consumers bootstrap from `bootstrap`, whose topics and
    /// groups end in `suffix`, whose actors meet at `barriers`, and whose events go to `events`.
    pub fn parse(
        scenario: &str,
        bootstrap: String,
        suffix: String,
        barriers: Arc<dyn Barriers>,
        events: Arc<dyn Events>,
    ) -> Result<Self> {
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

            let kind = match first.as_str() {
                "consumer" => Some(ActorKind::Consumer),
                "producer" => Some(ActorKind::Producer),
                _ => None,
            };
            if let Some(kind) = kind {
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
                        kind,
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
            events,
            actors,
            barrier_parties,
        })
    }

    /// Returns the name and the kind of each actor, in name order.
    pub fn actors(&self) -> impl Iterator<Item = (&str, ActorKind)> {
        self.actors
            .values()
            .map(|actor| (actor.name.as_str(), actor.kind))
    }

    /// Returns the actors that have a step `barrier NAME`.
    fn barrier_parties(&self, name: &str) -> Result<&[String]> {
        self.barrier_parties
            .get(name)
            .map(Vec::as_slice)
            .ok_or_else(|| anyhow!("unknown barrier {name}"))
    }

    /// Returns the name in this run of the scenario's topic `name`.
    pub fn topic(&self, name: &str) -> String {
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
        if let Err(error) = self.barriers.mark_failed() {
            eprintln!("consumer_scenario: marking the failure: {error}");
        }
    }

    /// Returns whether every actor with a step `barrier NAME` reached it, and the caller does
    /// not hold it.
    fn barrier_passed(&self, name: &str) -> bool {
        !self.barriers.held(name)
            && self.barrier_parties(name).is_ok_and(|parties| {
                parties
                    .iter()
                    .all(|party| self.barriers.reached(name, party))
            })
    }

    fn emit(&self, member: &str, event: &str, fields: Value) {
        let mut line = json!({ "member": member, "event": event });
        if let (Some(line), Value::Object(fields)) = (line.as_object_mut(), fields) {
            line.extend(fields);
        }
        self.events.emit(line);
    }
}

/// An actor's wait at a barrier, which it has reached.
struct BarrierWait<'a> {
    run: &'a Run,
    actor: &'a str,
    name: &'a str,
    deadline: Instant,
}

impl<'a> BarrierWait<'a> {
    /// Marks that `actor` reached the barrier `name`, and starts its wait.
    fn start(run: &'a Run, actor: &'a str, name: &'a str) -> Result<Self> {
        run.barriers.reach(name, actor)?;
        Ok(Self {
            run,
            actor,
            name,
            deadline: Instant::now() + BARRIER_TIMEOUT,
        })
    }

    /// Returns `None` once the barrier passed, or the barriers' version that showed it pending.
    /// Fails when another actor failed, or the wait reached [`BARRIER_TIMEOUT`].
    fn pending(&self) -> Result<Option<u64>> {
        let seen = self.run.barriers.version();
        if self.run.barrier_passed(self.name) {
            return Ok(None);
        }
        if self.run.barriers.failed() {
            bail!(
                "{}: barrier {}: another actor failed",
                self.actor,
                self.name
            );
        }
        if Instant::now() > self.deadline {
            bail!("{}: barrier {} timed out", self.actor, self.name);
        }
        Ok(Some(seen))
    }

    /// Waits until the barriers change after `seen`, or the wait's deadline.
    async fn changed(&self, seen: u64) {
        self.run
            .barriers
            .changed(
                seen,
                self.deadline.saturating_duration_since(Instant::now()),
            )
            .await;
    }
}

/// Runs the actors named `members` of `run` at once, each producer through `producer`.
///
/// Returns the failure of each actor that failed, after every actor ended. An actor that fails
/// marks the run failed, so that the others stop at their next barrier. Fails before any actor
/// starts when `members` names an actor that the scenario lacks, or a producer while `producer`
/// is `None`.
pub async fn run_actors(
    run: Arc<Run>,
    members: &[String],
    producer: Option<Arc<dyn Producer>>,
) -> Result<Vec<anyhow::Error>> {
    let mut actors = Vec::new();
    for member in members {
        let actor = run
            .actors
            .get(member)
            .cloned()
            .ok_or_else(|| anyhow!("no actor {member} in the scenario"))?;
        if actor.kind == ActorKind::Producer && producer.is_none() {
            bail!("{member} is a producer: this driver runs only consumers");
        }
        actors.push(actor);
    }

    let mut tasks = tokio::task::JoinSet::new();
    for actor in actors {
        match (actor.kind, producer.clone()) {
            (ActorKind::Consumer, _) => {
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
            (ActorKind::Producer, Some(producer)) => {
                _ = tasks.spawn(producer::run(Arc::clone(&run), actor, producer));
            }
            (ActorKind::Producer, None) => {}
        }
    }

    let mut failures = Vec::new();
    while let Some(outcome) = tasks.join_next().await {
        if let Err(error) = outcome.map_err(anyhow::Error::from).and_then(|ran| ran) {
            run.mark_failed();
            eprintln!("consumer_scenario: {error:#}");
            failures.push(error);
        }
    }
    Ok(failures)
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
        self.run.emit(
            &self.member,
            "revoked",
            json!({ "partitions": self.run.partition_names(partitions) }),
        );
        if self.commit_on_revoke {
            let outcome = consumer.commit_sync(None, None).await;
            self.run.emit(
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
        self.run.emit(
            &self.member,
            "assigned",
            json!({ "partitions": self.run.partition_names(partitions) }),
        );
    }

    async fn on_partitions_lost(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        self.run.emit(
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
        self.run.emit(&self.actor.name, event, fields);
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
                let run = Arc::clone(&self.run);
                let actor = self.actor.name.clone();
                let wait = BarrierWait::start(&run, &actor, argument(1)?)?;
                // A member that polls while it waits rejoins when another member joins or
                // leaves, so the rebalance of the other member ends.
                let polling = step.get(2).is_some_and(|word| word == "poll");

                while let Some(seen) = wait.pending()? {
                    if polling {
                        self.poll_once(Duration::from_millis(100)).await?;
                    } else {
                        wait.changed(seen).await;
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

#[cfg(test)]
mod tests {
    use std::{assert_matches, path::PathBuf};

    use super::*;

    fn parse(scenario: &str, barriers: Arc<dyn Barriers>) -> Result<Run> {
        Run::parse(
            scenario,
            String::from("localhost:9092"),
            String::from("suffix"),
            barriers,
            Arc::new(CollectedEvents::default()),
        )
    }

    fn parse_with_files(scenario: &str) -> Result<Run> {
        parse(
            scenario,
            Arc::new(FileBarriers::new(PathBuf::from("barriers"))),
        )
    }

    #[test]
    fn lowercase_names_are_accepted() {
        assert_matches!(
            parse_with_files("consumer m-1_a\nm-1_a barrier ready-2_b\n"),
            Ok(_)
        );
    }

    #[test]
    fn an_uppercase_actor_name_is_refused() {
        assert_matches!(parse_with_files("consumer M1\n"), Err(_));
    }

    #[test]
    fn an_uppercase_barrier_name_is_refused() {
        assert_matches!(parse_with_files("consumer m1\nm1 barrier Ready\n"), Err(_));
    }

    #[tokio::test]
    async fn an_unknown_barrier_cannot_be_held_or_passed() -> Result<()> {
        let barriers = Arc::new(MemoryBarriers::default());
        let run = parse("consumer m1", Arc::clone(&barriers) as Arc<dyn Barriers>)?;
        assert_matches!(barriers.hold(&run, "missing"), Err(_));
        assert_matches!(
            barriers.all_reached(&run, "missing", Duration::ZERO).await,
            Err(_)
        );
        Ok(())
    }

    #[test]
    fn a_held_barrier_passes_only_once_released() -> Result<()> {
        let barriers = Arc::new(MemoryBarriers::default());
        let run = parse(
            "consumer m1\nm1 barrier ready\n",
            Arc::clone(&barriers) as Arc<dyn Barriers>,
        )?;

        barriers.hold(&run, "ready")?;
        barriers.reach("ready", "m1")?;
        assert!(!run.barrier_passed("ready"));

        barriers.release("ready");
        assert!(run.barrier_passed("ready"));
        Ok(())
    }
}
