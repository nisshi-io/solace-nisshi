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

//! A broker on the memory engine with the coordinator under test, a recording proxy in front
//! of it, and a scenario run whose actors all run in this process.

use std::{
    cell::Cell,
    fs::{self, File},
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    process,
    sync::{Arc, Mutex, PoisonError},
    thread,
    time::Duration,
};

use anyhow::{Result, anyhow, bail, ensure};
use nisshi_broker::{
    broker::{Broker, builtin_storage_factories},
    coordinator::group::Coordinator,
};
use nisshi_client_scenario::{
    ActorKind, Barriers, CollectedEvents, MemoryBarriers, Producer, Run, run_actors,
};
use nisshi_proxy::Proxy;
use nisshi_storage::ArcDynStorage;
use serde_json::Value;
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use url::Url;

use super::{
    coordinator,
    observed::{Observations, Observed},
    producer::WireProducer,
    recording::Recording,
    replay,
};
use crate::common::{
    alphanumeric_string, outage_storage::OutageStorage, test_broker, wire::wait_until_listening,
};

/// The limit of each wait of the harness itself. It only ends a hang: each wait ends at an
/// event that the scenario causes.
pub(crate) const HANG_GUARD: Duration = Duration::from_secs(60);

/// A broker whose group coordinator is the one under test, behind [`Observed`], on storage
/// that an [`OutageStorage`] can fail, with a recording proxy in front of it.
pub(crate) struct Cluster {
    broker: JoinHandle<()>,
    broker_addr: SocketAddr,
    proxy: JoinHandle<Result<(), nisshi_proxy::Error>>,
    proxy_addr: SocketAddr,
    proxy_cancellation: CancellationToken,
    outage: Arc<Mutex<Option<OutageStorage>>>,
    observations: Arc<Observations>,
    /// The proxy's recording, beside the test's log, so that a failed run keeps both.
    recording: PathBuf,
    /// Whether the replay finished and passed.
    replayed: bool,
}

thread_local! {
    /// The clusters that the test on this thread started, and how many of them replayed their
    /// recording. A test's body runs on the test's thread, so the counts are the test's own.
    static CLUSTERS: Cell<ClusterCounts> = const {
        Cell::new(ClusterCounts {
            started: 0,
            replayed: 0,
        })
    };
}

#[derive(Clone, Copy, Debug)]
struct ClusterCounts {
    started: usize,
    replayed: usize,
}

/// Returns `outcome`, the outcome of a scenario test's body, and fails a body that passed while
/// a cluster that it started never replayed its recording through [`Cluster::recording`], which
/// would lose the replay's checks without a sign. A failed body keeps its own error.
pub(crate) fn check_replayed(outcome: Result<()>) -> Result<()> {
    let counts = CLUSTERS.replace(ClusterCounts {
        started: 0,
        replayed: 0,
    });
    outcome?;
    ensure!(
        counts.started == counts.replayed,
        "the test started {} clusters, and only {} replayed their recording through \
         `Cluster::recording`",
        counts.started,
        counts.replayed
    );
    Ok(())
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.proxy_cancellation.cancel();
        self.broker.abort();
    }
}

impl Cluster {
    /// Starts a broker whose group coordinator `coordinator` builds on the broker's storage.
    pub(crate) async fn start<F, C>(coordinator: F) -> Result<Self>
    where
        F: Fn(ArcDynStorage) -> C + Send + Sync + 'static,
        C: Coordinator,
    {
        log_to_file()?;
        let outage = Arc::new(Mutex::new(None));
        let observations = Arc::new(Observations::default());

        let start = Broker::builder_with_coordinator({
            let outage = Arc::clone(&outage);
            let observations = Arc::clone(&observations);
            move |storage| {
                let storage = OutageStorage::wrap(storage);
                _ = outage
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .replace(storage.clone());
                Observed::new(
                    coordinator(Arc::new(storage) as ArcDynStorage),
                    Arc::clone(&observations),
                )
            }
        });

        let (builder, broker_addr) =
            test_broker::builder_from(start, builtin_storage_factories(), "memory://").await?;
        let broker = builder.build().await?;
        let broker = tokio::spawn(async move {
            _ = broker.run(Instant::now()).await;
        });
        wait_until_listening(broker_addr).await?;

        // The process id keeps two runs of the same test in one checkout apart, because each
        // reads its own recording back as the test's input.
        let recording = log_path(&format!("{}.recording.log", process::id()))?;
        // The proxy refuses to write over a recording, and a file of an earlier process with the
        // same id may exist.
        match fs::remove_file(&recording) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
            _ => {}
        }
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_addr = listener.local_addr()?;
        let proxy_url = Url::parse(&format!("tcp://{proxy_addr}"))?;
        let proxy_cancellation = CancellationToken::new();
        let proxy = Proxy::new(
            proxy_url.clone(),
            proxy_url,
            Url::parse(&format!("tcp://{broker_addr}"))?,
        )
        .record(Some(recording.clone()))
        .cancellation(proxy_cancellation.clone());
        let proxy = tokio::spawn(async move { proxy.serve(listener).await });

        CLUSTERS.set(ClusterCounts {
            started: CLUSTERS.get().started + 1,
            ..CLUSTERS.get()
        });
        Ok(Self {
            broker,
            broker_addr,
            proxy,
            proxy_addr,
            proxy_cancellation,
            outage,
            observations,
            recording,
            replayed: false,
        })
    }

    /// Returns the storage that the coordinator under test runs on.
    pub(crate) fn outage(&self) -> Result<OutageStorage> {
        self.outage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| anyhow!("the broker built no coordinator"))
    }

    /// Returns what the wrapper around the coordinator under test observed, and its faults.
    pub(crate) fn observations(&self) -> Arc<Observations> {
        Arc::clone(&self.observations)
    }

    /// Parses `scenario` for a run of its own against this cluster.
    pub(crate) fn scenario(&self, scenario: &str) -> Result<ScenarioRun> {
        let barriers = Arc::new(MemoryBarriers::default());
        let events = Arc::new(CollectedEvents::default());
        let suffix = alphanumeric_string(10).to_lowercase();
        let run = Run::parse(
            scenario,
            self.proxy_addr.to_string(),
            suffix.clone(),
            Arc::clone(&barriers) as Arc<dyn Barriers>,
            Arc::clone(&events) as Arc<dyn nisshi_client_scenario::Events>,
        )?;

        Ok(ScenarioRun {
            run: Arc::new(run),
            barriers,
            events,
            producer: Arc::new(WireProducer::new(self.broker_addr)),
            suffix,
        })
    }

    /// Stops the proxy, which writes every request and response it has queued, replays the
    /// recording against the group state machine, and returns it.
    pub(crate) async fn recording(&mut self) -> Result<Recording> {
        self.proxy_cancellation.cancel();
        timeout(HANG_GUARD, &mut self.proxy)
            .await
            .map_err(|_| anyhow!("the proxy did not stop"))???;
        let recording = Recording::read(&self.recording)?;
        let test = thread::current()
            .name()
            .ok_or_else(|| anyhow!("unnamed thread"))?
            .to_owned();
        replay::check(
            &recording,
            coordinator::controller_config(),
            &test,
            &log_path("replay.log")?,
        )?;
        if !self.replayed {
            self.replayed = true;
            CLUSTERS.set(ClusterCounts {
                replayed: CLUSTERS.get().replayed + 1,
                ..CLUSTERS.get()
            });
        }
        Ok(recording)
    }

    /// Returns the path of the proxy's recording, once [`Cluster::recording`] has stopped the
    /// proxy. Until then, the proxy may still hold lines that it has not written.
    pub(crate) fn recording_path(&self) -> Result<&Path> {
        ensure!(
            self.proxy.is_finished(),
            "the proxy still runs, so its recording may lack lines"
        );
        Ok(&self.recording)
    }
}

/// Writes the events of every thread to `logs/nisshi-broker/<test>.log`, at debug level for the
/// broker, the client and the protocol codec. The broker and the consumers log from the
/// runtime's worker threads, which a subscriber set for the test's thread does not reach, and
/// nextest runs each test in a process of its own, so the subscriber is the process's.
fn log_to_file() -> Result<()> {
    let file = File::create(log_path("log")?)?;
    let filter = EnvFilter::from_default_env()
        .add_directive("nisshi_broker=debug".parse()?)
        .add_directive("consumer_replay=info".parse()?)
        .add_directive("nisshi_client=debug".parse()?)
        .add_directive("nisshi_sans_io=debug".parse()?);
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(Arc::new(file))
        .with_ansi(false)
        .try_init()
        .map_err(|error| anyhow!("{error}"))
}

/// Returns `logs/nisshi-broker/<test>.<extension>`. nextest names the test's thread after the
/// test.
fn log_path(extension: &str) -> Result<PathBuf> {
    let name = thread::current()
        .name()
        .ok_or_else(|| anyhow!("unnamed thread"))?
        .to_owned();
    Ok(PathBuf::from(format!(
        "../logs/{}/{name}.{extension}",
        env!("CARGO_PKG_NAME")
    )))
}

/// A scenario with every actor in this process, its barriers, and the events of its actors.
pub(crate) struct ScenarioRun {
    run: Arc<Run>,
    pub(crate) barriers: Arc<MemoryBarriers>,
    events: Arc<CollectedEvents>,
    producer: Arc<dyn Producer>,
    /// The suffix of the run's topic and group names.
    suffix: String,
}

impl ScenarioRun {
    /// Starts every actor of the scenario. The returned task ends when every actor ended, and
    /// fails with the failure of each actor that failed.
    pub(crate) fn start(&self) -> JoinHandle<Result<()>> {
        let run = Arc::clone(&self.run);
        let producer = Arc::clone(&self.producer);
        tokio::spawn(async move {
            let members = run
                .actors()
                .map(|(name, _)| name.to_owned())
                .collect::<Vec<_>>();
            let failures = run_actors(run, &members, Some(producer)).await?;
            if failures.is_empty() {
                Ok(())
            } else {
                bail!(
                    "{}",
                    failures
                        .iter()
                        .map(|failure| format!("{failure:#}"))
                        .collect::<Vec<_>>()
                        .join("; ")
                )
            }
        })
    }

    /// Waits for `actors`, from [`ScenarioRun::start`], to end. When an actor failed, or the
    /// actors did not end within `limit`, prints every event, so that the test's output shows
    /// what each actor saw.
    pub(crate) async fn finish(
        &self,
        actors: &mut JoinHandle<Result<()>>,
        limit: Duration,
    ) -> Result<()> {
        self.finish_actors(actors, limit).await?;
        let events = self.events.events();
        for event in &events {
            if event["event"] == "error"
                || (event["event"] == "commit" && !event["error"].is_null())
            {
                for observed in &events {
                    println!("{observed}");
                }
                bail!("consumer step failed: {event}");
            }
        }
        Ok(())
    }

    /// Waits for every actor to finish. A recorded scenario can expect a rejected step,
    /// so its Kafka comparison checks the consumer errors in the events.
    pub(crate) async fn finish_actors(
        &self,
        actors: &mut JoinHandle<Result<()>>,
        limit: Duration,
    ) -> Result<()> {
        let outcome = match timeout(limit, actors).await {
            Ok(ended) => ended.map_err(anyhow::Error::from).and_then(|ran| ran),
            Err(_) => Err(anyhow!("the scenario did not end within {limit:?}")),
        };
        if outcome.is_err() {
            for event in self.events.events() {
                println!("{event}");
            }
        }
        outcome
    }

    pub(crate) fn hold(&self, name: &str) -> Result<()> {
        self.barriers.hold(&self.run, name)
    }

    /// Waits until every party reached the barrier `name`.
    ///
    /// When they do not, because an actor failed or the wait reached [`HANG_GUARD`], waits for
    /// `actors` to end as [`ScenarioRun::finish`] does, and fails with the failure of the actors
    /// as the cause, so that the test's output names the actor and the step that failed.
    pub(crate) async fn all_reached(
        &self,
        name: &str,
        actors: &mut JoinHandle<Result<()>>,
    ) -> Result<()> {
        if self
            .barriers
            .all_reached(&self.run, name, HANG_GUARD)
            .await?
        {
            return Ok(());
        }
        let missed = format!("not every actor reached the barrier {name}");
        match self.finish(actors, HANG_GUARD).await {
            Ok(()) => bail!("{missed}, and the scenario ended"),
            Err(error) => Err(error.context(missed)),
        }
    }

    /// Returns the consumers of the scenario.
    pub(crate) fn consumers(&self) -> Vec<String> {
        self.run
            .actors()
            .filter(|(_, kind)| *kind == ActorKind::Consumer)
            .map(|(name, _)| name.to_owned())
            .collect()
    }

    /// Returns every event that the actors printed, in order.
    pub(crate) fn all_events(&self) -> Vec<Value> {
        self.events.events()
    }

    /// Returns the suffix of the run's topic and group names.
    pub(crate) fn suffix(&self) -> &str {
        &self.suffix
    }

    /// Returns the events of `member`, `event` in order.
    pub(crate) fn events(&self, member: &str, event: &str) -> Vec<Value> {
        self.events
            .events()
            .into_iter()
            .filter(|line| line["member"] == member && line["event"] == event)
            .collect()
    }

    /// Returns the partitions that `member` printed at its `assignment` step labelled `label`.
    pub(crate) fn assignment(&self, member: &str, label: &str) -> Result<Vec<String>> {
        self.events(member, "assignment")
            .into_iter()
            .find(|line| line["label"] == label)
            .and_then(|line| line["partitions"].as_array().cloned())
            .map(|partitions| {
                partitions
                    .iter()
                    .filter_map(|partition| partition.as_str().map(str::to_owned))
                    .collect()
            })
            .ok_or_else(|| anyhow!("{member} printed no assignment {label}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_test_that_passes_without_replaying_fails() -> Result<()> {
        let started = Cluster::start(coordinator::controller()).await;
        let checked = check_replayed(started.map(drop));
        ensure!(
            checked
                .as_ref()
                .is_err_and(|error| error.to_string().contains("only 0 replayed")),
            "a test that never read its recording passed: {checked:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_handled_recording_error_does_not_count_as_a_replay() -> Result<()> {
        let mut cluster = Cluster::start(coordinator::controller()).await?;
        let directory = tempfile::tempdir()?;
        cluster.recording = directory.path().join("missing.jsonl");
        assert!(cluster.recording().await.is_err());
        let checked = check_replayed(Ok(()));
        assert!(checked.is_err_and(|error| error.to_string().contains("only 0 replayed")));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_test_that_fails_before_replaying_keeps_its_own_error() -> Result<()> {
        let failed = async {
            let _cluster = Cluster::start(coordinator::controller()).await?;
            bail!("the scenario failed first");
        };
        let checked = check_replayed(failed.await);
        ensure!(
            checked
                .as_ref()
                .is_err_and(|error| error.to_string() == "the scenario failed first"),
            "the test's own error was replaced: {checked:?}"
        );
        Ok(())
    }
}
