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
    net::SocketAddr,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use anyhow::{Result, anyhow, bail};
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
use tempfile::TempDir;
use tokio::{
    net::TcpListener,
    task::JoinHandle,
    time::{Instant, timeout},
};
use tokio_util::sync::CancellationToken;
use url::Url;

use super::{
    observed::{Observations, Observed},
    producer::WireProducer,
    recording::Recording,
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
    folder: TempDir,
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

        let folder = tempfile::tempdir()?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_addr = listener.local_addr()?;
        let proxy_url = Url::parse(&format!("tcp://{proxy_addr}"))?;
        let proxy_cancellation = CancellationToken::new();
        let proxy = Proxy::new(
            proxy_url.clone(),
            proxy_url,
            Url::parse(&format!("tcp://{broker_addr}"))?,
        )
        .record(Some(folder.path().join("recording.jsonl")))
        .cancellation(proxy_cancellation.clone());
        let proxy = tokio::spawn(async move { proxy.serve(listener).await });

        Ok(Self {
            broker,
            broker_addr,
            proxy,
            proxy_addr,
            proxy_cancellation,
            outage,
            observations,
            folder,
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
        let run = Run::parse(
            scenario,
            self.proxy_addr.to_string(),
            alphanumeric_string(10).to_lowercase(),
            Arc::clone(&barriers) as Arc<dyn Barriers>,
            Arc::clone(&events) as Arc<dyn nisshi_client_scenario::Events>,
        )?;

        Ok(ScenarioRun {
            run: Arc::new(run),
            barriers,
            events,
            producer: Arc::new(WireProducer::new(self.broker_addr)),
        })
    }

    /// Stops the proxy, which writes every request and response it has queued, and returns its
    /// recording.
    pub(crate) async fn recording(&mut self) -> Result<Recording> {
        self.proxy_cancellation.cancel();
        timeout(HANG_GUARD, &mut self.proxy)
            .await
            .map_err(|_| anyhow!("the proxy did not stop"))???;
        Recording::read(&self.folder.path().join("recording.jsonl"))
    }
}

/// A scenario with every actor in this process, its barriers, and the events of its actors.
pub(crate) struct ScenarioRun {
    run: Arc<Run>,
    pub(crate) barriers: Arc<MemoryBarriers>,
    events: Arc<CollectedEvents>,
    producer: Arc<dyn Producer>,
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

    /// Runs every actor of the scenario to its end.
    pub(crate) async fn run(&self) -> Result<()> {
        self.start().await?
    }

    /// Waits until every party reached the barrier `name`, and fails if an actor failed first.
    pub(crate) async fn all_reached(&self, name: &str) -> Result<()> {
        if self
            .barriers
            .all_reached(name, self.run.barrier_parties(name), HANG_GUARD)
            .await
        {
            Ok(())
        } else {
            bail!("not every actor reached the barrier {name}")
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
