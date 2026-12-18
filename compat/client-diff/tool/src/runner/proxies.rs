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

use std::{
    fs::File,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use nisshi_proxy::Proxy;
use tokio::{
    net::TcpListener,
    task::{self, JoinHandle},
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use tracing_subscriber::fmt::MakeWriter;
use url::Url;

use crate::runner::{Error, process, settings::Settings};

/// The two recording proxies of one run, in this process. A driver in a container connects to
/// the `java` one, and a driver on this machine to the `host` one, because each advertises an
/// address that only its own side reaches.
#[derive(Debug)]
pub(crate) struct Proxies {
    pub(crate) java_port: u16,
    pub(crate) host_port: u16,
    cancellation: CancellationToken,
    /// The ids of this value's tasks, which `registry` holds.
    tasks: Vec<task::Id>,
    registry: ProxyRegistry,
    log: RunLog,
    /// The folder of the run, which holds the recordings and `proxies.log`.
    out: PathBuf,
}

impl Proxies {
    /// Starts the proxies to the broker on `broker_port`. They record into `trace-java.jsonl`
    /// and `trace-host.jsonl` in `out`, and log into `proxies.log` there. `registry` holds
    /// their tasks until [`Proxies::stop`] takes them, so that
    /// [`ProxyRegistry::drain`] stops the proxies of a dropped value too.
    pub(crate) async fn start(
        settings: &Settings,
        broker_port: u16,
        out: &Path,
        log: &RunLog,
        registry: &ProxyRegistry,
    ) -> Result<Self, Error> {
        log.write_to(Some(process::create(&out.join("proxies.log"))?));
        let origin = url(&format!("tcp://127.0.0.1:{broker_port}"))?;
        let mut proxies = Self {
            java_port: 0,
            host_port: 0,
            cancellation: registry.cancellation.child_token(),
            tasks: Vec::new(),
            registry: registry.clone(),
            log: log.clone(),
            out: out.to_owned(),
        };
        proxies.java_port = proxies
            .start_one(
                "java",
                &settings.proxy_bind,
                &settings.broker_host,
                &origin,
                out,
            )
            .await?;
        proxies.host_port = proxies
            .start_one("host", "127.0.0.1", "127.0.0.1", &origin, out)
            .await?;
        Ok(proxies)
    }

    /// Starts the proxy `side` on a free port of `bind`, which advertises that port on
    /// `advertised_host`, and returns the port.
    async fn start_one(
        &mut self,
        side: &'static str,
        bind: &str,
        advertised_host: &str,
        origin: &Url,
        out: &Path,
    ) -> Result<u16, Error> {
        let listener = TcpListener::bind((bind, 0)).await.map_err(|source| {
            Error::Run(format!("the {side} proxy can't listen on {bind}: {source}"))
        })?;
        let address = listener
            .local_addr()
            .map_err(|source| Error::Run(format!("the {side} proxy has no address: {source}")))?;
        let proxy = Proxy::new(
            url(&format!("tcp://{address}"))?,
            url(&format!("tcp://{advertised_host}:{}", address.port()))?,
            origin.clone(),
        )
        .record(Some(out.join(format!("trace-{side}.jsonl"))))
        .cancellation(self.cancellation.clone());
        let task = tokio::spawn(
            async move { proxy.serve(listener).await }
                .instrument(tracing::error_span!("proxy", side)),
        );
        self.tasks.push(task.id());
        self.registry.add(side, task);
        Ok(address.port())
    }

    /// Stops the proxies, which write each queued line of their recordings first, and waits at
    /// most `limit` for them to end. Fails when a proxy stopped with an error before, because
    /// the drivers of its run then waited for it until their time ran out, or when one is
    /// still running at `limit`, which it then aborts, because its recording may lack lines.
    pub(crate) async fn stop(self, limit: Duration) -> Result<(), Error> {
        self.cancellation.cancel();
        let deadline = tokio::time::Instant::now() + limit;
        let mut failures = Vec::new();
        let mut taken = Taken {
            registry: &self.registry,
            tasks: self.registry.take(&self.tasks),
        };
        while let Some((side, task)) = taken.tasks.first_mut() {
            let side = *side;
            let ended = tokio::time::timeout_at(deadline, task).await;
            let (_, task) = taken.tasks.remove(0);
            match ended {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(error))) => {
                    tracing::error!(side, %error, "the proxy failed");
                    failures.push(format!("the {side} proxy failed: {error}"));
                }
                Ok(Err(error)) => {
                    tracing::error!(side, %error, "the proxy's task failed");
                    failures.push(format!("the {side} proxy's task failed: {error}"));
                }
                Err(_) => {
                    task.abort();
                    tracing::error!(side, "the proxy did not end");
                    failures.push(format!(
                        "the {side} proxy did not end in {}s",
                        limit.as_secs()
                    ));
                }
            }
        }
        self.log.write_to(None);
        if failures.is_empty() {
            Ok(())
        } else {
            Err(Error::Run(format!(
                "{}; see {}",
                failures.join("; "),
                self.out.join("proxies.log").display()
            )))
        }
    }
}

/// The proxies that one `client-diff run` has started and not stopped, so that the run can
/// stop them after it drops their [`Proxies`]: when a signal stops the run, or when a proxy
/// fails to start after the other one started.
#[derive(Clone, Debug, Default)]
pub(crate) struct ProxyRegistry {
    /// The parent of each proxy's cancellation token.
    cancellation: CancellationToken,
    tasks: Arc<Mutex<Vec<ProxyTask>>>,
}

type ProxyTask = (&'static str, JoinHandle<Result<(), nisshi_proxy::Error>>);

/// The tasks that [`Proxies::stop`] took from `registry` and has not yet seen end. Dropping it
/// puts them back, so that [`ProxyRegistry::drain`] waits for them when a signal drops the
/// stop.
struct Taken<'a> {
    registry: &'a ProxyRegistry,
    tasks: Vec<ProxyTask>,
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        for (side, task) in self.tasks.drain(..) {
            self.registry.add(side, task);
        }
    }
}

impl ProxyRegistry {
    fn add(&self, side: &'static str, task: JoinHandle<Result<(), nisshi_proxy::Error>>) {
        self.tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((side, task));
    }

    /// Removes the tasks `ids`, and returns them.
    fn take(&self, ids: &[task::Id]) -> Vec<ProxyTask> {
        let mut tasks = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
        let (taken, kept) = tasks
            .drain(..)
            .partition(|(_, task)| ids.contains(&task.id()));
        *tasks = kept;
        taken
    }

    /// Cancels every proxy, and waits at most `limit` for the proxies that no [`Proxies::stop`]
    /// took to write their recordings and end. Fails when one is still running then.
    pub(crate) async fn drain(&self, limit: Duration) -> Result<(), Error> {
        self.cancellation.cancel();
        let tasks: Vec<ProxyTask> = self
            .tasks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .collect();
        let sides: Vec<&str> = tasks.iter().map(|(side, _)| *side).collect();
        let ended = tokio::time::timeout(limit, async {
            for (_, task) in tasks {
                _ = task.await;
            }
        })
        .await;
        ended.map_err(|_| {
            Error::Run(format!(
                "the proxies {} did not end in {}s",
                sides.join(", "),
                limit.as_secs()
            ))
        })
    }
}

fn url(text: &str) -> Result<Url, Error> {
    Url::parse(text).map_err(|error| Error::Run(format!("{text} is not a URL: {error}")))
}

/// The file that this process's log goes to: the `proxies.log` of the run whose proxies are
/// running, or none between runs, when the log is dropped. It is a writer for a `tracing`
/// subscriber, and holds one file, so one run's proxies run at a time.
#[derive(Clone, Debug, Default)]
pub struct RunLog(Arc<Mutex<Option<File>>>);

impl RunLog {
    fn write_to(&self, file: Option<File>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = file;
    }
}

impl Write for RunLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            Some(file) => file.write(buf),
            None => Ok(buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            Some(file) => file.flush(),
            None => Ok(()),
        }
    }
}

impl<'a> MakeWriter<'a> for RunLog {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[tokio::test]
    async fn abandoned_proxies_stop_when_drained() {
        // A broker that accepts each connection and never answers, so that a proxy waits for
        // its origin until it is cancelled.
        let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let broker_port = broker.local_addr().unwrap().port();
        let silent_broker = tokio::spawn(async move {
            let mut connections = Vec::new();
            while let Ok((connection, _)) = broker.accept().await {
                connections.push(connection);
            }
        });
        let settings = Settings::new(None, "127.0.0.1".to_owned()).await.unwrap();
        let out = tempfile::tempdir().unwrap();
        let registry = ProxyRegistry::default();
        let proxies = Proxies::start(
            &settings,
            broker_port,
            out.path(),
            &RunLog::default(),
            &registry,
        )
        .await
        .unwrap();
        let ports = [proxies.java_port, proxies.host_port];
        assert_eq!(registry.tasks.lock().unwrap().len(), 2);

        drop(proxies);

        assert_matches!(registry.drain(Duration::from_secs(5)).await, Ok(()));
        assert!(registry.tasks.lock().unwrap().is_empty());
        for port in ports {
            assert_matches!(
                tokio::net::TcpStream::connect(("127.0.0.1", port)).await,
                Err(_),
                "the proxy on {port} still accepts connections"
            );
        }
        silent_broker.abort();
    }

    #[tokio::test]
    async fn a_stop_aborts_a_proxy_that_does_not_end_in_time() {
        let registry = ProxyRegistry::default();
        // A proxy that ignores its cancellation, and holds `alive` until it ends.
        let (alive, ended) = tokio::sync::oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _alive = alive;
            std::future::pending::<Result<(), nisshi_proxy::Error>>().await
        });
        let proxies = Proxies {
            java_port: 0,
            host_port: 0,
            cancellation: registry.cancellation.child_token(),
            tasks: vec![task.id()],
            registry: registry.clone(),
            log: RunLog::default(),
            out: PathBuf::new(),
        };
        registry.add("java", task);

        let stopped = tokio::time::timeout(
            Duration::from_secs(5),
            proxies.stop(Duration::from_millis(10)),
        )
        .await
        .expect("the stop did not end");

        assert_matches!(
            stopped,
            Err(Error::Run(message)) if message.starts_with("the java proxy did not end in 0s")
        );
        assert!(registry.tasks.lock().unwrap().is_empty());
        // The stop aborted the proxy, which dropped its sender.
        let ended = tokio::time::timeout(Duration::from_secs(1), ended)
            .await
            .expect("the proxy still runs after the stop");
        assert!(ended.is_err(), "the proxy sent instead of ending");
    }

    #[tokio::test]
    async fn a_stop_that_is_dropped_leaves_its_proxies_to_drain() {
        let registry = ProxyRegistry::default();
        // A proxy that has yet to write its recording when the stop waits for it.
        let task = tokio::spawn(std::future::pending::<Result<(), nisshi_proxy::Error>>());
        let proxies = Proxies {
            java_port: 0,
            host_port: 0,
            cancellation: registry.cancellation.child_token(),
            tasks: vec![task.id()],
            registry: registry.clone(),
            log: RunLog::default(),
            out: PathBuf::new(),
        };
        registry.add("java", task);

        // A signal drops the stop while it waits for the proxy.
        assert_matches!(
            tokio::time::timeout(
                Duration::from_millis(10),
                proxies.stop(Duration::from_secs(60))
            )
            .await,
            Err(_)
        );

        let tasks = registry.tasks.lock().unwrap().len();
        assert_eq!(tasks, 1);
        assert_matches!(
            registry.drain(Duration::from_millis(10)).await,
            Err(Error::Run(message)) if message == "the proxies java did not end in 0s"
        );
    }
}
