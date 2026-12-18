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
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use tokio::{net::TcpStream, process::Child, time::Instant};

use crate::runner::{
    Error, docker, process,
    settings::{KAFKA_IMAGE, Settings, Target},
};

/// The time allowed for a broker to start.
const START_TIME: Duration = Duration::from_secs(60);

/// The number of lines at the end of a broker's log that an error about its start shows.
const LOG_LINES: usize = 30;

/// The broker of a run: `apache/kafka:3.9.1` in a container, or a Nisshi broker on this
/// machine. The Nisshi broker writes its log to `broker.log` in the results folder, and
/// [`remove_kafka`] copies Kafka's there.
#[derive(Debug)]
pub(crate) enum Broker {
    Kafka { container: String },
    Nisshi { process: Child, log: PathBuf },
}

impl Broker {
    /// Starts the broker of `target` on `port`, without waiting for it to serve.
    pub(crate) async fn launch(
        settings: &Settings,
        target: Target,
        port: u16,
        storage_engine: &str,
        results: &Path,
    ) -> Result<Self, Error> {
        match target {
            Target::Kafka => {
                let container = settings.container("kafka");
                let mut arguments = vec![
                    "run".to_owned(),
                    "-d".to_owned(),
                    "--name".to_owned(),
                    container.clone(),
                    "-p".to_owned(),
                    format!("127.0.0.1:{port}:{port}"),
                ];
                for variable in [
                    "KAFKA_NODE_ID=1".to_owned(),
                    "KAFKA_PROCESS_ROLES=broker,controller".to_owned(),
                    format!("KAFKA_LISTENERS=PLAINTEXT://:{port},CONTROLLER://:19093"),
                    format!("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:{port}"),
                    "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER".to_owned(),
                    "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"
                        .to_owned(),
                    "KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:19093".to_owned(),
                    "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1".to_owned(),
                    "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1".to_owned(),
                    "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1".to_owned(),
                    "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0".to_owned(),
                ] {
                    arguments.push("-e".to_owned());
                    arguments.push(variable);
                }
                arguments.push(KAFKA_IMAGE.to_owned());
                _ = process::stdout(process::command("docker", &arguments), docker::COMMAND_TIME)
                    .await?;
                Ok(Self::Kafka { container })
            }
            Target::Nisshi => {
                let log = results.join("broker.log");
                let stdout = process::create(&log)?;
                let stderr = stdout.try_clone().map_err(|source| Error::Io {
                    path: log.clone(),
                    source,
                })?;
                let mut command = process::command(
                    &settings.root.join("target/debug/nisshi").to_string_lossy(),
                    &[
                        "broker".to_owned(),
                        format!("--storage-engine={storage_engine}"),
                        format!("--listener-url=tcp://127.0.0.1:{port}"),
                        format!("--advertised-listener-url=tcp://127.0.0.1:{port}"),
                        // As KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 sets it for Kafka, so that
                        // a group's first rebalance takes as long on both brokers.
                        "--group-initial-rebalance-delay=0s".to_owned(),
                    ],
                );
                _ = command.stdout(stdout).stderr(stderr);
                Ok(Self::Nisshi {
                    process: process::spawn(&mut command)?,
                    log,
                })
            }
        }
    }

    /// Waits until the broker serves on `port`, and fails with the end of its log when it
    /// exits first or does not serve in time.
    pub(crate) async fn wait_until_serving(&mut self, port: u16) -> Result<(), Error> {
        let deadline = Instant::now() + START_TIME;
        while Instant::now() < deadline {
            if self.is_serving(port).await? {
                return Ok(());
            }
            if let Self::Nisshi { process, log } = self
                && let Ok(Some(status)) = process.try_wait()
            {
                return Err(Error::Run(format!(
                    "the Nisshi broker exited with {status} before it listened on \
                     127.0.0.1:{port}; the end of {}:\n{}",
                    log.display(),
                    end_of(&fs::read_to_string(&*log).unwrap_or_default())
                )));
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let (name, log) = match self {
            Self::Kafka { container } => {
                ("Kafka", docker::logs(container).await.unwrap_or_default())
            }
            Self::Nisshi { log, .. } => (
                "the Nisshi broker",
                fs::read_to_string(&*log).unwrap_or_default(),
            ),
        };
        Err(Error::Run(format!(
            "{name} did not serve on 127.0.0.1:{port} in {}s; the end of its log, which \
             broker.log in the results folder holds:\n{}",
            START_TIME.as_secs(),
            end_of(&log)
        )))
    }

    async fn is_serving(&self, port: u16) -> Result<bool, Error> {
        if TcpStream::connect(("127.0.0.1", port)).await.is_err() {
            return Ok(false);
        }
        Ok(match self {
            // Kafka listens on its port before it can serve a request, so the run waits for
            // the line that Kafka logs once it serves.
            Self::Kafka { container } => docker::logs(container)
                .await?
                .contains("Kafka Server started"),
            Self::Nisshi { .. } => true,
        })
    }

    /// Stops a Nisshi broker. [`remove_kafka`] stops Kafka's container.
    pub(crate) async fn stop(self) {
        if let Self::Nisshi { mut process, .. } = self {
            process::stop(&mut process).await;
        }
    }
}

/// Saves the log of this workspace's Kafka container, if Docker gives it, to `broker.log` in
/// `results`, and removes the container. The removal does not depend on the log, so that a
/// Docker that fails to give the log still removes the container.
pub(crate) async fn remove_kafka(settings: &Settings, results: Option<&Path>) -> Result<(), Error> {
    let container = settings.container("kafka");
    if let Some(results) = results
        && results.is_dir()
        && let Ok(log) = docker::logs(&container).await
    {
        _ = fs::write(results.join("broker.log"), log);
    }
    docker::remove(&[&container]).await
}

fn end_of(log: &str) -> String {
    let lines: Vec<&str> = log.lines().collect();
    lines[lines.len().saturating_sub(LOG_LINES)..].join("\n")
}
