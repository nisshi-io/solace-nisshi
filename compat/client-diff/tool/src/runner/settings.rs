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

use std::{path::PathBuf, time::Duration};

use sha2::{Digest as _, Sha256};

use crate::runner::{Error, process};

pub(crate) const KAFKA_VERSION: &str = "3.9.1";
pub(crate) const SLF4J_VERSION: &str = "1.7.36";
pub(crate) const KAFKA_CLIENTS_SHA256: &str =
    "7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9";
pub(crate) const SLF4J_API_SHA256: &str =
    "d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0";
pub(crate) const KAFKA_IMAGE: &str =
    "apache/kafka:3.9.1@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed";
pub(crate) const JAVA_IMAGE: &str = "eclipse-temurin:17-jdk@sha256:7a0b2bc7e1372bb05ee361fb79e8a9e822df47343b8716253b3bbaa75060653e";
/// Builds rust-rdkafka's bundled librdkafka with its configure script and make, and runs the
/// driver that links it.
pub(crate) const RUST_IMAGE: &str =
    "rust:1.98-trixie@sha256:a8a5f0a1e5fe7dfe1d352591e4a1c7dd2c08fd70475cae872cf3458ba0df0546";
/// The toolchain that [`RUST_IMAGE`] holds. Without it, rustup reads the workspace's
/// `rust-toolchain.toml` and downloads another toolchain into the container on every build.
pub(crate) const RUST_IMAGE_TOOLCHAIN: &str = "1.98.1";
/// Installs confluent-kafka-python and runs the confluent driver's script. Its Python version
/// must be that of the wheels whose SHA-256s `driver-confluent/requirements.txt` pins, or pip
/// finds no wheel to install.
pub(crate) const PYTHON_IMAGE: &str =
    "python:3.13-slim@sha256:168d3a5d10f2152f8e8d77b6843ac82c22a846cfefeef7afdf9aa630404e82a7";

/// The time allowed for `id` to print this user's ids.
const ID_TIME: Duration = Duration::from_secs(10);

/// The broker that a run targets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Target {
    /// `apache/kafka:3.9.1` in a container.
    Kafka,
    /// A Nisshi broker on this machine.
    Nisshi,
}

impl Target {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Kafka => "kafka",
            Self::Nisshi => "nisshi",
        }
    }
}

/// The paths, names and addresses that every step of a run shares.
#[derive(Debug)]
pub(crate) struct Settings {
    /// The workspace.
    pub(crate) root: PathBuf,
    /// `compat/client-diff/`.
    pub(crate) here: PathBuf,
    /// `target/compat/client-diff/`: the jars, the compiled drivers and the results.
    pub(crate) work: PathBuf,
    /// The address of this machine as a container sees it.
    pub(crate) broker_host: String,
    /// The address that the containers' proxy listens on.
    pub(crate) proxy_bind: String,
    /// The `docker run` options that give a container this machine's network on Linux.
    pub(crate) docker_network: Vec<String>,
    /// The `docker run` options that run a container as this user, so that its files in the
    /// workspace stay removable.
    pub(crate) container_user: Vec<String>,
    /// A name of this workspace for its containers, so that two workspaces' runs on one
    /// machine don't stop each other's containers.
    instance: String,
}

impl Settings {
    /// Returns the settings for the workspace that holds this crate.
    pub(crate) async fn new(
        broker_host: Option<String>,
        proxy_bind: String,
    ) -> Result<Self, Error> {
        let here = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .map(PathBuf::from)
            .ok_or_else(|| Error::Run("the crate has no parent folder".to_owned()))?;
        let root = here
            .parent()
            .and_then(|compat| compat.parent())
            .map(PathBuf::from)
            .ok_or_else(|| Error::Run("compat/client-diff has no workspace".to_owned()))?;
        let instance: String = Sha256::digest(root.to_string_lossy().as_bytes())
            .iter()
            .take(4)
            .map(|byte| format!("{byte:02x}"))
            .collect();

        let user = format!(
            "{}:{}",
            process::stdout(process::command("id", &["-u"]), ID_TIME)
                .await?
                .trim(),
            process::stdout(process::command("id", &["-g"]), ID_TIME)
                .await?
                .trim()
        );
        let container_user = vec![
            "--user".to_owned(),
            user,
            "-e".to_owned(),
            "HOME=/tmp".to_owned(),
        ];
        // On Linux a container shares the host network, so it reaches this machine at
        // 127.0.0.1. Elsewhere Docker runs in a VM, and colima's VM reaches the host at
        // 192.168.5.2.
        let (docker_network, default_host) = if cfg!(target_os = "linux") {
            let mut network = vec!["--network".to_owned(), "host".to_owned()];
            network.extend(container_user.iter().cloned());
            (network, "127.0.0.1")
        } else {
            (Vec::new(), "192.168.5.2")
        };

        Ok(Self {
            work: root.join("target/compat/client-diff"),
            broker_host: broker_host.unwrap_or_else(|| default_host.to_owned()),
            proxy_bind,
            docker_network,
            container_user,
            instance,
            root,
            here,
        })
    }

    /// Returns the name of this workspace's container for `role`.
    pub(crate) fn container(&self, role: &str) -> String {
        format!("nisshi-client-diff-{role}-{}", self.instance)
    }

    /// Returns the folder of the compiled Java driver.
    pub(crate) fn java_classes(&self) -> PathBuf {
        self.work.join("driver-classes")
    }

    /// Returns the class path of the Java driver.
    pub(crate) fn java_class_path(&self) -> String {
        format!("{}:{}", self.java_classes().display(), self.kafka_jars())
    }

    /// Returns the class path of `kafka-clients` and `slf4j-api`.
    pub(crate) fn kafka_jars(&self) -> String {
        format!(
            "{}:{}",
            self.work
                .join(format!("kafka-clients-{KAFKA_VERSION}.jar"))
                .display(),
            self.work
                .join(format!("slf4j-api-{SLF4J_VERSION}.jar"))
                .display()
        )
    }

    /// Returns the folder of the driver `driver` in the work folder, which holds what its
    /// preparation makes.
    pub(crate) fn driver_work(&self, driver: &str) -> PathBuf {
        self.work.join(driver)
    }
}
