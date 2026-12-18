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

//! The steps before the first run: the jars, the drivers and the images.

use std::{fs, path::Path, time::Duration};

use sha2::{Digest as _, Sha256};

use crate::runner::{
    self, Error, docker, process,
    settings::{
        JAVA_IMAGE, KAFKA_CLIENTS_SHA256, KAFKA_VERSION, RUST_IMAGE, RUST_IMAGE_TOOLCHAIN,
        SLF4J_API_SHA256, SLF4J_VERSION, Settings,
    },
};

const FETCH_TIME: Duration = Duration::from_secs(300);
const CARGO_FETCH_TIME: Duration = Duration::from_secs(600);
const CARGO_BUILD_TIME: Duration = Duration::from_secs(900);
const JAVAC_TIME: Duration = Duration::from_secs(300);

/// Fetches `kafka-clients` and `slf4j-api` from Maven Central into the work folder, unless it
/// holds them, and fails unless each has the SHA-256 that this crate pins.
pub(crate) async fn fetch_jars(settings: &Settings) -> Result<(), Error> {
    fetch_jar(
        settings,
        &format!("org/apache/kafka/kafka-clients/{KAFKA_VERSION}"),
        &format!("kafka-clients-{KAFKA_VERSION}.jar"),
        KAFKA_CLIENTS_SHA256,
    )
    .await?;
    fetch_jar(
        settings,
        &format!("org/slf4j/slf4j-api/{SLF4J_VERSION}"),
        &format!("slf4j-api-{SLF4J_VERSION}.jar"),
        SLF4J_API_SHA256,
    )
    .await
}

async fn fetch_jar(
    settings: &Settings,
    folder: &str,
    jar: &str,
    sha256: &str,
) -> Result<(), Error> {
    let path = settings.work.join(jar);
    if !path.is_file() {
        create_folder(&settings.work)?;
        let part = settings.work.join(format!("{jar}.part"));
        process::check(
            process::command(
                "curl",
                &[
                    "--fail".to_owned(),
                    "--silent".to_owned(),
                    "--show-error".to_owned(),
                    "--location".to_owned(),
                    "--output".to_owned(),
                    part.to_string_lossy().into_owned(),
                    format!("https://repo1.maven.org/maven2/{folder}/{jar}"),
                ],
            ),
            FETCH_TIME,
            &format!("can't fetch {jar}"),
        )
        .await?;
        fs::rename(&part, &path).map_err(|source| Error::Io {
            path: path.clone(),
            source,
        })?;
    }
    let bytes = fs::read(&path).map_err(|source| Error::Io {
        path: path.clone(),
        source,
    })?;
    let digest: String = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    if digest != sha256 {
        return Err(Error::Run(format!(
            "{} does not have the pinned SHA-256 {sha256}; remove it to fetch it again",
            path.display()
        )));
    }
    Ok(())
}

/// Pulls each of `images` that this machine lacks.
pub(crate) async fn pull_images(images: &[&str]) -> Result<(), Error> {
    for image in images {
        docker::pull_if_missing(image).await?;
    }
    Ok(())
}

/// Compiles the Java driver in the Java image.
pub(crate) async fn compile_java_driver(settings: &Settings) -> Result<(), Error> {
    let classes = settings.java_classes();
    if classes.exists() {
        fs::remove_dir_all(&classes).map_err(|source| Error::Io {
            path: classes.clone(),
            source,
        })?;
    }
    create_folder(&classes)?;
    let root = settings.root.to_string_lossy().into_owned();
    let container = settings.container("build");
    let mut arguments = build_container(&container);
    arguments.extend(settings.docker_network.iter().cloned());
    arguments.extend([
        "-v".to_owned(),
        format!("{root}:{root}"),
        "-w".to_owned(),
        root,
        JAVA_IMAGE.to_owned(),
        "javac".to_owned(),
        "-nowarn".to_owned(),
        "-cp".to_owned(),
        settings.java_class_path(),
        "-d".to_owned(),
        classes.to_string_lossy().into_owned(),
        settings
            .here
            .join("driver/ScenarioDriver.java")
            .to_string_lossy()
            .into_owned(),
    ]);
    let compiled = process::check(
        process::command("docker", &arguments),
        JAVAC_TIME,
        "the Java driver does not compile",
    )
    .await;
    // A `docker run` that ran out of time leaves its container running.
    runner::first_error(compiled, docker::remove(&[&container]).await)
}

/// Returns the start of the `docker run` command of a build step: a container named
/// `container`, which the run removes by name when the step fails or runs out of time, with an
/// init process that passes a signal on to the build.
fn build_container(container: &str) -> Vec<String> {
    ["run", "--rm", "--init", "--name", container]
        .into_iter()
        .map(str::to_owned)
        .collect()
}

/// Builds the librdkafka driver in the Rust image: a Cargo workspace of its own, so that
/// rdkafka and the C toolchain stay out of Nisshi's. The container sees only the driver's
/// source, read-only, and the target folder and Cargo's downloads, which stay between runs, so
/// only the first build compiles librdkafka.
pub(crate) async fn build_librdkafka(settings: &Settings) -> Result<(), Error> {
    docker::pull_if_missing(RUST_IMAGE).await?;
    let source = settings
        .here
        .join("driver-rdkafka")
        .to_string_lossy()
        .into_owned();
    let target = settings.librdkafka_target();
    let cargo_home = settings.work.join("cargo-home");
    create_folder(&target)?;
    create_folder(&cargo_home)?;
    let (target, cargo_home) = (
        target.to_string_lossy().into_owned(),
        cargo_home.to_string_lossy().into_owned(),
    );
    let container = settings.container("build");
    let mut cargo = build_container(&container);
    cargo.extend(settings.docker_network.iter().cloned());
    cargo.extend(settings.container_user.iter().cloned());
    cargo.extend([
        "-v".to_owned(),
        format!("{source}:{source}:ro"),
        "-v".to_owned(),
        format!("{target}:{target}"),
        "-v".to_owned(),
        format!("{cargo_home}:{cargo_home}"),
        "-w".to_owned(),
        source,
        "-e".to_owned(),
        format!("CARGO_HOME={cargo_home}"),
        "-e".to_owned(),
        format!("CARGO_TARGET_DIR={target}"),
        "-e".to_owned(),
        format!("RUSTUP_TOOLCHAIN={RUST_IMAGE_TOOLCHAIN}"),
        RUST_IMAGE.to_owned(),
        "cargo".to_owned(),
    ]);
    let failure = format!(
        "librdkafka driver build failed (not a client difference). To build it alone: \
         `client-diff build-librdkafka`; to start over, remove {target} and {cargo_home}"
    );
    for (step, limit) in [("fetch", CARGO_FETCH_TIME), ("build", CARGO_BUILD_TIME)] {
        let mut arguments = cargo.clone();
        arguments.extend([step.to_owned(), "--locked".to_owned()]);
        let built = process::check(process::command("docker", &arguments), limit, &failure).await;
        // A `docker run` that ran out of time leaves its container running, and the build in
        // it would hold Cargo's lock on the target folder.
        runner::first_error(built, docker::remove(&[&container]).await)?;
    }
    Ok(())
}

pub(crate) fn create_folder(path: &Path) -> Result<(), Error> {
    fs::create_dir_all(path).map_err(|source| Error::Io {
        path: path.to_owned(),
        source,
    })
}
