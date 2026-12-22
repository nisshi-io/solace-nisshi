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

use serde::Deserialize;

use crate::{
    files,
    runner::{
        DriverImage, Error, docker, first_error,
        preparation::{build_container, create_folder},
        process,
        settings::{RUST_IMAGE_TOOLCHAIN, Settings},
    },
};

const CARGO_FETCH_TIME: Duration = Duration::from_secs(600);
const CARGO_BUILD_TIME: Duration = Duration::from_secs(900);
const PIP_INSTALL_TIME: Duration = Duration::from_secs(600);

/// The file of a pip installation that records what pip installed it from: the image and the
/// requirements.
const INSTALLED_FROM: &str = "installed-from.txt";

/// How `client-diff run` makes a driver in a container ready to run: the `prepare` of its
/// driver in `drivers.json`. Each preparation keeps what it makes in the driver's folder of
/// the work folder, which every driver's container mounts.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum Preparation {
    /// Builds the driver's Cargo workspace, which holds a `Cargo.lock`.
    CargoBuild,
    /// Installs the driver's `requirements.txt`, which pins each wheel by its SHA-256.
    PipInstall,
}

/// A driver that a preparation makes ready.
#[derive(Debug)]
pub(crate) struct PreparedDriver<'a> {
    /// The driver's name in `drivers.json`, which names its folder in the work folder.
    pub(crate) name: &'a str,
    /// The image that prepares and runs the driver.
    pub(crate) image: DriverImage,
    /// The driver's source folder, an absolute path.
    pub(crate) source: PathBuf,
}

impl Preparation {
    /// Makes `driver` ready to run, in a build container that it removes by name first, so
    /// that a container of a stopped preparation does not keep it from starting.
    pub(crate) async fn run(
        self,
        settings: &Settings,
        driver: &PreparedDriver<'_>,
    ) -> Result<(), Error> {
        docker::remove(&[&settings.container("build")]).await?;
        match self {
            Self::CargoBuild => cargo_build(settings, driver).await,
            Self::PipInstall => pip_install(settings, driver).await,
        }
    }

    /// Returns the `docker run` options that a container of `driver` needs to run it, beside
    /// the work folder, which it mounts read-write.
    pub(crate) fn run_options(
        self,
        settings: &Settings,
        driver: &PreparedDriver<'_>,
    ) -> Vec<String> {
        match self {
            // The binary is in the work folder.
            Self::CargoBuild => Vec::new(),
            Self::PipInstall => {
                let source = driver.source.to_string_lossy().into_owned();
                let packages = packages(settings, driver).to_string_lossy().into_owned();
                vec![
                    "-v".to_owned(),
                    format!("{source}:{source}:ro"),
                    // The driver only reads the packages, which this mount keeps it from
                    // changing, although they are in the work folder.
                    "-v".to_owned(),
                    format!("{packages}:{packages}:ro"),
                    "-e".to_owned(),
                    format!("PYTHONPATH={packages}"),
                    // The source is read-only, so Python must not write its bytecode there.
                    "-e".to_owned(),
                    "PYTHONDONTWRITEBYTECODE=1".to_owned(),
                ]
            }
        }
    }
}

/// Returns the folder of the packages that pip installs for `driver`.
fn packages(settings: &Settings, driver: &PreparedDriver<'_>) -> PathBuf {
    settings.driver_work(driver.name).join("packages")
}

/// Builds the driver's own Cargo workspace, so that its dependencies and their C toolchain
/// stay out of Nisshi's. The container sees only the source, read-only, and the target folder
/// and Cargo's downloads, which stay between runs, so only the first build compiles the
/// dependencies.
async fn cargo_build(settings: &Settings, driver: &PreparedDriver<'_>) -> Result<(), Error> {
    docker::pull_if_missing(driver.image.reference()).await?;
    let work = settings.driver_work(driver.name);
    let target = work.join("target");
    let cargo_home = work.join("cargo-home");
    create_folder(&target)?;
    create_folder(&cargo_home)?;
    let (source, target, cargo_home) = (
        driver.source.to_string_lossy().into_owned(),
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
        driver.image.reference().to_owned(),
        "cargo".to_owned(),
    ]);
    let failure = format!(
        "{} driver build failed (not a client difference). To build it alone: `client-diff \
         prepare {}`; to start over, remove {}",
        driver.name,
        driver.name,
        work.display()
    );
    for (step, limit) in [("fetch", CARGO_FETCH_TIME), ("build", CARGO_BUILD_TIME)] {
        let mut arguments = cargo.clone();
        arguments.extend([step.to_owned(), "--locked".to_owned()]);
        let built = process::check(process::command("docker", &arguments), limit, &failure).await;
        // A `docker run` that ran out of time leaves its container running, and the build in
        // it would hold Cargo's lock on the target folder.
        first_error(built, docker::remove(&[&container]).await)?;
    }
    Ok(())
}

/// Installs the driver's `requirements.txt` with pip, unless the driver's folder holds an
/// installation from the same image and requirements. pip installs only wheels whose SHA-256
/// the requirements pin, and builds nothing from source.
async fn pip_install(settings: &Settings, driver: &PreparedDriver<'_>) -> Result<(), Error> {
    let requirements = driver.source.join("requirements.txt");
    let installed_from = installed_from(driver.image, &files::read_text(&requirements)?);
    let work = settings.driver_work(driver.name);
    let record = work.join(INSTALLED_FROM);
    if is_installed_from(&record, &installed_from) {
        return Ok(());
    }

    docker::pull_if_missing(driver.image.reference()).await?;
    // An installation from other requirements, or one that pip did not finish, has no record
    // of these requirements, and pip would add to it instead of replacing it.
    if work.exists() {
        fs::remove_dir_all(&work).map_err(|source| Error::Io {
            path: work.clone(),
            source,
        })?;
    }
    create_folder(&work)?;
    let (source, work_text) = (
        driver.source.to_string_lossy().into_owned(),
        work.to_string_lossy().into_owned(),
    );
    let container = settings.container("build");
    let mut pip = build_container(&container);
    pip.extend(settings.docker_network.iter().cloned());
    pip.extend(settings.container_user.iter().cloned());
    pip.extend([
        "-v".to_owned(),
        format!("{source}:{source}:ro"),
        "-v".to_owned(),
        format!("{work_text}:{work_text}"),
        driver.image.reference().to_owned(),
        "pip".to_owned(),
        "install".to_owned(),
        "--quiet".to_owned(),
        "--disable-pip-version-check".to_owned(),
        "--no-cache-dir".to_owned(),
        "--require-hashes".to_owned(),
        "--only-binary".to_owned(),
        ":all:".to_owned(),
        "--target".to_owned(),
        packages(settings, driver).to_string_lossy().into_owned(),
        "--requirement".to_owned(),
        requirements.to_string_lossy().into_owned(),
    ]);
    let installed = process::check(
        process::command("docker", &pip),
        PIP_INSTALL_TIME,
        &format!(
            "{} driver install failed (not a client difference). To install it alone: \
             `client-diff prepare {}`; to start over, remove {work_text}",
            driver.name, driver.name
        ),
    )
    .await;
    // A `docker run` that ran out of time leaves its container running.
    first_error(installed, docker::remove(&[&container]).await)?;
    fs::write(&record, installed_from).map_err(|source| Error::Io {
        path: record,
        source,
    })
}

/// Returns the record of a pip installation from the requirements `requirements` in `image`.
fn installed_from(image: DriverImage, requirements: &str) -> String {
    format!("{}\n{requirements}", image.reference())
}

/// Returns whether the installation record `record` exists and holds `installed_from`.
fn is_installed_from(record: &Path, installed_from: &str) -> bool {
    fs::read_to_string(record).is_ok_and(|text| text == installed_from)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REQUIREMENTS: &str = "confluent-kafka==2.16.2\n";

    async fn settings() -> Settings {
        Settings::new(None, "127.0.0.1".to_owned()).await.unwrap()
    }

    fn driver() -> PreparedDriver<'static> {
        PreparedDriver {
            name: "confluent",
            image: DriverImage::Python,
            source: PathBuf::from("/source/driver-confluent"),
        }
    }

    #[test]
    fn an_installation_from_the_same_image_and_requirements_is_installed() {
        let folder = tempfile::tempdir().unwrap();
        let record = folder.path().join(INSTALLED_FROM);
        let wanted = installed_from(DriverImage::Python, REQUIREMENTS);
        fs::write(&record, &wanted).unwrap();
        assert!(is_installed_from(&record, &wanted));
    }

    #[test]
    fn an_installation_from_other_requirements_is_not_installed() {
        let folder = tempfile::tempdir().unwrap();
        let record = folder.path().join(INSTALLED_FROM);
        fs::write(
            &record,
            installed_from(DriverImage::Python, "confluent-kafka==2.16.1\n"),
        )
        .unwrap();
        assert!(!is_installed_from(
            &record,
            &installed_from(DriverImage::Python, REQUIREMENTS)
        ));
    }

    #[test]
    fn an_installation_in_another_image_is_not_installed() {
        let folder = tempfile::tempdir().unwrap();
        let record = folder.path().join(INSTALLED_FROM);
        fs::write(&record, installed_from(DriverImage::Rust, REQUIREMENTS)).unwrap();
        assert!(!is_installed_from(
            &record,
            &installed_from(DriverImage::Python, REQUIREMENTS)
        ));
    }

    #[test]
    fn an_installation_without_a_record_is_not_installed() {
        let folder = tempfile::tempdir().unwrap();
        // pip did not finish, so the folder holds packages without a record.
        assert!(!is_installed_from(
            &folder.path().join(INSTALLED_FROM),
            &installed_from(DriverImage::Python, REQUIREMENTS)
        ));
    }

    #[tokio::test]
    async fn a_pip_driver_reads_its_source_and_its_packages_read_only() {
        let settings = settings().await;
        let packages = settings.driver_work("confluent").join("packages");
        let packages = packages.display();
        assert_eq!(
            Preparation::PipInstall.run_options(&settings, &driver()),
            [
                "-v".to_owned(),
                "/source/driver-confluent:/source/driver-confluent:ro".to_owned(),
                "-v".to_owned(),
                format!("{packages}:{packages}:ro"),
                "-e".to_owned(),
                format!("PYTHONPATH={packages}"),
                "-e".to_owned(),
                "PYTHONDONTWRITEBYTECODE=1".to_owned(),
            ]
        );
    }

    #[tokio::test]
    async fn a_cargo_driver_needs_only_the_work_folder() {
        let settings = settings().await;
        assert!(
            Preparation::CargoBuild
                .run_options(&settings, &driver())
                .is_empty()
        );
    }

    #[test]
    fn drivers_json_names_a_preparation_in_kebab_case() {
        let preparation: Preparation = serde_json::from_str("\"pip-install\"").unwrap();
        assert_eq!(preparation, Preparation::PipInstall);
    }
}
