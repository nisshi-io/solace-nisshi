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

//! Runs each client-diff scenario with each driver of `drivers.json`, behind two recording
//! proxies in this process, against `apache/kafka:3.9.1` or a Nisshi broker, and compares the
//! runs. `compat/client-diff/README.md` describes the scenarios, the runs and the output.

mod broker;
mod docker;
mod driver_image;
mod driver_preparation;
mod error;
mod oracle;
mod preparation;
mod process;
mod proxies;
pub(crate) mod scenario_file;
pub(crate) mod settings;
mod worktree_lock;

use std::{
    collections::{BTreeMap, BTreeSet},
    fs, io,
    path::{Component, Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

pub(crate) use driver_image::DriverImage;
pub(crate) use driver_preparation::Preparation;
pub use error::Error;
pub use proxies::RunLog;
pub use settings::Target;

use crate::{
    Drivers, Report, ReportOptions,
    drivers::{Driver, JAVA_DRIVER, Place},
    files,
    runner::{
        broker::Broker,
        driver_preparation::PreparedDriver,
        preparation::create_folder,
        proxies::{Proxies, ProxyRegistry},
        scenario_file::{Actors, ScenarioFile},
        settings::{JAVA_IMAGE, KAFKA_IMAGE, Settings},
        worktree_lock::WorktreeLock,
    },
};

/// The time allowed for a container to connect to the containers' proxy.
const PROBE_TIME: Duration = Duration::from_secs(5);

/// The time allowed for the proxies of a run to write their recordings and end, when the run
/// stops them, or when a stopped or failed run leaves them.
const PROXY_DRAIN_TIME: Duration = Duration::from_secs(10);

/// The inputs of [`run`].
#[derive(Debug)]
pub struct RunOptions {
    pub target: Target,
    /// The scenarios to run, or none for every scenario in `compat/client-diff/scenarios/`.
    pub scenarios: Vec<PathBuf>,
    /// The names of the runs of `drivers.json` to run, or none for every run.
    pub runs: Vec<String>,
    /// The address of this machine as a container sees it, or none for the platform's
    /// default.
    pub broker_host: Option<String>,
    /// The address that the containers' proxy listens on.
    pub proxy_bind: String,
    /// The storage engine URL of the Nisshi broker.
    pub storage_engine: String,
    /// The time allowed for one run of one scenario.
    pub run_time: Duration,
}

/// Prepares the driver `name` of `drivers.json` alone, as `client-diff run` does before its
/// runs: builds it, or installs its packages.
pub async fn prepare(name: &str) -> Result<(), Error> {
    check_tools(&["docker"])?;
    let settings = Settings::new(None, String::new()).await?;
    let _lock = WorktreeLock::acquire(&settings.work, &format!("client-diff prepare {name}"))?;
    let drivers = Drivers::read(&settings.here.join("drivers.json"))?;
    let Some((preparation, driver)) = prepared_driver(&settings, name, drivers.driver(name)?)?
    else {
        return Err(Error::Run(format!(
            "drivers.json gives {name} nothing to prepare"
        )));
    };
    let outcome = tokio::select! {
        outcome = preparation.run(&settings, &driver) => outcome,
        signal = shutdown_signal() => {
            exit_on_next_signal();
            Err(Error::Run(format!("stopped by {signal}")))
        }
    };
    first_error(
        outcome,
        docker::remove(&[&settings.container("build")]).await,
    )
}

/// Regenerates `nisshi-sans-io/tests/it/assignor/java-assignments.txt` with Apache Kafka's
/// client assignors, and returns a line that names the file, with its number of cases.
pub async fn assignor_oracle() -> Result<String, Error> {
    check_tools(&["docker", "curl"])?;
    let settings = Settings::new(None, String::new()).await?;
    let outcome = tokio::select! {
        outcome = regenerate_assignments(&settings) => outcome,
        signal = shutdown_signal() => {
            exit_on_next_signal();
            Err(Error::Run(format!("stopped by {signal}")))
        }
    };
    // Only the oracle's container: a scenario run of this workspace may be running.
    let outcome = first_error(
        outcome,
        docker::remove(&[&settings.container("oracle")]).await,
    );
    if outcome.is_err() {
        oracle::remove_partial_output(&settings);
    }
    outcome
}

async fn regenerate_assignments(settings: &Settings) -> Result<String, Error> {
    preparation::fetch_jars(settings).await?;
    preparation::pull_images(&[JAVA_IMAGE]).await?;
    oracle::regenerate(settings).await
}

/// Runs each scenario of `options` with each selected run, compares the runs, and writes the
/// report to `report.txt` in the results folder, `target/compat/client-diff/TARGET/`, which
/// the run empties first.
///
/// The report of a run, and the outcome of the cleanup after it: the proxies that the run
/// started and its containers.
#[derive(Debug)]
pub struct Finished {
    pub report: Report,
    pub cleanup: Result<(), Error>,
}

/// Returns the report and the outcome of the cleanup after it, or an error when a step that is
/// not a client's fails before the report, such as a broker that does not start or a driver
/// that does not build. The proxies log to `log`, which the caller gives to its `tracing`
/// subscriber as its writer.
pub async fn run(options: &RunOptions, log: &RunLog) -> Result<Finished, Error> {
    check_tools(&["docker", "curl"])?;
    let settings = Settings::new(options.broker_host.clone(), options.proxy_bind.clone()).await?;
    let results = settings.work.join(options.target.name());
    let _lock = WorktreeLock::acquire(
        &settings.work,
        &format!("client-diff run {}", options.target.name()),
    )?;
    // A run that was killed can leave containers with this workspace's names, and Docker
    // would then refuse to start this run's.
    remove_containers(&settings, None).await?;
    let proxies = ProxyRegistry::default();
    let outcome = tokio::select! {
        outcome = run_and_compare(&settings, options, log, &results, &proxies) => outcome,
        signal = shutdown_signal() => {
            exit_on_next_signal();
            Err(Error::Run(format!("stopped by {signal}")))
        }
    };
    let cleanup = first_error(
        proxies.drain(PROXY_DRAIN_TIME).await,
        // Only Kafka's container has a log to save: a Nisshi broker wrote its own to
        // `broker.log`, which a copy would replace.
        remove_containers(
            &settings,
            (options.target == Target::Kafka).then_some(results.as_path()),
        )
        .await,
    );
    match outcome {
        Ok(report) => Ok(Finished { report, cleanup }),
        Err(error) => first_error(Err(error), cleanup),
    }
}

/// Returns `outcome`, unless only `cleanup` failed: then the error of `cleanup`. An error of
/// `outcome` stays the result, because it is the cause, and the error of `cleanup` goes to
/// standard error.
fn first_error<T>(outcome: Result<T, Error>, cleanup: Result<(), Error>) -> Result<T, Error> {
    match (outcome, cleanup) {
        (Err(error), Err(cleanup_error)) => {
            eprintln!("client-diff: {cleanup_error}");
            Err(error)
        }
        (Err(error), Ok(())) => Err(error),
        (Ok(_), Err(cleanup_error)) => Err(cleanup_error),
        (Ok(value), Ok(())) => Ok(value),
    }
}

async fn run_and_compare(
    settings: &Settings,
    options: &RunOptions,
    log: &RunLog,
    results: &Path,
    proxies: &ProxyRegistry,
) -> Result<Report, Error> {
    let drivers = Drivers::read(&settings.here.join("drivers.json"))?;
    let runs = selected_runs(&drivers, &options.runs)?;
    check_file_names(&drivers, &runs)?;
    let target = options.target.name();

    let mut needed = Vec::new();
    if options.target == Target::Nisshi {
        needed.push(settings.root.join("target/debug/nisshi"));
    }
    let mut driver_names = BTreeSet::new();
    for run in &runs {
        let (definition, driver) = drivers.run(run)?;
        if let (Place::Host, Some(binary)) = (driver.place, &driver.binary) {
            needed.push(settings.root.join(binary));
        }
        _ = driver_names.insert(definition.driver.as_str());
    }
    let mut images = BTreeSet::new();
    let mut prepared = Vec::new();
    for name in driver_names {
        let driver = drivers.driver(name)?;
        images.extend(container_image(name, driver)?);
        prepared.extend(prepared_driver(settings, name, driver)?);
    }
    for binary in &needed {
        if !binary.is_file() {
            return Err(Error::Run(format!(
                "needs {}; run `just compat-client-diff {target}`",
                binary.display()
            )));
        }
    }

    let (scenarios, complete) = if options.scenarios.is_empty() {
        (discover_scenarios(&settings.here.join("scenarios"))?, true)
    } else {
        (options.scenarios.clone(), false)
    };
    let scenarios = scenario_names(&scenarios)?;

    preparation::fetch_jars(settings).await?;
    let mut references = vec![JAVA_IMAGE];
    references.extend(images.iter().map(|image| image.reference()));
    if options.target == Target::Kafka {
        references.push(KAFKA_IMAGE);
    }
    preparation::pull_images(&references).await?;
    preparation::compile_java_driver(settings).await?;
    for (preparation, driver) in &prepared {
        preparation.run(settings, driver).await?;
    }

    if results.exists() {
        fs::remove_dir_all(results).map_err(|source| Error::Io {
            path: results.to_owned(),
            source,
        })?;
    }
    create_folder(results)?;
    let mut broker = format!("target {}\n", options.target.name());
    if options.target == Target::Kafka {
        broker.push_str(&format!("kafka-image {KAFKA_IMAGE}\n"));
    }
    write(&results.join("broker.txt"), &broker)?;
    reserve_scenario_folders(results, &scenarios)?;

    let mut harness = Harness {
        settings,
        drivers,
        options,
        results,
        log,
        proxies,
        broker: None,
        broker_port: free_port()?,
    };
    let outcome = harness.run_scenarios(&scenarios, &runs).await;
    if let Some(broker) = harness.broker.take() {
        broker.stop().await;
    }
    outcome?;

    let report = Report::build(&ReportOptions {
        results: results.to_owned(),
        expected: settings.here.join("expected-diffs.txt"),
        findings: settings.here.join("FINDINGS.md"),
        drivers: settings.here.join("drivers.json"),
        baseline: kafka_baseline(settings, options.target),
        complete,
    })?;
    report.write(results)?;
    Ok(report)
}

/// Returns the results of the run against Kafka when `target` is Nisshi and that run
/// finished: a run writes `report.txt` only after its last scenario.
fn kafka_baseline(settings: &Settings, target: Target) -> Option<PathBuf> {
    if target != Target::Nisshi {
        return None;
    }
    let kafka = settings.work.join(Target::Kafka.name());
    if kafka.join("report.txt").is_file() {
        Some(kafka)
    } else {
        eprintln!(
            "client-diff: no Kafka baseline in {}; run `just compat-client-diff kafka` first",
            kafka.display()
        );
        None
    }
}

/// Returns the scenarios in `folder`: its `.txt` files, in the order of their names. Fails
/// when it holds none, because a run of no scenario would pass.
fn discover_scenarios(folder: &Path) -> Result<Vec<PathBuf>, Error> {
    let scenarios: Vec<PathBuf> = files::sorted_names(folder)?
        .into_iter()
        .filter(|name| name.ends_with(".txt"))
        .map(|name| folder.join(name))
        .collect();
    if scenarios.is_empty() {
        return Err(Error::Run(format!("no scenarios in {}", folder.display())));
    }
    Ok(scenarios)
}

/// Returns each of `scenarios` with its name: its file name without the extension, which
/// names its folder in the results. Fails when a name is not a single file name, such as `..`
/// of `...txt`, because the runs would write outside the results, or when two scenarios have
/// one name, because their runs would then write to one folder.
fn scenario_names(scenarios: &[PathBuf]) -> Result<Vec<(String, PathBuf)>, Error> {
    let mut paths_by_name: BTreeMap<String, &PathBuf> = BTreeMap::new();
    let mut named = Vec::new();
    for scenario in scenarios {
        let name = scenario
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_default();
        if !is_file_name(&name) {
            return Err(Error::Run(format!(
                "the scenario {} has no file name to name its results: {name:?}",
                scenario.display()
            )));
        }
        if let Some(other) = paths_by_name.insert(name.clone(), scenario) {
            return Err(Error::Run(format!(
                "the scenarios {} and {} would both write their results to {name}",
                other.display(),
                scenario.display()
            )));
        }
        named.push((name, scenario.clone()));
    }
    Ok(named)
}

/// Returns whether `name` is a single file name: not empty, and neither `.` nor `..`, nor a
/// path of more than one component.
fn is_file_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(only)), None) if only == name
    )
}

/// Creates the folder of each of `scenarios` in `results`, which holds none yet. Fails when
/// one exists already: on a case-insensitive volume, names that differ only in case name one
/// folder, and the later scenario would replace the runs of the earlier one, which the report
/// would then never see.
fn reserve_scenario_folders(results: &Path, scenarios: &[(String, PathBuf)]) -> Result<(), Error> {
    for (index, (name, scenario)) in scenarios.iter().enumerate() {
        let folder = results.join(name);
        match fs::create_dir(&folder) {
            Ok(()) => {}
            Err(source) if source.kind() == io::ErrorKind::AlreadyExists => {
                let earlier = scenarios[..index]
                    .iter()
                    .find(|(other, _)| other.to_lowercase() == name.to_lowercase())
                    .map_or_else(String::new, |(_, other)| {
                        format!(" as {} does", other.display())
                    });
                return Err(Error::Run(format!(
                    "the scenario {} would write its results to {}{earlier}; scenario names \
                     must differ in more than case",
                    scenario.display(),
                    folder.display()
                )));
            }
            Err(source) => {
                return Err(Error::Io {
                    path: folder,
                    source,
                });
            }
        }
    }
    Ok(())
}

/// Fails when a name of `runs`, or of their drivers, is not a single file name, because
/// a run writes to the folder of its name and to files named after its driver.
fn check_file_names(drivers: &Drivers, runs: &[String]) -> Result<(), Error> {
    for run in runs {
        let (definition, _) = drivers.run(run)?;
        for (kind, name) in [
            ("run", run.as_str()),
            ("driver", definition.driver.as_str()),
        ] {
            if !is_file_name(name) {
                return Err(Error::Run(format!(
                    "drivers.json names the {kind} {name:?}, which is not a single file name"
                )));
            }
        }
    }
    Ok(())
}

/// Removes this workspace's containers, and saves Kafka's log to `broker.log` in `results`
/// first. The run removes them by name, so that it also removes a container whose start
/// failed, or whose `docker run` ran out of time. Tries every removal, and returns the first
/// error.
async fn remove_containers(settings: &Settings, results: Option<&Path>) -> Result<(), Error> {
    let drivers = docker::remove(&[
        &settings.container("java"),
        &settings.container("other"),
        &settings.container("build"),
    ])
    .await;
    let kafka = broker::remove_kafka(settings, results).await;
    first_error(drivers, kafka)
}

/// The state of one `client-diff run` while it runs the scenarios.
#[derive(Debug)]
struct Harness<'a> {
    settings: &'a Settings,
    drivers: Drivers,
    options: &'a RunOptions,
    results: &'a Path,
    log: &'a RunLog,
    /// The proxies that the run has started and not stopped.
    proxies: &'a ProxyRegistry,
    broker: Option<Broker>,
    broker_port: u16,
}

impl Harness<'_> {
    async fn run_scenarios(
        &mut self,
        scenarios: &[(String, PathBuf)],
        runs: &[String],
    ) -> Result<(), Error> {
        let target = self.options.target.name();
        let broker = self.broker.insert(
            Broker::launch(
                self.settings,
                self.options.target,
                self.broker_port,
                &self.options.storage_engine,
                self.results,
            )
            .await?,
        );
        broker.wait_until_serving(self.broker_port).await?;
        self.probe().await?;

        // The first group on a fresh broker waits for the broker to create its offsets topic,
        // and a warm-up run takes that wait, so that no scenario's trace depends on its place
        // in the order.
        let warm_up = self.settings.work.join(format!("{target}-warm-up.txt"));
        write(&warm_up, WARM_UP)?;
        let warm_up_out = self.settings.work.join(format!("{target}-warm-up"));
        let actors = Actors {
            java: vec!["p".to_owned(), "m1".to_owned()],
            other: Vec::new(),
        };
        let statuses = self
            .run_once(&warm_up, &warm_up_out, &["m1".to_owned()], &actors, None)
            .await?;
        if statuses.iter().any(|(_, status)| *status != 0) {
            return Err(Error::Run(format!(
                "the warm-up run failed; see {}/java.log and {}/proxies.log",
                warm_up_out.display(),
                warm_up_out.display()
            )));
        }

        for (name, scenario) in scenarios {
            self.run_scenario(name, scenario, runs).await?;
        }
        Ok(())
    }

    async fn run_scenario(
        &self,
        name: &str,
        scenario: &Path,
        runs: &[String],
    ) -> Result<(), Error> {
        let target = self.options.target.name();
        // A driver in a container reads the scenario at the same absolute path, which must
        // hold no `..`, because the container lacks the folders that it would pass through.
        let scenario = fs::canonicalize(scenario).map_err(|source| Error::Io {
            path: scenario.to_owned(),
            source,
        })?;
        let folder = self.results.join(name);
        create_folder(&folder)?;
        let text = files::read_text(&scenario)?;
        write(&folder.join("scenario.txt"), &text)?;
        let file = ScenarioFile::parse(&text);

        if let Some(citation) = file.skip(target) {
            println!("client-diff: {target} {name} skipped: {citation}");
            return write(&folder.join("skipped"), &format!("{citation}\n"));
        }
        for run in runs {
            let (definition, _) = self.drivers.run(run)?;
            if definition.is_mixed() && !file.mixed {
                continue;
            }
            if let Some(citation) = file.skip_run(run) {
                println!("client-diff: {target} {name} {run} skipped: {citation}");
                write(
                    &folder.join(format!("{run}.skipped")),
                    &format!("{citation}\n"),
                )?;
                continue;
            }
            println!("client-diff: {target} {name} {run}");
            let java_run = definition.driver == JAVA_DRIVER;
            let actors = file.actors(java_run, definition.mixed);
            let other_driver = (!java_run).then_some(definition.driver.as_str());
            _ = self
                .run_once(
                    &scenario,
                    &folder.join(run),
                    &file.consumers,
                    &actors,
                    other_driver,
                )
                .await?;
        }
        Ok(())
    }

    /// Runs `scenario` once into `out`: the Java actors with the Java driver and the others
    /// with `other_driver`, at once. Returns each driver's exit status, which `out/status`
    /// holds too.
    async fn run_once(
        &self,
        scenario: &Path,
        out: &Path,
        consumers: &[String],
        actors: &Actors,
        other_driver: Option<&str>,
    ) -> Result<Vec<(String, i32)>, Error> {
        if out.exists() {
            fs::remove_dir_all(out).map_err(|source| Error::Io {
                path: out.to_owned(),
                source,
            })?;
        }
        create_folder(out)?;
        let suffix = run_suffix();
        write(&out.join("suffix"), &format!("{suffix}\n"))?;
        write(
            &out.join("consumers"),
            &format!("{}\n", consumers.join(" ")),
        )?;

        let proxies =
            Proxies::start(self.settings, self.broker_port, out, self.log, self.proxies).await?;
        let java_container = self.settings.container("java");
        let other_container = self.settings.container("other");
        let scenario_text = scenario.to_string_lossy().into_owned();
        // The run creates the barriers' folder before the drivers start, so that drivers in two
        // containers don't create it at once: under colima, a file created in a folder that
        // another container has just created failed now and then with `Permission denied`.
        let barriers = out.join("barriers");
        create_folder(&barriers)?;
        let barriers = barriers.to_string_lossy().into_owned();
        let run_time = self.options.run_time;

        let java = async {
            if actors.java.is_empty() {
                return Ok(None);
            }
            let root = self.settings.root.to_string_lossy().into_owned();
            let mut arguments = vec![
                "run".to_owned(),
                "--rm".to_owned(),
                "--name".to_owned(),
                java_container.clone(),
            ];
            arguments.extend(self.settings.docker_network.iter().cloned());
            arguments.extend([
                "-v".to_owned(),
                format!("{root}:{root}"),
                "-w".to_owned(),
                root,
                JAVA_IMAGE.to_owned(),
                "java".to_owned(),
                "-cp".to_owned(),
                self.settings.java_class_path(),
                "ScenarioDriver".to_owned(),
                scenario_text.clone(),
                format!("{}:{}", self.settings.broker_host, proxies.java_port),
                suffix.clone(),
                barriers.clone(),
            ]);
            arguments.extend(actors.java.iter().cloned());
            let status = process::run_with_limit(
                process::command("docker", &arguments),
                run_time,
                &out.join("events-java.jsonl"),
                &out.join("java.log"),
            )
            .await?;
            Ok::<_, Error>(Some((JAVA_DRIVER.to_owned(), status)))
        };
        let other = async {
            let Some(driver_name) = other_driver.filter(|_| !actors.other.is_empty()) else {
                return Ok(None);
            };
            let driver = self.drivers.driver(driver_name)?;
            let binary = driver
                .binary
                .as_deref()
                .map(|binary| self.settings.root.join(binary))
                .ok_or_else(|| Error::Run(format!("drivers.json gives {driver_name} no binary")))?;
            let command = match driver.place {
                Place::Host => {
                    let mut arguments = vec![
                        scenario_text.clone(),
                        format!("127.0.0.1:{}", proxies.host_port),
                        suffix.clone(),
                        barriers.clone(),
                    ];
                    arguments.extend(actors.other.iter().cloned());
                    process::command(&binary.to_string_lossy(), &arguments)
                }
                Place::Container => {
                    let image = container_image(driver_name, driver)?.ok_or_else(|| {
                        Error::Run(format!("drivers.json gives {driver_name} no image"))
                    })?;
                    // The driver runs in the image that prepared it. The container sees the
                    // work folder, which holds what the preparation made and the results, and
                    // the scenario's folder.
                    let work = self.settings.work.to_string_lossy().into_owned();
                    let scenarios = scenario
                        .parent()
                        .map(|folder| folder.to_string_lossy().into_owned())
                        .unwrap_or_default();
                    let mut arguments = vec![
                        "run".to_owned(),
                        "--rm".to_owned(),
                        "--name".to_owned(),
                        other_container.clone(),
                    ];
                    arguments.extend(self.settings.docker_network.iter().cloned());
                    arguments.extend(self.settings.container_user.iter().cloned());
                    arguments.extend([
                        "-v".to_owned(),
                        format!("{work}:{work}"),
                        "-v".to_owned(),
                        format!("{scenarios}:{scenarios}:ro"),
                    ]);
                    if let Some((preparation, prepared)) =
                        prepared_driver(self.settings, driver_name, driver)?
                    {
                        arguments.extend(preparation.run_options(self.settings, &prepared));
                    }
                    arguments.push(image.reference().to_owned());
                    arguments.extend(image.command(&binary));
                    arguments.extend([
                        scenario_text.clone(),
                        format!("{}:{}", self.settings.broker_host, proxies.java_port),
                        suffix.clone(),
                        barriers.clone(),
                    ]);
                    arguments.extend(actors.other.iter().cloned());
                    process::command("docker", &arguments)
                }
            };
            let status = process::run_with_limit(
                command,
                run_time,
                &out.join(format!("events-{driver_name}.jsonl")),
                &out.join(format!("{driver_name}.log")),
            )
            .await?;
            Ok::<_, Error>(Some((driver_name.to_owned(), status)))
        };
        let (java, other) = tokio::join!(java, other);
        // A driver that ran out of time leaves its container running, so the run removes the
        // containers by name.
        let removed = docker::remove(&[&java_container, &other_container]).await;
        let proxies_stopped = proxies.stop(PROXY_DRAIN_TIME).await;

        let statuses: Vec<(String, i32)> = [java?, other?].into_iter().flatten().collect();
        write(&out.join("status"), &status_text(&statuses))?;
        write_events(out)?;
        // A run whose proxy failed, or whose containers stay, keeps its files, so that a
        // reader sees what its drivers did.
        first_error(proxies_stopped, removed)?;
        Ok(statuses)
    }

    /// Checks that a container reaches the containers' proxy, which would otherwise make every
    /// run wait for its time to run out.
    async fn probe(&self) -> Result<(), Error> {
        let probe = self
            .settings
            .work
            .join(format!("{}-probe", self.options.target.name()));
        if probe.exists() {
            fs::remove_dir_all(&probe).map_err(|source| Error::Io {
                path: probe.clone(),
                source,
            })?;
        }
        create_folder(&probe)?;
        let proxies = Proxies::start(
            self.settings,
            self.broker_port,
            &probe,
            self.log,
            self.proxies,
        )
        .await?;
        let port = proxies.java_port;
        let mut arguments = vec!["run".to_owned(), "--rm".to_owned()];
        arguments.extend(self.settings.docker_network.iter().cloned());
        arguments.extend([
            JAVA_IMAGE.to_owned(),
            "timeout".to_owned(),
            PROBE_TIME.as_secs().to_string(),
            "bash".to_owned(),
            "-c".to_owned(),
            format!("</dev/tcp/{}/{port}", self.settings.broker_host),
        ]);
        // The limit covers the container's start as well as the connection.
        let probed = process::output(
            process::command("docker", &arguments),
            PROBE_TIME + docker::COMMAND_TIME,
        )
        .await;
        proxies.stop(PROXY_DRAIN_TIME).await?;
        let output = probed?;
        match probe_failure(
            process::exit_code(output.status),
            &String::from_utf8_lossy(&output.stderr),
            &format!("{}:{port}", self.settings.broker_host),
        ) {
            Some(failure) => Err(failure),
            None => Ok(()),
        }
    }
}

/// Returns the error of a probe that exited with `status` and wrote `stderr`, or none for
/// a probe that connected to the proxy at `address`.
///
/// Only a probe that ran and could not connect gets the advice about the network: `bash`
/// exits with 1 when its connection fails, and `timeout` with 124 when the connection takes
/// too long. Any other status comes from `docker run` itself, such as 125 for a container
/// that did not start, and its standard error says why.
fn probe_failure(status: i32, stderr: &str, address: &str) -> Option<Error> {
    match status {
        0 => None,
        1 | 124 => Some(Error::Run(format!(
            "a container can't reach this machine at {address}. Set BROKER_HOST to this \
             machine's address as a container sees it (Docker Desktop: \
             host.docker.internal; colima: 192.168.5.2), or PROXY_BIND to an address that \
             the container reaches."
        ))),
        _ => Some(Error::Run(format!(
            "the probe container did not start: `docker run` exited with {status}: {}",
            stderr.trim()
        ))),
    }
}

/// Returns the text of a run's `status` file: a line `DRIVER STATUS` for each driver.
fn status_text(statuses: &[(String, i32)]) -> String {
    statuses
        .iter()
        .map(|(driver, status)| format!("{driver} {status}\n"))
        .collect()
}

/// Writes `events.jsonl` in `out`: the lines of each driver's `events-DRIVER.jsonl`, the
/// drivers in the order of their names.
fn write_events(out: &Path) -> Result<(), Error> {
    let mut events = String::new();
    for name in files::sorted_names(out)? {
        if name.starts_with("events-") && name.ends_with(".jsonl") {
            events.push_str(&files::read_text(&out.join(name))?);
        }
    }
    write(&out.join("events.jsonl"), &events)
}

const WARM_UP: &str = "\
producer p
consumer m1 group.id=warm-up auto.offset.reset=earliest
p topic warm-up 1
p produce warm-up 0 1
p barrier produced
m1 barrier produced
m1 start
m1 subscribe warm-up
m1 poll records=1
m1 commit-sync
m1 close
";

/// Returns the runs of `wanted`, or every run of `drivers.json` when it is empty, in the order
/// of the file.
///
/// Fails when no run is left, because a run of no driver would pass.
fn selected_runs(drivers: &Drivers, wanted: &[String]) -> Result<Vec<String>, Error> {
    let all = drivers.run_names();
    let unknown: Vec<&String> = wanted.iter().filter(|name| !all.contains(name)).collect();
    if !unknown.is_empty() {
        return Err(Error::Run(format!(
            "RUNS names no run {}; the runs: {}",
            unknown
                .iter()
                .map(|name| name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
            all.join(", ")
        )));
    }
    let selected: Vec<String> = all
        .iter()
        .filter(|name| wanted.is_empty() || wanted.contains(name))
        .cloned()
        .collect();
    if selected.is_empty() {
        return Err(Error::Run(
            "RUNS selects no run; drivers.json has none".to_owned(),
        ));
    }
    Ok(selected)
}

fn check_tools(tools: &[&str]) -> Result<(), Error> {
    for tool in tools {
        if !process::is_on_path(tool) {
            return Err(Error::Run(format!("needs {tool} on the PATH")));
        }
    }
    Ok(())
}

/// Returns the image of the driver `name` that runs in a container, or none for a driver
/// without a binary, the Java driver, or one on this machine.
fn container_image(name: &str, driver: &Driver) -> Result<Option<DriverImage>, Error> {
    match (driver.place, &driver.binary, driver.image) {
        (Place::Container, Some(_), None) => Err(Error::Run(format!(
            "drivers.json gives {name}, a driver in a container, no image"
        ))),
        (Place::Container, Some(_), image) => Ok(image),
        _ => Ok(None),
    }
}

/// Returns how the driver `name` is prepared, and the driver as its preparation sees it, or
/// none for a driver without a preparation.
fn prepared_driver<'a>(
    settings: &Settings,
    name: &'a str,
    driver: &Driver,
) -> Result<Option<(Preparation, PreparedDriver<'a>)>, Error> {
    let Some(preparation) = driver.prepare else {
        return Ok(None);
    };
    let (Some(image), Some(source)) = (driver.image, &driver.source) else {
        return Err(Error::Run(format!(
            "drivers.json gives {name} a preparation, and needs its image and source too"
        )));
    };
    Ok(Some((
        preparation,
        PreparedDriver {
            name,
            image,
            source: settings.root.join(source),
        },
    )))
}

/// Returns a free port of 127.0.0.1 for the broker. Another process can take the port before
/// the broker binds it, and the broker then fails to start.
fn free_port() -> Result<u16, Error> {
    std::net::TcpListener::bind(("127.0.0.1", 0))
        .and_then(|listener| listener.local_addr())
        .map(|address| address.port())
        .map_err(|source| Error::Run(format!("no free port on 127.0.0.1: {source}")))
}

/// Returns a suffix for the topic and group names of one run, so that a run does not see the
/// topics and groups of an earlier one on the same broker.
fn run_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() % 10_000_000_000)
        .unwrap_or_default();
    format!("r{nanos}")
}

fn write(path: &Path, text: &str) -> Result<(), Error> {
    fs::write(path, text).map_err(|source| Error::Io {
        path: path.to_owned(),
        source,
    })
}

/// Ends the process at the next Ctrl-C or SIGTERM, without its clean-up, for a user whose
/// clean-up is stuck.
fn exit_on_next_signal() {
    drop(tokio::spawn(async {
        let signal = shutdown_signal().await;
        eprintln!("client-diff: stopped by a second {signal}, before its clean-up ended");
        std::process::exit(130);
    }));
}

/// Waits for Ctrl-C or, on Unix, SIGTERM, and returns its name.
async fn shutdown_signal() -> &'static str {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => return "Ctrl-C",
                _ = terminate.recv() => return "SIGTERM",
            }
        }
    }
    _ = tokio::signal::ctrl_c().await;
    "Ctrl-C"
}

#[cfg(test)]
mod tests {
    use std::{assert_matches, fs};

    use super::*;

    /// Returns a `drivers.json` whose drivers are `drivers` and whose runs are `runs`, both
    /// lists of JSON members, and each driver of one kind.
    fn drivers_of(drivers: &[&str], runs: &str) -> (tempfile::TempDir, Drivers) {
        let folder = tempfile::tempdir().unwrap();
        let path = folder.path().join("drivers.json");
        let drivers: Vec<String> = drivers.iter().map(|name| driver_entry(name)).collect();
        fs::write(
            &path,
            format!(
                r#"{{"drivers": {{{}}}, "runs": {{{runs}}}}}"#,
                drivers.join(", ")
            ),
        )
        .unwrap();
        let drivers = Drivers::read(&path).unwrap();
        (folder, drivers)
    }

    /// Returns the JSON member of the driver `name`: the Java driver has no key prefix, and
    /// every other driver the empty one.
    fn driver_entry(name: &str) -> String {
        let key_prefix = if name == JAVA_DRIVER { "null" } else { "\"\"" };
        format!(
            r#"{name:?}: {{"place": "host", "binary": "x", "key_prefix": {key_prefix},
            "ordered_requests": true, "ordered_events": true, "own_assignors": false,
            "broker_traced": false}}"#
        )
    }

    fn drivers() -> (tempfile::TempDir, Drivers) {
        drivers_of(
            &["java"],
            r#""java": {"driver": "java", "mixed": null},
                "rust": {"driver": "java", "mixed": null},
                "mixed": {"driver": "java", "mixed": "java-leads"}"#,
        )
    }

    #[test]
    fn status_lists_each_driver_and_its_exit_status() {
        let statuses = [("java".to_owned(), 0), ("librdkafka".to_owned(), 124)];
        assert_eq!(status_text(&statuses), "java 0\nlibrdkafka 124\n");
    }

    #[test]
    fn events_join_each_drivers_events_in_name_order() {
        let out = tempfile::tempdir().unwrap();
        fs::write(
            out.path().join("events-rust.jsonl"),
            "{\"member\":\"m2\"}\n",
        )
        .unwrap();
        fs::write(out.path().join("events-java.jsonl"), "{\"member\":\"p\"}\n").unwrap();
        // A driver's log, which `events.jsonl` leaves out.
        fs::write(out.path().join("java.log"), "an exception\n").unwrap();
        write_events(out.path()).unwrap();
        assert_eq!(
            fs::read_to_string(out.path().join("events.jsonl")).unwrap(),
            "{\"member\":\"p\"}\n{\"member\":\"m2\"}\n"
        );
    }

    #[test]
    fn selected_runs_keep_the_order_of_drivers_json() {
        let (_folder, drivers) = drivers();
        assert_eq!(
            selected_runs(&drivers, &[]).unwrap(),
            ["java", "rust", "mixed"]
        );
        let wanted = ["mixed".to_owned(), "java".to_owned()];
        assert_eq!(selected_runs(&drivers, &wanted).unwrap(), ["java", "mixed"]);
    }

    #[test]
    fn an_unknown_run_names_the_known_ones() {
        let (_folder, drivers) = drivers();
        let error = selected_runs(&drivers, &["bogus".to_owned()]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "RUNS names no run bogus; the runs: java, rust, mixed"
        );
    }

    #[test]
    fn an_empty_runs_table_selects_no_run() {
        let (_folder, drivers) = drivers_of(&["java"], "");
        let error = selected_runs(&drivers, &[]).unwrap_err();
        assert_eq!(
            error.to_string(),
            "RUNS selects no run; drivers.json has none"
        );
    }

    #[test]
    fn an_empty_scenario_folder_is_an_error() {
        let folder = tempfile::tempdir().unwrap();
        // A file that is not a scenario, because its name does not end in `.txt`.
        fs::write(folder.path().join("README.md"), "").unwrap();
        let error = discover_scenarios(folder.path()).unwrap_err();
        assert!(error.to_string().starts_with("no scenarios in "), "{error}");
    }

    #[test]
    fn scenarios_with_one_name_are_rejected() {
        let scenarios = [
            PathBuf::from("a/demo.txt"),
            PathBuf::from("b/other.txt"),
            PathBuf::from("b/demo.case"),
        ];
        let error = scenario_names(&scenarios).unwrap_err().to_string();
        assert!(error.contains("a/demo.txt"), "{error}");
        assert!(error.contains("b/demo.case"), "{error}");

        // A path without a file name would name the results folder itself, and the stems
        // `..` and `.` the folder above it and the results folder.
        for scenario in ["/", "a/...txt", "a/..txt"] {
            assert_matches!(
                scenario_names(&[PathBuf::from(scenario)]),
                Err(Error::Run(_)),
                "{scenario}"
            );
        }

        let names = scenario_names(&scenarios[..2]).unwrap();
        assert_eq!(
            names,
            [
                ("demo".to_owned(), scenarios[0].clone()),
                ("other".to_owned(), scenarios[1].clone())
            ]
        );
    }

    #[test]
    fn scenarios_whose_folders_are_one_folder_on_the_volume_are_rejected() {
        let results = tempfile::tempdir().unwrap();
        let scenarios =
            scenario_names(&[PathBuf::from("a/Demo.txt"), PathBuf::from("b/demo.txt")]).unwrap();
        let case_insensitive = {
            let probe = tempfile::tempdir().unwrap();
            fs::create_dir(probe.path().join("Demo")).unwrap();
            probe.path().join("demo").is_dir()
        };

        let reserved = reserve_scenario_folders(results.path(), &scenarios);

        if case_insensitive {
            let error = reserved.unwrap_err().to_string();
            assert!(error.contains("b/demo.txt"), "{error}");
            assert!(error.contains("a/Demo.txt"), "{error}");
        } else {
            reserved.unwrap();
            assert!(results.path().join("Demo").is_dir());
            assert!(results.path().join("demo").is_dir());
        }
    }

    #[test]
    fn a_name_that_is_not_one_file_name_is_rejected() {
        let (_folder, drivers) = drivers_of(
            &["java"],
            r#""/tmp/escape": {"driver": "java", "mixed": null}"#,
        );
        let runs = selected_runs(&drivers, &[]).unwrap();
        let error = check_file_names(&drivers, &runs).unwrap_err().to_string();
        assert!(error.contains("the run \"/tmp/escape\""), "{error}");

        let (_folder, drivers) = drivers_of(
            &["java", "../x"],
            r#""java": {"driver": "java", "mixed": null},
                "climb": {"driver": "../x", "mixed": null}"#,
        );
        let runs = selected_runs(&drivers, &[]).unwrap();
        let error = check_file_names(&drivers, &runs).unwrap_err().to_string();
        assert!(error.contains("the driver \"../x\""), "{error}");

        // The java run alone passes, because only the selected runs write files.
        assert_matches!(check_file_names(&drivers, &["java".to_owned()]), Ok(()));
    }

    #[test]
    fn a_probe_that_did_not_start_shows_dockers_error() {
        let docker_error = "docker: Error response from daemon: pull access denied.";
        let failure = probe_failure(125, docker_error, "127.0.0.1:1")
            .unwrap()
            .to_string();
        assert!(failure.contains(docker_error), "{failure}");
        assert!(!failure.contains("BROKER_HOST"), "{failure}");

        let failure = probe_failure(1, "", "127.0.0.1:1").unwrap().to_string();
        assert!(failure.contains("BROKER_HOST"), "{failure}");
        assert!(probe_failure(124, "", "127.0.0.1:1").is_some());
        assert!(probe_failure(0, "", "127.0.0.1:1").is_none());
    }

    #[test]
    fn first_error_keeps_the_run_error() {
        let outcome: Result<(), Error> = Err(Error::Run("the broker did not start".to_owned()));
        let cleanup = Err(Error::Run("can't remove the containers".to_owned()));
        assert_eq!(
            first_error(outcome, cleanup).unwrap_err().to_string(),
            "the broker did not start"
        );
    }

    #[test]
    fn first_error_reports_a_failed_cleanup_after_a_passing_run() {
        let cleanup = Err(Error::Run("can't remove the containers".to_owned()));
        assert_eq!(
            first_error(Ok(7), cleanup).unwrap_err().to_string(),
            "can't remove the containers"
        );
    }

    #[test]
    fn first_error_passes_when_both_succeed() {
        assert_matches!(first_error(Ok(7), Ok(())), Ok(7));
    }
}
