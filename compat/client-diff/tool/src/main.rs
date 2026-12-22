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

//! The `client-diff` command of the client-diff scenarios in `compat/client-diff/`.

use std::{path::PathBuf, process::ExitCode, time::Duration};

use clap::{Args, Parser, Subcommand};
use nisshi_client_diff::{
    Report, ReportOptions,
    recorded::{Recordings, Source},
    runner::{self, RunLog, RunOptions, Target},
};
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(about = "Tools of the client-diff scenarios in compat/client-diff/")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run the scenarios with each driver against a broker, compare the runs as `diff` does,
    /// and exit with 1 when the report fails (a difference is unexpected or the report lists a
    /// problem), and with 2 when no report is produced: a file can't be read, `drivers.json` is
    /// malformed, or a step that is not a client's fails. A malformed line of
    /// `expected-diffs.txt` is a problem of the report. When the cleanup after a report that passed fails, it prints
    /// the report and exits with 2
    Run(RunArguments),

    /// Prepare one driver of drivers.json alone, in its image, as `run` does before its runs: build it, or install its packages
    Prepare {
        /// The driver's name in drivers.json, such as librdkafka or confluent
        driver: String,
    },

    /// Regenerate nisshi-sans-io/tests/it/assignor/java-assignments.txt by running Kafka's client assignors on compat/client-diff/assignor/cases.txt and on seeded random cases
    AssignorOracle,

    /// Compare the runs of the scenarios, report every difference to stdout and to
    /// RESULTS/report.txt, and exit with 1 when the report fails (a difference is unexpected or
    /// the report lists a problem), and with 2 when no report is produced: a file can't be
    /// read, `drivers.json` is malformed, or report.txt can't be written. A malformed line of
    /// expected-diffs.txt is a problem of the report
    Diff(DiffArguments),

    /// Copy the run `rust` of each scenario from the results of `run kafka` into compat/client-diff/recordings/, which nisshi-broker's in-process runs compare with, and write each one's RECORDED. Exits with 2 when a scenario's run is of another text of the scenario, failed, or has a poll that did not hold
    Record(RecordArguments),
}

#[derive(Debug, Args)]
struct RecordArguments {
    /// The results of `run kafka`: target/compat/client-diff/kafka, or the kafka folder of a downloaded compat-client-diff-results artifact
    results: PathBuf,

    /// The scenarios to record; each scenario that runs `rust` and that RESULTS holds when none is given
    scenarios: Vec<String>,

    /// The id of the GitHub Actions run that produced RESULTS, or `local`
    #[arg(long, value_name = "ID")]
    ci_run: String,

    /// The commit that the run ran
    #[arg(long, value_name = "SHA")]
    head: String,

    /// The client diff folder, which holds scenarios/ and recordings/
    #[arg(long, value_name = "PATH", default_value = "compat/client-diff")]
    client_diff: PathBuf,
}

#[derive(Debug, Args)]
struct DiffArguments {
    /// Fail when a line of EXPECTED for this target matches no difference; pass it after a run of every scenario. A `broker:` line fails only if a run that its run's glob matches was compared with its Kafka run in a scenario that it names, or if it names no scenario. Any line other than `broker:` fails only if the run that its key names was compared with the Java run
    #[arg(long)]
    complete: bool,

    /// drivers.json: the drivers and the runs
    #[arg(long, value_name = "PATH")]
    drivers: PathBuf,

    /// The results of one target that `run` wrote: a folder named kafka or nisshi, with one folder for each scenario
    results: PathBuf,

    /// expected-diffs.txt: the differences that a row of FINDINGS explains
    expected: PathBuf,

    /// FINDINGS.md
    findings: PathBuf,

    /// The results of a run against Kafka, to compare each run against Nisshi with, except the mixed runs. Without it, a report on the nisshi target has one "no Kafka baseline" line
    baseline: Option<PathBuf>,
}

#[derive(Debug, Args)]
struct RunArguments {
    /// The broker to run against: apache/kafka:3.9.1 in a container, or a Nisshi broker on this machine
    target: Target,

    /// The scenarios to run; every scenario in compat/client-diff/scenarios/ when none is given
    scenarios: Vec<PathBuf>,

    /// The runs of drivers.json to run, comma-separated; every run when none is given
    #[arg(long, env = "RUNS", value_delimiter = ',')]
    runs: Vec<String>,

    // An empty variable means its default, as `${VARIABLE:-default}` does in a shell, so
    // these options read a string and `run` applies the default.
    /// The address of this machine as a container sees it [default: 127.0.0.1 on Linux, 192.168.5.2 (colima) elsewhere]
    #[arg(long, env = "BROKER_HOST")]
    broker_host: Option<String>,

    /// The address that the containers' proxy listens on [default: 127.0.0.1]
    #[arg(long, env = "PROXY_BIND")]
    proxy_bind: Option<String>,

    /// The storage engine URL of the Nisshi broker [default: memory://]
    #[arg(long, env = "STORAGE_ENGINE", hide_env_values = true)]
    storage_engine: Option<String>,

    /// The seconds allowed for one run of one scenario [default: 300]
    #[arg(long, env = "RUN_SECONDS")]
    run_seconds: Option<String>,
}

/// Returns `value` unless it is missing or empty, and `default` otherwise.
fn or_default(value: Option<String>, default: &str) -> String {
    value
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| default.to_owned())
}

#[tokio::main]
async fn main() -> ExitCode {
    let command = Cli::parse().command;
    // The recordings, logs and reports hold what the clients sent, and stay readable only by
    // this user: each file and folder that this process creates gets this mode. The oracle
    // and `record` write files of the repository instead, which keep the usual mode.
    #[cfg(unix)]
    if !matches!(command, Command::AssignorOracle | Command::Record(_)) {
        use nix::sys::stat::{Mode, umask};
        _ = umask(Mode::from_bits_truncate(0o077));
    }
    match command {
        Command::Diff(arguments) => diff(arguments),
        Command::Record(arguments) => record(&arguments),
        Command::Run(arguments) => run(arguments).await,
        Command::AssignorOracle => match runner::assignor_oracle().await {
            Ok(summary) => {
                println!("client-diff assignor-oracle: {summary}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("client-diff assignor-oracle: {error}");
                ExitCode::from(2)
            }
        },
        Command::Prepare { driver } => match runner::prepare(&driver).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("client-diff prepare: {error}");
                ExitCode::from(2)
            }
        },
    }
}

async fn run(arguments: RunArguments) -> ExitCode {
    let run_seconds = or_default(arguments.run_seconds, "300");
    let Ok(run_seconds) = run_seconds.parse() else {
        eprintln!("client-diff run: RUN_SECONDS is {run_seconds}, not a number of seconds");
        return ExitCode::from(2);
    };
    let options = RunOptions {
        target: arguments.target,
        scenarios: arguments.scenarios,
        runs: arguments
            .runs
            .into_iter()
            .filter(|run| !run.is_empty())
            .collect(),
        broker_host: arguments.broker_host.filter(|host| !host.is_empty()),
        proxy_bind: or_default(arguments.proxy_bind, "127.0.0.1"),
        storage_engine: or_default(arguments.storage_engine, "memory://"),
        run_time: Duration::from_secs(run_seconds),
    };

    // The proxies log through `tracing`, and the run points `log` at the `proxies.log` of the
    // run whose proxies run.
    let log = RunLog::default();
    let mut filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
    // The library's error-level `proxy` span tags each line with its proxy, and the directive
    // keeps that span and the library's errors whatever `RUST_LOG` selects.
    if let Ok(directive) = "nisshi_client_diff=error".parse() {
        filter = filter.add_directive(directive);
    }
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(log.clone())
        .with_ansi(false)
        .init();

    match runner::run(&options, &log).await {
        Ok(runner::Finished { report, cleanup }) => {
            let code = print_report(&report);
            match cleanup {
                Ok(()) => code,
                Err(error) => {
                    eprintln!("client-diff run: {error}");
                    if report.passed {
                        ExitCode::from(2)
                    } else {
                        code
                    }
                }
            }
        }
        Err(error) => {
            eprintln!("client-diff run: {error}");
            ExitCode::from(2)
        }
    }
}

fn diff(arguments: DiffArguments) -> ExitCode {
    let options = ReportOptions {
        results: arguments.results,
        expected: arguments.expected,
        findings: arguments.findings,
        drivers: arguments.drivers,
        baseline: arguments.baseline,
        complete: arguments.complete,
    };
    match Report::build(&options) {
        Ok(report) => match report.write(&options.results) {
            Ok(()) => print_report(&report),
            Err(error) => {
                eprintln!("client-diff diff: {error}");
                ExitCode::from(2)
            }
        },
        Err(error) => {
            eprintln!("client-diff diff: {error}");
            ExitCode::from(2)
        }
    }
}

fn record(arguments: &RecordArguments) -> ExitCode {
    let source = Source {
        ci_run: arguments.ci_run.clone(),
        head: arguments.head.clone(),
    };
    match Recordings::new(&arguments.client_diff).record(
        &arguments.results,
        &arguments.scenarios,
        &source,
    ) {
        Ok(recorded) => {
            println!("client-diff record: recorded {}", recorded.join(", "));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("client-diff record: {error}");
            ExitCode::from(2)
        }
    }
}

/// Prints `report`, and returns the exit code of its verdict.
fn print_report(report: &Report) -> ExitCode {
    println!("{}", report.lines.join("\n"));
    if report.passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
