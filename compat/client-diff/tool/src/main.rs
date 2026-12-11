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

use std::{fs, path::PathBuf, process::ExitCode};

use clap::{Args, Parser, Subcommand};
use nisshi_client_diff::{Report, ReportOptions};

#[derive(Debug, Parser)]
#[command(about = "Tools of the client-diff scenarios in compat/client-diff/")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Compare the runs of the scenarios, report every difference to stdout and to
    /// RESULTS/report.txt, and exit with 1 when a difference is unexpected or an input has a
    /// problem
    Diff(DiffArguments),
}

#[derive(Debug, Args)]
struct DiffArguments {
    /// Fail when a line of EXPECTED for this target matches no difference; pass it after a run of every scenario
    #[arg(long)]
    complete: bool,

    /// drivers.json: the drivers and the runs
    #[arg(long, value_name = "PATH")]
    drivers: PathBuf,

    /// The results of one target that run.sh wrote: a folder named kafka or nisshi, with one folder for each scenario
    results: PathBuf,

    /// expected-diffs.txt: the differences that a row of FINDINGS explains
    expected: PathBuf,

    /// FINDINGS.md
    findings: PathBuf,

    /// The results of a run against Kafka, to compare each run against Nisshi with
    baseline: Option<PathBuf>,
}

fn main() -> ExitCode {
    match Cli::parse().command {
        Command::Diff(arguments) => diff(arguments),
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
    let report = match Report::build(&options) {
        Ok(report) => report,
        Err(error) => {
            eprintln!("client-diff diff: {error}");
            return ExitCode::from(2);
        }
    };
    let text = report.lines.join("\n");
    println!("{text}");
    let path = options.results.join("report.txt");
    if let Err(error) = fs::write(&path, format!("{text}\n")) {
        eprintln!("client-diff diff: {}: {error}", path.display());
        return ExitCode::from(2);
    }
    if report.passed {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
