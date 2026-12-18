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

//! Runs the programs that `client-diff run` needs: docker, curl, the Nisshi broker and the
//! drivers. Each wait has a time limit, so a stuck program can't hold a run.

use std::{
    ffi::OsStr,
    fs::File,
    path::Path,
    process::{ExitStatus, Output, Stdio},
    time::Duration,
};

use tokio::process::{Child, Command};

use crate::runner::Error;

/// The exit status that a run records for a driver that it stopped after `RUN_SECONDS`, which
/// GNU `timeout` uses too.
pub(crate) const TIMED_OUT: i32 = 124;

/// The time allowed for a child to exit after this process kills it.
const KILL_TIME: Duration = Duration::from_secs(10);

/// The start of the broker's storage engine argument, whose whole value an error hides,
/// because a password can be in any part of the URL.
const STORAGE_ENGINE_ARGUMENT: &str = "--storage-engine=";

/// Returns a command for `program` with `arguments`, whose child the runtime kills if the
/// command's handle is dropped first.
pub(crate) fn command<S: AsRef<OsStr>>(program: &str, arguments: &[S]) -> Command {
    let mut command = Command::new(program);
    _ = command.args(arguments).kill_on_drop(true);
    command
}

/// Returns the text of `command`'s program and arguments, for an error message, with the
/// value of the storage engine argument and the user and password of each URL left out.
fn described(command: &Command) -> String {
    let command = command.as_std();
    std::iter::once(command.get_program())
        .chain(command.get_args())
        .map(|part| without_secrets(&part.to_string_lossy()))
        .collect::<Vec<_>>()
        .join(" ")
}

fn without_secrets(argument: &str) -> String {
    if argument.starts_with(STORAGE_ENGINE_ARGUMENT) {
        format!("{STORAGE_ENGINE_ARGUMENT}***")
    } else {
        without_credentials(argument)
    }
}

fn without_credentials(argument: &str) -> String {
    let Some((scheme, rest)) = argument.split_once("://") else {
        return argument.to_owned();
    };
    let authority_end = rest.find('/').unwrap_or(rest.len());
    match rest[..authority_end].rfind('@') {
        Some(at) => format!("{scheme}://***{}", &rest[at..]),
        None => argument.to_owned(),
    }
}

/// Starts `command`, and fails with its program and arguments when it can't start.
pub(crate) fn spawn(command: &mut Command) -> Result<Child, Error> {
    command.spawn().map_err(|source| Error::Spawn {
        program: described(command),
        source,
    })
}

/// Runs `command` for at most `limit` with its output discarded, and returns whether it
/// exited with 0. A command that runs out of time did not.
pub(crate) async fn succeeds(mut command: Command, limit: Duration) -> Result<bool, Error> {
    _ = command.stdout(Stdio::null()).stderr(Stdio::null());
    let mut child = spawn(&mut command)?;
    match tokio::time::timeout(limit, child.wait()).await {
        Ok(Ok(status)) => Ok(status.success()),
        Ok(Err(source)) => Err(Error::Spawn {
            program: described(&command),
            source,
        }),
        Err(_) => {
            stop(&mut child).await;
            Ok(false)
        }
    }
}

/// Runs `command` for at most `limit`, with its output going to this process's, and fails
/// with `failure` when it exits with another status than 0 or runs out of time.
pub(crate) async fn check(
    mut command: Command,
    limit: Duration,
    failure: &str,
) -> Result<(), Error> {
    let mut child = spawn(&mut command)?;
    match tokio::time::timeout(limit, child.wait()).await {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(status)) => Err(Error::Run(format!(
            "{failure}: `{}` exited with {status}",
            described(&command)
        ))),
        Ok(Err(source)) => Err(Error::Spawn {
            program: described(&command),
            source,
        }),
        Err(_) => {
            stop(&mut child).await;
            Err(Error::Run(format!(
                "{failure}: `{}` ran for more than {}s",
                described(&command),
                limit.as_secs()
            )))
        }
    }
}

/// Returns the output of `command`, which runs for at most `limit`.
pub(crate) async fn output(mut command: Command, limit: Duration) -> Result<Output, Error> {
    match tokio::time::timeout(limit, command.output()).await {
        Ok(output) => output.map_err(|source| Error::Spawn {
            program: described(&command),
            source,
        }),
        Err(_) => Err(Error::Run(format!(
            "`{}` ran for more than {}s",
            described(&command),
            limit.as_secs()
        ))),
    }
}

/// Returns the standard output of `command`, which runs for at most `limit`, and fails when
/// it exits with another status than 0.
pub(crate) async fn stdout(command: Command, limit: Duration) -> Result<String, Error> {
    let text = described(&command);
    let output = output(command, limit).await?;
    if !output.status.success() {
        return Err(Error::Run(format!(
            "`{text}` exited with {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

/// Runs `command` for at most `limit`, with its standard output in the file `stdout` and its
/// standard error in `stderr`, and returns its exit status: [`TIMED_OUT`] when it ran out of
/// time, and 128 plus the signal for one that a signal stopped, as a shell reports it.
pub(crate) async fn run_with_limit(
    mut command: Command,
    limit: Duration,
    stdout: &Path,
    stderr: &Path,
) -> Result<i32, Error> {
    _ = command.stdout(create(stdout)?).stderr(create(stderr)?);
    let mut child = spawn(&mut command)?;
    match tokio::time::timeout(limit, child.wait()).await {
        Ok(Ok(status)) => Ok(exit_code(status)),
        Ok(Err(source)) => Err(Error::Spawn {
            program: described(&command),
            source,
        }),
        Err(_) => {
            stop(&mut child).await;
            Ok(TIMED_OUT)
        }
    }
}

/// Creates the file at `path`, or empties it.
pub(crate) fn create(path: &Path) -> Result<File, Error> {
    File::create(path).map_err(|source| Error::Io {
        path: path.to_owned(),
        source,
    })
}

/// Kills `child`, and waits at most [`KILL_TIME`] for it to exit. A child that still runs
/// then is left to the runtime, which reaps it in the background on Unix, so that a child
/// stuck in the kernel can't hold the run.
pub(crate) async fn stop(child: &mut Child) {
    _ = child.start_kill();
    _ = tokio::time::timeout(KILL_TIME, child.wait()).await;
}

/// Returns the exit status of a child as a shell reports it: 128 plus the signal for one
/// that a signal stopped.
pub(crate) fn exit_code(status: ExitStatus) -> i32 {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt as _;
        if let Some(signal) = status.signal() {
            return 128 + signal;
        }
    }
    status.code().unwrap_or(1)
}

/// Returns whether `program` is on the `PATH`.
pub(crate) fn is_on_path(program: &str) -> bool {
    std::env::var_os("PATH").is_some_and(|paths| {
        std::env::split_paths(&paths).any(|folder| {
            let path = folder.join(program);
            path.is_file() || path.with_extension("exe").is_file()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_leave_urls() {
        assert_eq!(
            without_credentials("--storage-engine=postgres://user:secret@db:5432/nisshi"),
            "--storage-engine=postgres://***@db:5432/nisshi"
        );
        assert_eq!(without_credentials("memory://"), "memory://");
        assert_eq!(
            without_credentials("tcp://127.0.0.1:9092"),
            "tcp://127.0.0.1:9092"
        );
        // An `@` in the path is not a credential.
        assert_eq!(without_credentials("s3://bucket/a@b"), "s3://bucket/a@b");
    }

    #[test]
    fn the_storage_engine_is_hidden() {
        let described = described(&command(
            "nisshi",
            &[
                "broker",
                "--storage-engine=postgres://db/n?password=sekret",
                "--listener-url=tcp://127.0.0.1:1",
            ],
        ));
        assert!(!described.contains("sekret"), "{described}");
        assert!(
            described.contains("--storage-engine=*** --listener-url=tcp://127.0.0.1:1"),
            "{described}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_child_that_runs_out_of_time_is_timed_out() {
        let out = tempfile::tempdir().unwrap();
        let started = std::time::Instant::now();
        let status = run_with_limit(
            command("sleep", &["30"]),
            Duration::from_millis(200),
            &out.path().join("stdout"),
            &out.path().join("stderr"),
        )
        .await
        .unwrap();
        assert_eq!(status, TIMED_OUT);
        assert!(started.elapsed() < Duration::from_secs(10));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_nonzero_exit_is_its_status() {
        let out = tempfile::tempdir().unwrap();
        let status = run_with_limit(
            command("sh", &["-c", "exit 3"]),
            Duration::from_secs(30),
            &out.path().join("stdout"),
            &out.path().join("stderr"),
        )
        .await
        .unwrap();
        assert_eq!(status, 3);
    }
}
