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

//! Runs the `docker` commands of a run.

use std::{process::Output, time::Duration};

use crate::runner::{Error, process};

/// The time allowed to pull an image. A pull that hangs would otherwise look like a broker
/// that never starts.
const PULL_TIME: Duration = Duration::from_secs(600);

/// The time allowed for a `docker` command that only reads or removes, so that a stuck
/// Docker daemon can't hold a run's clean-up.
pub(crate) const COMMAND_TIME: Duration = Duration::from_secs(30);

/// Pulls `image` unless this machine has it.
pub(crate) async fn pull_if_missing(image: &str) -> Result<(), Error> {
    if process::succeeds(
        process::command("docker", &["image", "inspect", image]),
        COMMAND_TIME,
    )
    .await?
    {
        return Ok(());
    }
    process::check(
        process::command("docker", &["pull", "--quiet", image]),
        PULL_TIME,
        &format!("can't pull {image}"),
    )
    .await
}

/// Removes the containers `names`, running or not, and ignores a name that no container has.
/// Fails when a container stays, or when Docker does not answer in time.
pub(crate) async fn remove(names: &[&str]) -> Result<(), Error> {
    let mut arguments = vec!["rm", "-f"];
    arguments.extend_from_slice(names);
    let output = process::output(process::command("docker", &arguments), COMMAND_TIME).await?;
    let stderr = String::from_utf8_lossy(&output.stderr);
    // Docker 29 exits with 0 for a name that no container has, and older Docker CLIs exit
    // with 1 and say `No such container`.
    if output.status.success() || is_absent(&stderr) {
        return Ok(());
    }
    Err(Error::Run(format!(
        "can't remove the containers {}: {}",
        names.join(" "),
        stderr.trim()
    )))
}

/// Returns whether `stderr` of a failed `docker rm` says only that no container has a name.
/// Docker writes "No such container", and Podman "no such container".
fn is_absent(stderr: &str) -> bool {
    let mut lines = stderr
        .lines()
        .filter(|line| !line.trim().is_empty())
        .peekable();
    lines.peek().is_some()
        && lines.all(|line| line.to_ascii_lowercase().contains("no such container"))
}

/// Returns the log of the container `name`: its standard output, then its standard error.
/// Fails when `docker logs` fails, such as for a container that does not exist, whose
/// standard error is then Docker's error, not a log.
pub(crate) async fn logs(name: &str) -> Result<String, Error> {
    let output = process::output(process::command("docker", &["logs", name]), COMMAND_TIME).await?;
    log_of(name, &output)
}

/// Returns the log that `docker logs name` gave in `output`, or its error.
fn log_of(name: &str, output: &Output) -> Result<String, Error> {
    if !output.status.success() {
        return Err(Error::Run(format!(
            "can't read the log of the container {name}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_failed_docker_logs_gives_an_error_not_a_log() {
        use std::os::unix::process::ExitStatusExt as _;

        let output = |code: i32, stdout: &str, stderr: &str| Output {
            status: std::process::ExitStatus::from_raw(code << 8),
            stdout: stdout.as_bytes().to_vec(),
            stderr: stderr.as_bytes().to_vec(),
        };

        assert_eq!(
            log_of("kafka", &output(0, "started\n", "warning\n")).unwrap(),
            "started\nwarning\n"
        );
        let error = log_of(
            "kafka",
            &output(
                1,
                "",
                "Error response from daemon: No such container: kafka\n",
            ),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("No such container"), "{error}");
    }

    #[test]
    fn absent_container_is_not_a_failure() {
        assert!(is_absent(
            "Error response from daemon: No such container: x\n"
        ));
        assert!(!is_absent(
            "Error response from daemon: No such container: x\n\
             Error response from daemon: cannot remove container y: device busy\n"
        ));
        assert!(is_absent("Error: no such container: x\n"));
        // A failure that printed nothing is not an absent container.
        assert!(!is_absent(""));
    }
}
