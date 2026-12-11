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

use std::time::Duration;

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
pub(crate) async fn remove(names: &[&str]) {
    let mut arguments = vec!["rm", "-f"];
    arguments.extend_from_slice(names);
    // A name that no container has fails `docker rm`, and is what this function expects.
    _ = process::succeeds(process::command("docker", &arguments), COMMAND_TIME).await;
}

/// Returns whether a container named `name` exists.
pub(crate) async fn exists(name: &str) -> bool {
    process::succeeds(
        process::command("docker", &["container", "inspect", name]),
        COMMAND_TIME,
    )
    .await
    .unwrap_or(false)
}

/// Returns the log of the container `name`: its standard output, then its standard error.
pub(crate) async fn logs(name: &str) -> Result<String, Error> {
    let output = process::output(process::command("docker", &["logs", name]), COMMAND_TIME).await?;
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    Ok(text)
}
