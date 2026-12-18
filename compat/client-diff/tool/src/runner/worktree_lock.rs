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
    fs, io,
    path::{Path, PathBuf},
    process::{self, Command, Stdio},
};

use crate::runner::{Error, preparation::create_folder};

/// One run's hold on a worktree: its results, the Java driver's classes and its container
/// names, which every run in the worktree shares. The hold is the folder `lock` in the work
/// folder, whose file `pid` names the process that holds it, and it ends when the value drops.
#[derive(Debug)]
pub(crate) struct WorktreeLock {
    folder: PathBuf,
}

impl WorktreeLock {
    /// Takes the hold on the worktree whose work folder is `work`, for the run that `run`
    /// names. Fails, naming the other run, when a live process holds it; takes over a hold
    /// whose process has ended, such as one that a second Ctrl-C left behind.
    ///
    /// The takeover removes the old folder and creates a new one, in two steps. If two
    /// processes find the same ended hold at once, both can take it over and run together.
    /// This tool accepts that gap, because it guards a developer's own runs against a
    /// mistake, not against a race between two starts in the same instant.
    pub(crate) fn acquire(work: &Path, run: &str) -> Result<Self, Error> {
        create_folder(work)?;
        let folder = work.join("lock");
        if let Err(error) = fs::create_dir(&folder) {
            if error.kind() != io::ErrorKind::AlreadyExists {
                return Err(io_error(&folder, error));
            }
            let holder = fs::read_to_string(folder.join("pid"))
                .ok()
                .and_then(|pid| pid.trim().parse::<u32>().ok());
            if let Some(pid) = holder
                && process_is_alive(pid)
            {
                let other = fs::read_to_string(folder.join("run")).unwrap_or_default();
                return Err(Error::Run(format!(
                    "another run is active in this worktree: process {pid}, {}; remove {} if \
                     it is not",
                    other.trim(),
                    folder.display()
                )));
            }
            fs::remove_dir_all(&folder).map_err(|error| io_error(&folder, error))?;
            fs::create_dir(&folder).map_err(|error| io_error(&folder, error))?;
        }
        let lock = Self { folder };
        lock.write("pid", &format!("{}\n", process::id()))?;
        lock.write("run", &format!("{run}\n"))?;
        Ok(lock)
    }

    fn write(&self, name: &str, text: &str) -> Result<(), Error> {
        let path = self.folder.join(name);
        fs::write(&path, text).map_err(|error| io_error(&path, error))
    }
}

impl Drop for WorktreeLock {
    /// Ends the hold, unless another run has taken it over.
    fn drop(&mut self) {
        let holder = fs::read_to_string(self.folder.join("pid")).unwrap_or_default();
        if holder.trim() == process::id().to_string() {
            _ = fs::remove_dir_all(&self.folder);
        }
    }
}

/// Returns whether a process with id `pid` runs, as `kill -0` tells. Without a `kill` to run,
/// it returns that the process runs, so that the lock stays held, and the error that names the
/// lock's folder says how to take it.
fn process_is_alive(pid: u32) -> bool {
    Command::new("kill")
        .args(["-0", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map_or(true, |status| status.success())
}

fn io_error(path: &Path, source: io::Error) -> Error {
    Error::Io {
        path: path.to_owned(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use super::*;

    #[test]
    fn a_second_run_stops_while_the_first_holds_the_worktree() {
        let work = tempfile::tempdir().unwrap();
        let first = WorktreeLock::acquire(work.path(), "client-diff run kafka").unwrap();
        let second = WorktreeLock::acquire(work.path(), "client-diff run nisshi");
        let Err(Error::Run(message)) = second else {
            panic!("a second run took the hold: {second:?}");
        };
        assert!(
            message.contains(&format!(
                "process {}, client-diff run kafka;",
                process::id()
            )),
            "{message}"
        );
        drop(first);
        assert!(!work.path().join("lock").exists());
        assert_matches!(
            WorktreeLock::acquire(work.path(), "client-diff run nisshi"),
            Ok(_)
        );
    }

    #[test]
    fn a_hold_whose_process_ended_is_taken_over() {
        let work = tempfile::tempdir().unwrap();
        let mut ended = Command::new("true").spawn().unwrap();
        let ended_pid = ended.id();
        _ = ended.wait().unwrap();
        fs::create_dir(work.path().join("lock")).unwrap();
        fs::write(work.path().join("lock/pid"), format!("{ended_pid}\n")).unwrap();

        let lock = WorktreeLock::acquire(work.path(), "client-diff run kafka").unwrap();
        assert_eq!(
            fs::read_to_string(work.path().join("lock/pid")).unwrap(),
            format!("{}\n", process::id())
        );
        drop(lock);
        assert!(!work.path().join("lock").exists());
    }

    #[test]
    fn a_hold_that_another_run_took_over_stays() {
        let work = tempfile::tempdir().unwrap();
        let lock = WorktreeLock::acquire(work.path(), "client-diff run kafka").unwrap();
        fs::write(work.path().join("lock/pid"), "1\n").unwrap();
        drop(lock);
        assert!(work.path().join("lock/pid").exists());
    }
}
