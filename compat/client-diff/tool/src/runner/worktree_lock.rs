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
    fs::{File, OpenOptions, TryLockError},
    io::{self, Read, Seek, Write},
    path::Path,
    process,
};

use crate::runner::{Error, preparation::create_folder};

/// One run's hold on a worktree: its results, the Java driver's classes and its container
/// names, which every run in the worktree shares. The hold is an exclusive lock on the file
/// `run.lock` in the work folder, which names the process and the run that hold it. The
/// operating system releases the lock when the value drops or the process ends, so a run that a
/// second Ctrl-C or a crash stopped leaves no hold behind.
#[derive(Debug)]
pub(crate) struct WorktreeLock {
    /// The locked file, which holds the lock while it stays open.
    _file: File,
}

impl WorktreeLock {
    /// Takes the hold on the worktree whose work folder is `work`, for the run that `run`
    /// names. Fails, naming the other run, when another process holds it.
    pub(crate) fn acquire(work: &Path, run: &str) -> Result<Self, Error> {
        create_folder(work)?;
        let path = work.join("run.lock");
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|error| io_error(&path, error))?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                // Windows refuses to read a file that another process locked, so the error
                // may name no run.
                let mut other = String::new();
                _ = file.read_to_string(&mut other);
                let other = other.split_whitespace().collect::<Vec<_>>().join(" ");
                let holder = if other.is_empty() {
                    String::new()
                } else {
                    format!(": {other}")
                };
                return Err(Error::Run(format!(
                    "another run is active in this worktree{holder}; the hold is {}",
                    path.display()
                )));
            }
            Err(TryLockError::Error(error)) => return Err(io_error(&path, error)),
        }
        write_holder(&mut file, run).map_err(|error| io_error(&path, error))?;
        Ok(Self { _file: file })
    }
}

/// Replaces the contents of the locked `file` with the process and the run that hold it.
fn write_holder(file: &mut File, run: &str) -> io::Result<()> {
    file.set_len(0)?;
    file.rewind()?;
    writeln!(file, "process {}, {run}", process::id())?;
    file.flush()
}

fn io_error(path: &Path, source: io::Error) -> Error {
    Error::Io {
        path: path.to_owned(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use std::{
        assert_matches, fs, thread,
        time::{Duration, Instant},
    };

    use super::*;

    #[test]
    fn a_second_run_stops_while_the_first_holds_the_worktree() {
        let work = tempfile::tempdir().unwrap();
        let first = WorktreeLock::acquire(work.path(), "client-diff run kafka").unwrap();
        let second = WorktreeLock::acquire(work.path(), "client-diff run nisshi");
        let Err(Error::Run(message)) = second else {
            panic!("a second run took the hold: {second:?}");
        };
        if cfg!(unix) {
            assert!(
                message.contains(&format!(
                    "process {}, client-diff run kafka;",
                    process::id()
                )),
                "{message}"
            );
        }
        drop(first);
        assert_matches!(acquire_within(work.path(), REACQUIRE_TIMEOUT), Ok(_));
    }

    /// How long a test tries to take a hold that its own process released.
    const REACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

    /// Takes the hold on the worktree whose work folder is `work`, and tries again until
    /// `timeout` passes. Another test of this process can fork a child, which holds a copy of the
    /// lock file's descriptor until it calls `exec`, and the lock lasts until the last copy
    /// closes, so a hold that the process released can stay taken for a moment.
    fn acquire_within(work: &Path, timeout: Duration) -> Result<WorktreeLock, Error> {
        let deadline = Instant::now() + timeout;
        loop {
            match WorktreeLock::acquire(work, "client-diff run nisshi") {
                Err(Error::Run(_)) if Instant::now() < deadline => {
                    thread::sleep(Duration::from_millis(10));
                }
                outcome => return outcome,
            }
        }
    }

    #[test]
    fn a_hold_file_that_no_process_locks_is_taken_over() {
        let work = tempfile::tempdir().unwrap();
        let path = work.path().join("run.lock");
        fs::write(
            &path,
            "process 1, client-diff run kafka with a longer name\n",
        )
        .unwrap();

        let lock = WorktreeLock::acquire(work.path(), "client-diff run nisshi").unwrap();
        // Windows refuses a read of a locked file through another handle, so the test reads
        // it once the hold ends.
        drop(lock);
        assert_eq!(
            fs::read_to_string(&path).unwrap(),
            format!("process {}, client-diff run nisshi\n", process::id())
        );
    }
}
