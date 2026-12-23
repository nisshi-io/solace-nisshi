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
    collections::BTreeSet,
    fmt::Debug,
    fs, io,
    path::{Path, PathBuf},
    sync::{Mutex, PoisonError},
    time::Duration,
};

use super::Run;
use anyhow::Result;
use async_trait::async_trait;
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};

/// Where the actors of a run meet: which actor reached which barrier, and whether an actor
/// failed.
#[async_trait]
pub trait Barriers: Debug + Send + Sync {
    /// Marks that `actor` reached the barrier `name`.
    fn reach(&self, name: &str, actor: &str) -> io::Result<()>;

    /// Returns whether `actor` reached the barrier `name`.
    fn reached(&self, name: &str, actor: &str) -> bool;

    /// Returns whether the caller holds the barrier `name`, so that it does not pass even once
    /// every party reached it.
    fn held(&self, _name: &str) -> bool {
        false
    }

    /// Marks that an actor failed, so that the others stop at their next barrier.
    fn mark_failed(&self) -> io::Result<()>;

    /// Returns whether an actor failed.
    fn failed(&self) -> bool;

    /// Returns a number that changes with each change of the barriers, or 0 when the barriers
    /// cannot tell a change.
    fn version(&self) -> u64;

    /// Waits until the version differs from `seen`, or for at most `limit`.
    async fn changed(&self, seen: u64, limit: Duration);
}

/// Barriers in a folder that another process shares: a file `NAME.ACTOR` for each actor that
/// reached a barrier, and `failed` once an actor failed. The Java driver of the trace diff
/// writes the same files.
#[derive(Clone, Debug)]
pub struct FileBarriers {
    folder: PathBuf,
}

impl FileBarriers {
    /// How long a wait sleeps before it looks at the folder again. Another process writes the
    /// files, so no notification reaches this one.
    const CHECK_INTERVAL: Duration = Duration::from_millis(20);

    pub fn new(folder: PathBuf) -> Self {
        Self { folder }
    }
}

#[async_trait]
impl Barriers for FileBarriers {
    fn reach(&self, name: &str, actor: &str) -> io::Result<()> {
        fs::create_dir_all(&self.folder)?;
        fs::File::create(self.folder.join(format!("{name}.{actor}"))).map(drop)
    }

    fn reached(&self, name: &str, actor: &str) -> bool {
        Path::exists(&self.folder.join(format!("{name}.{actor}")))
    }

    fn mark_failed(&self) -> io::Result<()> {
        fs::create_dir_all(&self.folder)
            .and_then(|()| fs::File::create(self.folder.join("failed")).map(drop))
    }

    fn failed(&self) -> bool {
        Path::exists(&self.folder.join("failed"))
    }

    fn version(&self) -> u64 {
        0
    }

    async fn changed(&self, _seen: u64, limit: Duration) {
        sleep(limit.min(Self::CHECK_INTERVAL)).await;
    }
}

/// Barriers of actors that all run in this process. A wait wakes at each change, and the
/// caller can hold a barrier until it releases it, to act between the moment every party
/// reached it and the moment it passes.
#[derive(Debug)]
pub struct MemoryBarriers {
    state: Mutex<MemoryState>,
    version: watch::Sender<u64>,
}

#[derive(Debug, Default)]
struct MemoryState {
    reached: BTreeSet<(String, String)>,
    held: BTreeSet<String>,
    failed: bool,
}

impl Default for MemoryBarriers {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            version: watch::Sender::new(0),
        }
    }
}

impl MemoryBarriers {
    /// Holds the barrier `name`: it does not pass until [`MemoryBarriers::release`].
    pub fn hold(&self, run: &Run, name: &str) -> Result<()> {
        _ = run.barrier_parties(name)?;
        self.change(|state| _ = state.held.insert(name.to_owned()));
        Ok(())
    }

    /// Releases the barrier `name`, which then passes once every party reached it.
    pub fn release(&self, name: &str) {
        self.change(|state| _ = state.held.remove(name));
    }

    /// Waits for each actor with a `barrier NAME` step to reach that barrier.
    /// Returns `Ok(false)` when `limit` expires or as soon as an actor fails.
    /// Returns `Err` if the barrier name is unknown.
    pub async fn all_reached(&self, run: &Run, name: &str, limit: Duration) -> Result<bool> {
        let parties = run.barrier_parties(name)?;
        let mut version = self.version.subscribe();
        let done = |state: &MemoryState| {
            state.failed
                || parties
                    .iter()
                    .all(|party| state.reached.contains(&(name.to_owned(), party.clone())))
        };
        let waited = timeout(
            limit,
            version.wait_for(|_| done(&self.state.lock().unwrap_or_else(PoisonError::into_inner))),
        )
        .await;
        Ok(waited.is_ok() && !self.failed())
    }

    fn change(&self, update: impl FnOnce(&mut MemoryState)) {
        update(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner));
        self.version.send_modify(|version| *version += 1);
    }
}

#[async_trait]
impl Barriers for MemoryBarriers {
    fn reach(&self, name: &str, actor: &str) -> io::Result<()> {
        self.change(|state| _ = state.reached.insert((name.to_owned(), actor.to_owned())));
        Ok(())
    }

    fn reached(&self, name: &str, actor: &str) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reached
            .contains(&(name.to_owned(), actor.to_owned()))
    }

    fn held(&self, name: &str) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .held
            .contains(name)
    }

    fn mark_failed(&self) -> io::Result<()> {
        self.change(|state| state.failed = true);
        Ok(())
    }

    fn failed(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .failed
    }

    fn version(&self) -> u64 {
        *self.version.borrow()
    }

    async fn changed(&self, seen: u64, limit: Duration) {
        let mut version = self.version.subscribe();
        _ = timeout(limit, version.wait_for(|version| *version != seen)).await;
    }
}
