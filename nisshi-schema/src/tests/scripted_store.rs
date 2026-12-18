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

//! An object store that fails or holds back one read, so that a test can make a registry's read
//! of a schema fail, or run another lookup while the first one waits. It counts the reads of
//! each path.

use std::{
    fmt,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, memory::InMemory, path::Path,
};
use tokio::sync::Notify;

/// What the store does to the next read of an object whose path ends with a suffix.
#[derive(Clone, Copy, Debug)]
enum NextRead {
    /// The read fails with an error other than `NotFound`, as a timeout would.
    Fails(&'static str),
    /// The read fetches the object, then waits until the test calls
    /// [`ScriptedStore::release`].
    IsHeld(&'static str),
    /// The read waits until the test calls [`ScriptedStore::release`], then fails as
    /// [`Fails`](Self::Fails) does.
    IsHeldThenFails(&'static str),
}

/// Passes every call through to an [`InMemory`] store, except the one read that
/// [`fail_next_read_of`](Self::fail_next_read_of), [`hold_next_read_of`](Self::hold_next_read_of)
/// or [`hold_then_fail_next_read_of`](Self::hold_then_fail_next_read_of) picks.
#[derive(Debug)]
pub(super) struct ScriptedStore {
    inner: Arc<InMemory>,
    next_read: Mutex<Option<NextRead>>,
    reads: Mutex<Vec<Path>>,
    reached: Notify,
    released: Notify,
}

impl ScriptedStore {
    pub(super) fn new(inner: Arc<InMemory>) -> Self {
        Self {
            inner,
            next_read: Mutex::new(None),
            reads: Mutex::new(Vec::new()),
            reached: Notify::new(),
            released: Notify::new(),
        }
    }

    /// Makes the next read of an object whose path ends with `suffix` fail.
    pub(super) fn fail_next_read_of(&self, suffix: &'static str) {
        _ = self
            .next_read
            .lock()
            .expect("next read")
            .replace(NextRead::Fails(suffix));
    }

    /// Makes the next read of an object whose path ends with `suffix` wait, after it has fetched
    /// the object, until [`release`](Self::release).
    pub(super) fn hold_next_read_of(&self, suffix: &'static str) {
        _ = self
            .next_read
            .lock()
            .expect("next read")
            .replace(NextRead::IsHeld(suffix));
    }

    /// Makes the next read of an object whose path ends with `suffix` wait until
    /// [`release`](Self::release), then fail.
    pub(super) fn hold_then_fail_next_read_of(&self, suffix: &'static str) {
        _ = self
            .next_read
            .lock()
            .expect("next read")
            .replace(NextRead::IsHeldThenFails(suffix));
    }

    /// Returns once the held read is waiting.
    pub(super) async fn read_is_held(&self) {
        self.reached.notified().await;
    }

    /// Lets the held read return.
    pub(super) fn release(&self) {
        self.released.notify_one();
    }

    /// Returns how many reads, of an object or of a missing one, had a path ending with `suffix`.
    pub(super) fn reads_of(&self, suffix: &str) -> usize {
        self.reads
            .lock()
            .expect("reads")
            .iter()
            .filter(|location| location.as_ref().ends_with(suffix))
            .count()
    }

    /// Takes the scripted read if `location` is the path it picks.
    fn take_next_read(&self, location: &Path) -> Option<NextRead> {
        self.next_read
            .lock()
            .expect("next read")
            .take_if(|next_read| {
                let (NextRead::Fails(suffix)
                | NextRead::IsHeld(suffix)
                | NextRead::IsHeldThenFails(suffix)) = *next_read;
                location.as_ref().ends_with(suffix)
            })
    }
}

/// The error of a read that fails, as a timeout would.
fn timed_out() -> object_store::Error {
    object_store::Error::Generic {
        store: "ScriptedStore",
        source: "the read timed out".into(),
    }
}

impl fmt::Display for ScriptedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScriptedStore")
    }
}

#[async_trait]
impl ObjectStore for ScriptedStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.reads.lock().expect("reads").push(location.clone());

        match self.take_next_read(location) {
            Some(NextRead::Fails(_)) => Err(timed_out()),

            Some(NextRead::IsHeldThenFails(_)) => {
                self.reached.notify_one();
                self.released.notified().await;
                Err(timed_out())
            }

            Some(NextRead::IsHeld(_)) => {
                let result = self.inner.get_opts(location, options).await;
                self.reached.notify_one();
                self.released.notified().await;
                result
            }

            None => self.inner.get_opts(location, options).await,
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
