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

//! An object store that fails one read, so that a test can make a registry's read of a schema
//! fail.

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

/// What the store does to the next read of an object whose path ends with a suffix.
#[derive(Clone, Copy, Debug)]
enum NextRead {
    /// The read fails with an error other than `NotFound`, as a timeout would.
    Fails(&'static str),
}

/// Passes every call through to an [`InMemory`] store, except the one read that
/// [`fail_next_read_of`](Self::fail_next_read_of) picks.
#[derive(Debug)]
pub(super) struct ScriptedStore {
    inner: Arc<InMemory>,
    next_read: Mutex<Option<NextRead>>,
}

impl ScriptedStore {
    pub(super) fn new(inner: Arc<InMemory>) -> Self {
        Self {
            inner,
            next_read: Mutex::new(None),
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

    /// Takes the scripted read if `location` is the path it picks.
    fn take_next_read(&self, location: &Path) -> Option<NextRead> {
        self.next_read
            .lock()
            .expect("next read")
            .take_if(|next_read| {
                let NextRead::Fails(suffix) = *next_read;
                location.as_ref().ends_with(suffix)
            })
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
        match self.take_next_read(location) {
            Some(NextRead::Fails(_)) => Err(object_store::Error::Generic {
                store: "ScriptedStore",
                source: "the read timed out".into(),
            }),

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
