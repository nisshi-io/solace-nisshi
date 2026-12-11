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
    fmt::{self, Display, Formatter},
    sync::{Arc, Mutex, PoisonError},
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use nisshi_storage::{
    ArcDynStorage, Error, StorageCapabilities, StorageFactory, StorageFactoryConfiguration,
};
use nisshi_storage_dynostore::{DynoStore, MemoryEngineFactory};
use object_store::ObjectStore;
use regex::Regex;
use tokio_util::sync::CancellationToken;

/// A storage factory for one exact scheme that builds a `DynoStore` engine, on a new in-memory
/// store or on the test's own object store. It records the configuration of each engine that it
/// builds, and keeps the engine of its last successful build.
#[derive(Clone, Debug)]
pub(crate) struct RecordingFactory {
    scheme: &'static str,

    /// The object store of every engine, or `None` for a new in-memory store for each engine.
    object_store: Option<Arc<dyn ObjectStore>>,

    /// If true, the factory fails each build after it has built the engine, so the engine's
    /// background work has started before the build fails.
    fails_after_building: bool,

    configurations: Arc<Mutex<Vec<StorageFactoryConfiguration>>>,

    /// The engine of the factory's last successful build.
    last_engine: Arc<Mutex<Option<ArcDynStorage>>>,
}

impl RecordingFactory {
    /// Returns a factory for `scheme` whose builds succeed.
    pub(crate) fn new(scheme: &'static str) -> Self {
        Self {
            scheme,
            object_store: None,
            fails_after_building: false,
            configurations: Arc::default(),
            last_engine: Arc::default(),
        }
    }

    /// Returns a factory for `scheme` whose engines store to `object_store`.
    pub(crate) fn over_object_store(
        scheme: &'static str,
        object_store: Arc<dyn ObjectStore>,
    ) -> Self {
        Self {
            object_store: Some(object_store),
            ..Self::new(scheme)
        }
    }

    /// Returns a factory for `scheme` that fails each build after it has built the engine.
    pub(crate) fn failing_after_building(scheme: &'static str) -> Self {
        Self {
            fails_after_building: true,
            ..Self::new(scheme)
        }
    }

    /// Returns how many engines the factory has built.
    pub(crate) fn engines_built(&self) -> usize {
        self.configurations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Returns the token that stops the last engine that the factory built.
    pub(crate) fn storage_cancellation(&self) -> Result<CancellationToken> {
        self.configurations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last()
            .map(|configuration| configuration.cancellation.clone())
            .ok_or_else(|| anyhow!("the factory has not built an engine"))
    }

    /// Returns the engine of the factory's last successful build.
    pub(crate) fn last_engine(&self) -> Result<ArcDynStorage> {
        self.last_engine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| anyhow!("the factory has not returned an engine"))
    }
}

impl Display for RecordingFactory {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "the test's engine ({}://)", self.scheme)
    }
}

#[async_trait]
impl StorageFactory for RecordingFactory {
    fn scheme(&self) -> nisshi_storage::Result<Regex> {
        Regex::new(&format!("^{}$", self.scheme)).map_err(Into::into)
    }

    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities::default()
    }

    async fn build(
        &self,
        configuration: StorageFactoryConfiguration,
    ) -> nisshi_storage::Result<ArcDynStorage> {
        // The factory records the configuration only once the engine exists, so a test that
        // reads its token knows that an engine started.
        let engine = match &self.object_store {
            Some(object_store) => Arc::new(Box::new(
                DynoStore::new(
                    &configuration.cluster,
                    configuration.node_id,
                    Arc::clone(object_store),
                )?
                .advertised_listener(configuration.advertised_listener.clone())
                .schemas(configuration.schema_registry.clone())
                .lake(configuration.lake_house.clone()),
            )) as ArcDynStorage,

            None => MemoryEngineFactory.build(configuration.clone()).await?,
        };

        self.configurations
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(configuration);

        if self.fails_after_building {
            drop(engine);
            return Err(Error::Message(format!(
                "{self} fails after building its engine"
            )));
        }

        _ = self
            .last_engine
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .replace(Arc::clone(&engine));

        Ok(engine)
    }
}
