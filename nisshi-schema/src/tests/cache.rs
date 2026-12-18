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

//! How the registry reads and caches a topic's schema, and what a lookup returns when a read
//! fails.

use std::{assert_matches, sync::Arc};

use nisshi_sans_io::{
    ErrorCode,
    record::{Record, inflated::Batch},
};
use object_store::{ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};
use serde_json::json;

use super::scripted_store::ScriptedStore;
use crate::{Error, Registry, Result};

/// Returns a store holding a JSON schema for `topic`, and a registry over it that has not read
/// the schema yet.
async fn registry_over_scripted_store(topic: &str) -> Result<(Arc<ScriptedStore>, Registry)> {
    let in_memory = Arc::new(InMemory::new());
    let payload = PutPayload::from(serde_json::to_vec(&json!({"type": "object"}))?);
    _ = in_memory
        .put(&Path::from(format!("{topic}.json")), payload)
        .await?;

    let object_store = Arc::new(ScriptedStore::new(in_memory));
    let registry = Registry::new(Arc::clone(&object_store));
    Ok((object_store, registry))
}

#[tokio::test]
async fn failed_read_of_a_schema_is_an_error_not_a_missing_schema() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;
    object_store.fail_next_read_of("pqr.json");

    assert_matches!(registry.schema("pqr").await, Err(Error::ObjectStore(_)));
    Ok(())
}

#[tokio::test]
async fn validation_answers_a_failed_schema_read_with_a_storage_error() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;
    object_store.fail_next_read_of("pqr.json");
    let batch = Batch::builder()
        .record(Record::builder().value(Some(serde_json::to_vec(&json!({}))?.into())))
        .build()?;

    assert_matches!(
        registry.validate("pqr", &batch).await,
        Err(Error::Api(ErrorCode::KafkaStorageError))
    );
    Ok(())
}
