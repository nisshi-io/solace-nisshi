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
//! fails or two lookups read at once.

use std::{assert_matches, pin::pin, sync::Arc, time::Duration};

use bytes::Bytes;
use nisshi_sans_io::{
    ErrorCode,
    record::{Record, inflated::Batch},
};
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};
use serde_json::json;

use super::scripted_store::ScriptedStore;
use crate::{Error, Registry, Result, Schema};
use tokio::time::{advance, timeout};

/// Changes only the store, not the registry's cache: replaces the JSON schema of `topic` with an
/// Avro schema, which the registry returns only if it reads the store again.
async fn replace_with_avro(object_store: &impl ObjectStore, topic: &str) -> Result<()> {
    object_store
        .delete(&Path::from(format!("{topic}.json")))
        .await?;
    let payload = PutPayload::from(Bytes::from_static(super::PQR_AVRO));
    _ = object_store
        .put(&Path::from(format!("{topic}.avsc")), payload)
        .await?;
    Ok(())
}

/// Puts a JSON schema for `topic` in an empty store, and returns the store and a registry over
/// it that has already read the schema, so the schema is in the registry's cache from now on.
async fn registry_with_cached_json_schema(
    topic: &str,
    cache_expiry_after: Option<Duration>,
) -> Result<(Arc<InMemory>, Registry)> {
    let object_store = Arc::new(InMemory::new());
    let payload = PutPayload::from(serde_json::to_vec(&json!({"type": "object"}))?);
    _ = object_store
        .put(&Path::from(format!("{topic}.json")), payload)
        .await?;

    let registry = Registry::builder(Arc::clone(&object_store))
        .with_cache_expiry_after(cache_expiry_after)
        .build();
    assert_matches!(registry.schema(topic).await?, Some(Schema::Json(_)));

    Ok((object_store, registry))
}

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

const EXPIRY: Duration = Duration::from_secs(3_600);

#[tokio::test(start_paused = true)]
async fn schema_without_an_expiry_is_read_once() -> Result<()> {
    let (object_store, registry) = registry_with_cached_json_schema("pqr", None).await?;
    replace_with_avro(object_store.as_ref(), "pqr").await?;
    advance(Duration::from_secs(365 * 24 * 3_600)).await;

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn schema_is_not_read_again_until_its_expiry_has_passed() -> Result<()> {
    let (object_store, registry) = registry_with_cached_json_schema("pqr", Some(EXPIRY)).await?;
    replace_with_avro(object_store.as_ref(), "pqr").await?;
    advance(EXPIRY).await;

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn schema_past_its_expiry_is_read_again() -> Result<()> {
    let (object_store, registry) = registry_with_cached_json_schema("pqr", Some(EXPIRY)).await?;
    replace_with_avro(object_store.as_ref(), "pqr").await?;
    advance(EXPIRY + Duration::from_millis(1)).await;

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Avro(_)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn schema_read_again_is_cached_for_a_new_expiry() -> Result<()> {
    let (object_store, registry) = registry_with_cached_json_schema("pqr", Some(EXPIRY)).await?;
    replace_with_avro(object_store.as_ref(), "pqr").await?;
    advance(EXPIRY + Duration::from_millis(1)).await;
    assert_matches!(registry.schema("pqr").await?, Some(Schema::Avro(_)));

    // The store no longer has a schema, so only the cache can return the Avro one.
    object_store.delete(&Path::from("pqr.avsc")).await?;
    advance(EXPIRY).await;

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Avro(_)));
    Ok(())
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

#[tokio::test(start_paused = true)]
async fn lookup_never_returns_an_older_schema_after_a_newer_one() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;

    // The first lookup fetches the JSON schema, and is held before it caches it.
    object_store.hold_next_read_of("pqr.json");
    let first = tokio::spawn({
        let registry = registry.clone();
        async move { registry.schema("pqr").await }
    });
    object_store.read_is_held().await;

    // The schema changes to Avro while the first lookup is held, and a second lookup starts.
    // It has a second, on the paused clock, to finish while the first lookup is still held.
    replace_with_avro(object_store.as_ref(), "pqr").await?;
    let mut second = pin!(registry.schema("pqr"));
    let second_before_release = timeout(Duration::from_secs(1), &mut second).await;

    object_store.release();
    assert_matches!(first.await.expect("first lookup")?, Some(Schema::Json(_)));
    let second = match second_before_release {
        Ok(second) => second?,
        Err(_elapsed) => second.await?,
    };

    // Whatever the second lookup returned, a later lookup returns the same schema, not an older
    // one.
    let later = registry.schema("pqr").await?;
    assert_matches!(
        (second, later),
        (Some(Schema::Json(_)), Some(Schema::Json(_)))
            | (Some(Schema::Avro(_)), Some(Schema::Avro(_)))
    );
    Ok(())
}
