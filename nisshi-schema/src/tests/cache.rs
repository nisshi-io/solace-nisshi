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

//! How the registry reads and caches a topic's schema, what a lookup returns when a read fails
//! or several lookups read at once, and that a topic's load lock lasts only while lookups use it.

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

    assert_matches!(registry.schema("pqr").await, Err(Error::SchemaRead(_)));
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

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
#[tokio::test]
async fn lake_validation_answers_a_failed_schema_read_with_a_storage_error() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;
    let registry = registry.with_lake(crate::lake::LakeHouseType::Parquet);
    object_store.fail_next_read_of("pqr.json");
    let batch = Batch::builder()
        .record(Record::builder().value(Some(serde_json::to_vec(&json!({}))?.into())))
        .build()?;

    assert_matches!(
        registry.validate_for_lake("pqr", &batch, true).await,
        Err(Error::Api(ErrorCode::KafkaStorageError))
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lookup_that_waits_for_another_lookup_uses_the_schema_it_read() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;

    // The first lookup fetches the JSON schema, and is held before it caches it.
    object_store.hold_next_read_of("pqr.json");
    let first = tokio::spawn({
        let registry = registry.clone();
        async move { registry.schema("pqr").await }
    });
    object_store.read_is_held().await;

    // The schema changes to Avro while the first lookup is held, and a second lookup starts.
    // On the paused clock, the timeout fires only once the second lookup can make no progress.
    replace_with_avro(object_store.as_ref(), "pqr").await?;
    let mut second = pin!(registry.schema("pqr"));
    assert!(
        timeout(Duration::from_secs(1), &mut second).await.is_err(),
        "the second lookup waits while the first one reads the store"
    );

    // Once the first lookup has cached the schema it read, the second one takes that schema from
    // the cache rather than reading Avro from the store, and so does every later lookup.
    object_store.release();
    assert_matches!(first.await.expect("first lookup")?, Some(Schema::Json(_)));
    assert_matches!(second.await?, Some(Schema::Json(_)));
    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    assert!(registry.loads.lock()?.is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lookups_that_wait_share_the_read_that_finds_no_schema() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;

    // The first lookup of a topic with no schema file is held after it reads `.proto`.
    object_store.hold_next_read_of("xyz.proto");
    let first = tokio::spawn({
        let registry = registry.clone();
        async move { registry.schema("xyz").await }
    });
    object_store.read_is_held().await;

    // Three more lookups start, and wait for the first one, sharing its lock.
    let mut waiters = (0..3)
        .map(|_| {
            let registry = registry.clone();
            tokio::spawn(async move { registry.schema("xyz").await })
        })
        .collect::<Vec<_>>();
    assert!(
        timeout(Duration::from_secs(1), &mut waiters[0])
            .await
            .is_err()
    );
    assert_eq!(1, registry.loads.lock()?.len());

    object_store.release();
    assert_matches!(first.await.expect("first lookup")?, None);
    for waiter in waiters {
        assert_matches!(waiter.await.expect("waiting lookup")?, None);
    }

    // The first lookup read each format once, and the lookups that waited read nothing.
    for format in ["xyz.proto", "xyz.json", "xyz.avsc"] {
        assert_eq!(1, object_store.reads_of(format), "{format}");
    }
    assert!(registry.loads.lock()?.is_empty());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lookup_after_a_read_that_found_no_schema_reads_again() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;
    assert_matches!(registry.schema("xyz").await?, None);

    let payload = PutPayload::from(serde_json::to_vec(&json!({"type": "object"}))?);
    _ = object_store.put(&Path::from("xyz.json"), payload).await?;

    assert_matches!(registry.schema("xyz").await?, Some(Schema::Json(_)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lookup_cancelled_while_it_waits_leaves_no_load_lock() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;

    object_store.hold_next_read_of("pqr.json");
    let first = tokio::spawn({
        let registry = registry.clone();
        async move { registry.schema("pqr").await }
    });
    object_store.read_is_held().await;

    // A second lookup waits for the first one's lock, and is dropped while it waits.
    {
        let mut second = pin!(registry.schema("pqr"));
        assert!(timeout(Duration::from_secs(1), &mut second).await.is_err());
    }

    object_store.release();
    assert_matches!(first.await.expect("first lookup")?, Some(Schema::Json(_)));
    assert!(registry.loads.lock()?.is_empty());
    Ok(())
}

/// A lookup that missed the cache can take the topic's lock only after another lookup has cached
/// the schema and released the topic's last hold. Calling `load` directly puts the lookup at that
/// point: the schema is cached, and no lookup holds the topic's lock.
#[tokio::test(start_paused = true)]
async fn lookup_that_takes_a_new_lock_after_another_cached_the_schema_uses_the_cache() -> Result<()>
{
    let (object_store, registry) = registry_with_cached_json_schema("pqr", None).await?;
    object_store.delete(&Path::from("pqr.json")).await?;

    assert_matches!(registry.load("pqr").await?, Some(Schema::Json(_)));
    Ok(())
}

/// As above, with the file replaced rather than removed: the read under the new lock doesn't
/// replace the cached schema.
#[tokio::test(start_paused = true)]
async fn lookup_that_takes_a_new_lock_after_another_cached_the_schema_keeps_the_cache() -> Result<()>
{
    let (object_store, registry) = registry_with_cached_json_schema("pqr", None).await?;
    replace_with_avro(object_store.as_ref(), "pqr").await?;

    assert_matches!(registry.load("pqr").await?, Some(Schema::Json(_)));
    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lookups_that_wait_share_a_failed_read() -> Result<()> {
    let (object_store, registry) = registry_over_scripted_store("pqr").await?;

    // The first lookup's read of the JSON schema is held, and then fails.
    object_store.hold_then_fail_next_read_of("pqr.json");
    let first = tokio::spawn({
        let registry = registry.clone();
        async move { registry.schema("pqr").await }
    });
    object_store.read_is_held().await;

    let mut waiters = (0..3)
        .map(|_| {
            let registry = registry.clone();
            tokio::spawn(async move { registry.schema("pqr").await })
        })
        .collect::<Vec<_>>();
    assert!(
        timeout(Duration::from_secs(1), &mut waiters[0])
            .await
            .is_err()
    );

    object_store.release();
    assert_matches!(
        first.await.expect("first lookup"),
        Err(Error::SchemaRead(_))
    );
    for waiter in waiters {
        assert_matches!(
            waiter.await.expect("waiting lookup"),
            Err(Error::SchemaRead(_))
        );
    }
    assert_eq!(1, object_store.reads_of("pqr.json"));

    // A lookup that starts after the failed read reads the store again.
    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    assert_eq!(2, object_store.reads_of("pqr.json"));
    assert!(registry.loads.lock()?.is_empty());
    Ok(())
}
