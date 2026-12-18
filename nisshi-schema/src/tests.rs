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

mod cache;
mod scripted_store;

use super::*;
use crate::Result;
use bytes::Bytes;
use nisshi_sans_io::record::Record;
use object_store::PutPayload;
use serde_json::json;
use std::{assert_matches, fs::File, sync::Arc, thread};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::EnvFilter;

fn init_tracing() -> Result<DefaultGuard> {
    Ok(tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_level(true)
            .with_line_number(true)
            .with_thread_names(false)
            .with_env_filter(
                EnvFilter::from_default_env()
                    .add_directive(format!("{}=debug", env!("CARGO_CRATE_NAME")).parse()?),
            )
            .with_writer(
                thread::current()
                    .name()
                    .ok_or(Error::Message(String::from("unnamed thread")))
                    .and_then(|name| {
                        File::create(format!("../logs/{}/{name}.log", env!("CARGO_PKG_NAME"),))
                            .map_err(Into::into)
                    })
                    .map(Arc::new)?,
            )
            .finish(),
    ))
}

const DEF_PROTO: &[u8] = br#"
  syntax = 'proto3';

  message Key {
    int32 id = 1;
  }

  message Value {
    string name = 1;
    string email = 2;
  }
"#;

const PQR_AVRO: &[u8] = br#"
    {
        "type": "record",
        "name": "test",
        "fields": [
            {"name": "a", "type": "long", "default": 42},
            {"name": "b", "type": "string"},
            {"name": "c", "type": "long", "default": 43}
        ]
    }
"#;

async fn populate() -> Result<Registry> {
    let _guard = init_tracing()?;

    let object_store = InMemory::new();

    let location = Path::from("abc.json");
    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number",
                "multipleOf": 10
            }
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    _ = object_store.put(&location, payload).await?;

    let location = Path::from("def.proto");
    let payload = PutPayload::from(Bytes::from_static(DEF_PROTO));
    _ = object_store.put(&location, payload).await?;

    let location = Path::from("pqr.avsc");
    let payload = PutPayload::from(Bytes::from_static(PQR_AVRO));
    _ = object_store.put(&location, payload).await?;

    Ok(Registry::new(object_store))
}

#[tokio::test]
async fn abc_valid() -> Result<()> {
    let _guard = init_tracing()?;

    let registry = populate().await?;

    let key = Bytes::from_static(b"5450");

    let batch = Batch::builder()
        .record(Record::builder().key(key.clone().into()))
        .build()?;

    registry.validate("abc", &batch).await?;

    Ok(())
}

#[tokio::test]
async fn abc_invalid() -> Result<()> {
    let _guard = init_tracing()?;
    let registry = populate().await?;

    let key = Bytes::from_static(b"545");

    let batch = Batch::builder()
        .record(Record::builder().key(key.clone().into()))
        .build()?;

    assert!(matches!(
        registry
            .validate("abc", &batch)
            .await
            .inspect_err(|err| debug!(?err)),
        Err(Error::Api(ErrorCode::InvalidRecord))
    ));

    Ok(())
}

#[tokio::test]
async fn pqr_valid() -> Result<()> {
    let _guard = init_tracing()?;
    let registry = populate().await?;

    let key = Bytes::from_static(b"5450");

    let batch = Batch::builder()
        .record(Record::builder().key(key.clone().into()))
        .build()?;

    registry.validate("pqr", &batch).await?;

    Ok(())
}

#[test]
fn error_size_of() -> Result<()> {
    let _guard = init_tracing()?;

    debug!(error = size_of::<Error>());
    debug!(anyhow = size_of::<anyhow::Error>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(arrow = size_of::<ArrowError>());
    debug!(avro_to_json = size_of::<apache_avro::types::Value>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(data_file_builder = size_of::<DataFileBuilderError>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(data_fusion = size_of::<Box<DataFusionError>>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(delta_table = size_of::<Box<DeltaTableError>>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(iceberg = size_of::<Box<::iceberg::Error>>());
    debug!(sans_io = size_of::<nisshi_sans_io::Error>());
    debug!(object_store = size_of::<object_store::Error>());

    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(parquet = size_of::<ParquetError>());

    debug!(parse_filter = size_of::<ParseError>());
    debug!(protobuf_json_mapping = size_of::<protobuf_json_mapping::ParseError>());
    debug!(protobuf_json_mapping_print = size_of::<protobuf_json_mapping::PrintError>());
    debug!(protobuf = size_of::<protobuf::Error>());
    debug!(serde_json = size_of::<serde_json::Error>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(sql_parser = size_of::<datafusion::logical_expr::sqlparser::parser::ParserError>());
    debug!(try_from_int = size_of::<TryFromIntError>());
    debug!(url = size_of::<Url>());
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    debug!(unsupported_schema_runtime_value = size_of::<(DataType, serde_json::Value)>());
    debug!(uuid = size_of::<uuid::Error>());
    Ok(())
}

#[test]
fn redact_url_strips_password_only() -> Result<()> {
    let url = Url::parse("postgres://user:secret@host/db")?;
    let redacted = redact_url(&url);

    assert_eq!(None, redacted.password());
    assert_eq!("user", redacted.username());
    assert_eq!(Some("host"), redacted.host_str());
    assert!(!redacted.as_str().contains("secret"));

    // the original is untouched: it's the value still used to connect
    assert_eq!(Some("secret"), url.password());

    Ok(())
}

#[test]
fn redact_url_leaves_passwordless_url_unchanged() -> Result<()> {
    let url = Url::parse("memory://nisshi/")?;
    assert_eq!(url, redact_url(&url));
    Ok(())
}

#[test]
fn unsupported_schema_registry_url_does_not_leak_password() -> Result<()> {
    let _guard = init_tracing()?;

    let url = Url::parse("bogus://user:secret@host/db")?;
    let err = Builder::try_from(&url).unwrap_err();

    // `Error` has no `#[error(...)]` attributes, so `Display` falls back
    // to `Debug`, e.g. `UnsupportedSchemaRegistryUrl(Url { username:
    // "user", password: None, host: Some(Domain("host")), .. })`.
    let message = err.to_string();
    assert!(!message.contains("secret"));
    assert!(message.contains("\"user\""));
    assert!(message.contains("\"host\""));

    let log = std::fs::read_to_string(format!(
        "../logs/{}/{}.log",
        env!("CARGO_PKG_NAME"),
        thread::current().name().unwrap()
    ))?;
    assert!(!log.contains("secret"));
    assert!(log.contains("user@host"));

    Ok(())
}

/// Puts a JSON schema for `topic` in an empty store, and returns the store and a registry
/// over it, so that a test can replace the schema behind the registry.
async fn json_schema_registry(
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

/// Replaces the JSON schema of `topic` with an Avro schema, which the registry returns only
/// if it reads the store again.
async fn replace_with_avro(object_store: &InMemory, topic: &str) -> Result<()> {
    object_store
        .delete(&Path::from(format!("{topic}.json")))
        .await?;
    let payload = PutPayload::from(Bytes::from_static(PQR_AVRO));
    _ = object_store
        .put(&Path::from(format!("{topic}.avsc")), payload)
        .await?;
    Ok(())
}

#[tokio::test]
async fn schema_without_an_expiry_is_read_once() -> Result<()> {
    let (object_store, registry) = json_schema_registry("pqr", None).await?;
    replace_with_avro(&object_store, "pqr").await?;

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    Ok(())
}

#[tokio::test]
async fn schema_younger_than_its_expiry_is_not_read_again() -> Result<()> {
    let expiry = Duration::from_secs(3_600);
    let (object_store, registry) = json_schema_registry("pqr", Some(expiry)).await?;
    replace_with_avro(&object_store, "pqr").await?;

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Json(_)));
    Ok(())
}

#[tokio::test]
async fn schema_older_than_its_expiry_is_read_again() -> Result<()> {
    let expiry = Duration::from_secs(3_600);
    let (object_store, registry) = json_schema_registry("pqr", Some(expiry)).await?;
    replace_with_avro(&object_store, "pqr").await?;
    for cached in registry.schemas.lock()?.values_mut() {
        cached.loaded_at -= expiry + Duration::from_secs(1);
    }

    assert_matches!(registry.schema("pqr").await?, Some(Schema::Avro(_)));
    Ok(())
}
