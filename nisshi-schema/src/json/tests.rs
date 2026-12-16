// Copyright (c) Solace Corporation
//
// Contributors outside Solace:
//   Enwei Jiao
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

use crate::Registry;

use super::*;

use object_store::{ObjectStoreExt, PutPayload, memory::InMemory, path::Path};

use nisshi_sans_io::record::Record;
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

#[test]
fn assign_field_id() {
    let schema = json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    });

    let ids = field_ids(&schema);

    assert!(ids.contains_key("key"));
    assert!(ids.contains_key("value"));
    assert!(ids.contains_key("value.name"));
    assert!(ids.contains_key("value.email"));
}

#[test]
fn assign_field_id_with_array() {
    let schema = json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
            "value": {
                "type": "array",
                "items": {
                    "type": "string"
                }
            }
        }
    });

    let ids = field_ids(&schema);

    assert!(ids.contains_key("key"));
    assert!(ids.contains_key("value"));
    assert!(ids.contains_key("value.element"));
}

#[tokio::test]
async fn key_only_invalid_record() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let key = serde_json::to_vec(&json!(12320)).map(Bytes::from)?;

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(Record::builder().key(key.clone().into()))
        .build()?;

    assert!(matches!(
        registry.validate(topic, &batch).await,
        Err(Error::Api(ErrorCode::InvalidRecord))
    ));

    Ok(())
}

#[tokio::test]
async fn value_only_invalid_record() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let value = serde_json::to_vec(&json!({
        "name": "alice",
        "email": "alice@example.com"}))
    .map(Bytes::from)?;

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(Record::builder().value(value.clone().into()))
        .build()?;

    assert!(matches!(
        registry.validate(topic, &batch).await,
        Err(Error::Api(ErrorCode::InvalidRecord))
    ));

    Ok(())
}

#[tokio::test]
async fn key_and_value() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let key = serde_json::to_vec(&json!(12320)).map(Bytes::from)?;

    let value = serde_json::to_vec(&json!({
            "name": "alice",
            "email": "alice@example.com"}))
    .map(Bytes::from)?;

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(
            Record::builder()
                .key(key.clone().into())
                .value(value.clone().into()),
        )
        .build()?;

    registry.validate(topic, &batch).await
}

#[tokio::test]
async fn no_schema() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let registry = Registry::new(InMemory::new());

    let key = Bytes::from_static(b"Lorem ipsum dolor sit amet");
    let value = Bytes::from_static(b"Consectetur adipiscing elit");

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(
            Record::builder()
                .key(key.clone().into())
                .value(value.clone().into()),
        )
        .build()?;

    registry.validate(topic, &batch).await
}

#[tokio::test]
async fn empty_schema() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({}))
        .map(Bytes::from)
        .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let key = Bytes::from_static(b"Lorem ipsum dolor sit amet");
    let value = Bytes::from_static(b"Consectetur adipiscing elit");

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(
            Record::builder()
                .key(key.clone().into())
                .value(value.clone().into()),
        )
        .build()?;

    registry.validate(topic, &batch).await
}

#[tokio::test]
async fn key_schema_only() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let key = serde_json::to_vec(&json!(12320)).map(Bytes::from)?;

    let value = Bytes::from_static(b"Consectetur adipiscing elit");

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(
            Record::builder()
                .key(key.clone().into())
                .value(value.clone().into()),
        )
        .build()?;

    registry.validate(topic, &batch).await
}

#[tokio::test]
async fn bad_key() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let key = Bytes::from_static(b"Lorem ipsum dolor sit amet");

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(Record::builder().key(key.clone().into()))
        .build()?;

    assert!(matches!(
        registry.validate(topic, &batch).await,
        Err(Error::Api(ErrorCode::InvalidRecord))
    ));

    Ok(())
}

#[tokio::test]
async fn value_schema_only() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let key = Bytes::from_static(b"Lorem ipsum dolor sit amet");

    let value = serde_json::to_vec(&json!({
                "name": "alice",
                "email": "alice@example.com"}))
    .map(Bytes::from)?;

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(
            Record::builder()
                .key(key.clone().into())
                .value(value.clone().into()),
        )
        .build()?;

    registry.validate(topic, &batch).await
}

#[tokio::test]
async fn bad_value() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "def";

    let payload = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    }))
    .map(Bytes::from)
    .map(PutPayload::from)?;

    let object_store = InMemory::new();
    let location = Path::from(format!("{topic}.json"));
    _ = object_store.put(&location, payload).await?;

    let registry = Registry::new(object_store);

    let value = Bytes::from_static(b"Consectetur adipiscing elit");

    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(Record::builder().value(value.clone().into()))
        .build()?;

    assert!(matches!(
        registry.validate(topic, &batch).await,
        Err(Error::Api(ErrorCode::InvalidRecord))
    ));

    Ok(())
}

#[test]
fn integer_type_can_be_float_dot_zero() -> Result<()> {
    let schema = json!({"type": "integer"});
    let validator = jsonschema::validator_for(&schema)?;

    assert!(validator.is_valid(&json!(42)));
    assert!(validator.is_valid(&json!(-1)));
    assert!(validator.is_valid(&json!(1.0)));

    Ok(())
}

#[test]
fn array_with_items_type_basic_output() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "array",
                "items": {
                    "type": "number"
                }
            }
        }
    }))
    .map_err(Into::into)
    .map(Bytes::from)
    .and_then(Schema::try_from)?;

    assert!(
        schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!([1, 2, 3, 4, 5]))
            .flag()
            .valid
    );

    assert!(
        schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!([-1, 2.3, 3, 4.0, 5]))
            .flag()
            .valid
    );

    assert!(
        !schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!([3, "different", { "types": "of values" }]))
            .flag()
            .valid
    );

    assert!(
        !schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!({"Not": "an array"}))
            .flag()
            .valid,
    );

    Ok(())
}

#[test]
fn array_basic_output() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "array",
            }
        }
    }))
    .map_err(Into::into)
    .map(Bytes::from)
    .and_then(Schema::try_from)?;

    assert!(
        schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!([1, 2, 3, 4, 5]))
            .flag()
            .valid
    );

    assert!(
        schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!([3, "different", { "types": "of values" }]))
            .flag()
            .valid
    );

    assert!(
        !schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!({"Not": "an array"}))
            .flag()
            .valid,
    );

    Ok(())
}

#[test]
fn schema_basic_output() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = serde_json::to_vec(&json!({
        "type": "object",
        "properties": {
            "key": {
                "type": "number"
            },
            "value": {
                "type": "object",
                "properties": {
                    "name": {
                        "type": "string",
                    },
                    "email": {
                        "type": "string",
                        "format": "email"
                    }
                }
            }
        }
    }))
    .map_err(Into::into)
    .map(Bytes::from)
    .and_then(Schema::try_from)?;

    debug!(?schema);

    assert!(
        schema
            .key
            .as_ref()
            .unwrap()
            .evaluate(&json!(12321))
            .flag()
            .valid
    );

    assert!(
        schema
            .value
            .as_ref()
            .unwrap()
            .evaluate(&json!({"name": "alice", "email": "alice@example.com"}))
            .flag()
            .valid
    );

    Ok(())
}

async fn registry_with(topic: &str, schema: &Value) -> Result<Registry> {
    let object_store = InMemory::new();
    _ = object_store
        .put(
            &Path::from(format!("{topic}.json")),
            serde_json::to_vec(schema)
                .map(Bytes::from)
                .map(PutPayload::from)?,
        )
        .await?;

    Ok(Registry::new(object_store))
}

fn encoded(value: &Value) -> Result<Bytes> {
    serde_json::to_vec(value)
        .map(Bytes::from)
        .map_err(Into::into)
}

#[tokio::test]
async fn as_json_value_prints_key_and_value() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "abc";
    let registry = registry_with(
        topic,
        &json!({
            "type": "object",
            "properties": {
                "key": {"type": "number"},
                "value": {"type": "object"}
            }
        }),
    )
    .await?;

    let batch = Batch::builder()
        .record(
            Record::builder()
                .key(encoded(&json!(12320))?.into())
                .value(encoded(&json!({"name": "alice"}))?.into()),
        )
        .record(
            Record::builder()
                .key(encoded(&json!(12321))?.into())
                .value(encoded(&json!({"name": "bob"}))?.into()),
        )
        .build()?;

    let schema = registry.schema(topic).await?.expect("a schema");

    assert_eq!(
        json!([
            {"key": 12320, "value": {"name": "alice"}},
            {"key": 12321, "value": {"name": "bob"}},
        ]),
        schema.as_json_value(&batch)?
    );

    Ok(())
}

#[tokio::test]
async fn as_json_value_is_null_for_a_side_without_a_schema() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "abc";
    let registry = registry_with(
        topic,
        &json!({
            "type": "object",
            "properties": {"value": {"type": "string"}}
        }),
    )
    .await?;

    let batch = Batch::builder()
        .record(Record::builder().value(encoded(&json!("alice"))?.into()))
        .build()?;

    let schema = registry.schema(topic).await?.expect("a schema");

    assert_eq!(
        json!([{"key": null, "value": "alice"}]),
        schema.as_json_value(&batch)?
    );

    Ok(())
}

#[tokio::test]
async fn as_json_value_refuses_a_record_that_is_not_json() -> Result<()> {
    let _guard = init_tracing()?;

    let topic = "abc";
    let registry = registry_with(
        topic,
        &json!({
            "type": "object",
            "properties": {"value": {"type": "string"}}
        }),
    )
    .await?;

    let schema = registry.schema(topic).await?.expect("a schema");

    let not_json = Batch::builder()
        .record(Record::builder().value(Bytes::from_static(b"{not json").into()))
        .build()?;

    assert_matches!(
        schema.as_json_value(&not_json),
        Err(Error::Api(ErrorCode::InvalidRecord))
    );

    let no_value = Batch::builder().record(Record::builder()).build()?;

    assert_matches!(
        schema.as_json_value(&no_value),
        Err(Error::Api(ErrorCode::InvalidRecord))
    );

    Ok(())
}

#[test]
fn key_schema_that_does_not_compile_is_an_error() {
    let schema = Bytes::from(
        serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                // "strin" is not a JSON Schema type.
                "key": { "type": "strin" },
                "value": { "type": "string" }
            }
        }))
        .unwrap(),
    );

    assert_matches!(
        Schema::try_from(schema),
        Err(Error::InvalidJsonSchema { message_kind, .. }) if message_kind == "key"
    );
}

#[test]
fn value_schema_that_does_not_compile_is_an_error() {
    let schema = Bytes::from(
        serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                "key": { "type": "string" },
                // A length is never negative.
                "value": { "type": "string", "minLength": -1 }
            }
        }))
        .unwrap(),
    );

    assert_matches!(
        Schema::try_from(schema),
        Err(Error::InvalidJsonSchema { message_kind, .. }) if message_kind == "value"
    );
}
