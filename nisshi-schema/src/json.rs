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

//! JSON schema

use std::collections::BTreeMap;

use crate::{
    ARROW_LIST_FIELD_NAME, AsJsonValue, AsKafkaRecord, Error, Generator, Result, Validator,
};

use bytes::Bytes;

use serde_json::{Map, Value};

use nisshi_sans_io::{ErrorCode, record::inflated::Batch};
use tracing::{debug, instrument, warn};

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
mod arrow;

#[derive(Debug, Default)]
pub struct Schema {
    key: Option<jsonschema::Validator>,
    value: Option<jsonschema::Validator>,

    #[allow(dead_code)]
    ids: BTreeMap<String, i32>,
}

#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum MessageKind {
    Key,
    Meta,
    Value,
}

impl AsRef<str> for MessageKind {
    fn as_ref(&self) -> &str {
        match self {
            MessageKind::Key => "key",
            MessageKind::Meta => "meta",
            MessageKind::Value => "value",
        }
    }
}

/// Parses the key or value of a record, which the schema has a schema for, as JSON.
///
/// A record that is missing or not JSON is `INVALID_RECORD`, and the error holds no part of the
/// record. [`validate`] and [`json_value`] both parse through this function, so that a produce and
/// a consume refuse the same records.
fn parse(encoded: Option<Bytes>) -> Result<Value> {
    encoded.map_or(Err(Error::Api(ErrorCode::InvalidRecord)), |encoded| {
        serde_json::from_slice(&encoded[..]).map_err(|err| {
            warn!(?err, len = encoded.len());
            Error::Api(ErrorCode::InvalidRecord)
        })
    })
}

fn validate(validator: Option<&jsonschema::Validator>, encoded: Option<Bytes>) -> Result<()> {
    debug!(validator = ?validator, len = ?encoded.as_ref().map(Bytes::len));

    validator
        .map_or(Ok(()), |validator| {
            parse(encoded).and_then(|instance| {
                validator
                    .validate(&instance)
                    .inspect_err(|err| {
                        warn!(
                            instance_path = %err.instance_path(),
                            schema_path = %err.schema_path(),
                            ?validator
                        );
                    })
                    .map_err(|_err| Error::Api(ErrorCode::InvalidRecord))
            })
        })
        .inspect(|r| debug!(?r))
        .inspect_err(|err| warn!(?err))
}

/// Compiles the JSON schema of a record's key or value into a validator.
///
/// Returns [`Error::InvalidJsonSchema`] if the schema does not compile. A topic with such a schema
/// then refuses every produce, instead of accepting records that nothing validates.
fn validator(message_kind: MessageKind, schema: &Value) -> Result<jsonschema::Validator> {
    jsonschema::validator_for(schema).map_err(|err| Error::InvalidJsonSchema {
        message_kind: message_kind.as_ref().to_owned(),
        reason: err.to_string(),
    })
}

impl TryFrom<Bytes> for Schema {
    type Error = Error;

    fn try_from(encoded: Bytes) -> Result<Self, Self::Error> {
        debug!(encoded = &encoded[..]);
        const PROPERTIES: &str = "properties";

        let mut schema = serde_json::from_slice::<Value>(&encoded[..])?;

        let key = schema
            .get(PROPERTIES)
            .and_then(|properties| properties.get(MessageKind::Key.as_ref()))
            .inspect(|key| debug!(?key))
            .map(|key| validator(MessageKind::Key, key))
            .transpose()?;

        let value = schema
            .get(PROPERTIES)
            .and_then(|properties| properties.get(MessageKind::Value.as_ref()))
            .inspect(|value| debug!(?value))
            .map(|value| validator(MessageKind::Value, value))
            .transpose()?;

        let meta =
            serde_json::from_slice::<Value>(&Bytes::from_static(include_bytes!("meta.json")))
                .inspect(|meta| debug!(%meta))?;

        _ = schema
            .get_mut(PROPERTIES)
            .and_then(|properties| properties.as_object_mut())
            .inspect(|properties| debug!(?properties))
            .and_then(|object| object.insert(MessageKind::Meta.as_ref().to_owned(), meta));

        let ids = field_ids(&schema);
        debug!(?ids);

        Ok(Self { key, value, ids })
    }
}

impl Validator for Schema {
    #[instrument(skip(self, batch), ret)]
    fn validate(&self, batch: &Batch) -> Result<()> {
        for record in &batch.records {
            debug!(?record);

            validate(self.key.as_ref(), record.key.clone())
                .and(validate(self.value.as_ref(), record.value.clone()))?
        }

        Ok(())
    }
}

impl AsKafkaRecord for Schema {
    fn as_kafka_record(&self, value: &Value) -> Result<nisshi_sans_io::record::Builder> {
        let mut builder = nisshi_sans_io::record::Record::builder();

        if let Some(value) = value.get(MessageKind::Key.as_ref())
            && self.key.is_some()
        {
            builder = builder.key(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?);
        }

        if let Some(value) = value.get(MessageKind::Value.as_ref())
            && self.value.is_some()
        {
            builder = builder.value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?);
        }

        Ok(builder)
    }
}

impl Generator for Schema {
    fn generate(&self) -> Result<nisshi_sans_io::record::Builder> {
        todo!()
    }
}

/// The JSON value of a record's key or value, or `Null` when the schema has no schema for it.
///
/// This function parses the record but does not validate it against the schema, because a
/// consumer prints what the topic holds. Avro and Protobuf cannot print a record that breaks its
/// schema, since they decode it with the schema.
fn json_value(validator: Option<&jsonschema::Validator>, encoded: Option<Bytes>) -> Result<Value> {
    validator.map_or(Ok(Value::Null), |_| parse(encoded))
}

impl AsJsonValue for Schema {
    fn as_json_value(&self, batch: &Batch) -> Result<Value> {
        batch
            .records
            .iter()
            .map(|record| {
                let key = json_value(self.key.as_ref(), record.key.clone())?;
                let value = json_value(self.value.as_ref(), record.value.clone())?;

                Ok(Value::Object(Map::from_iter([
                    (MessageKind::Key.as_ref().to_owned(), key),
                    (MessageKind::Value.as_ref().to_owned(), value),
                ])))
            })
            .collect::<Result<Vec<_>>>()
            .map(Value::Array)
    }
}

#[instrument(skip(schema), ret)]
fn field_ids(schema: &Value) -> BTreeMap<String, i32> {
    fn field_ids_with_path(path: &[&str], schema: &Value, id: &mut i32) -> BTreeMap<String, i32> {
        debug!(?path, %schema, id);

        let mut ids = BTreeMap::new();

        match schema.get("type").and_then(|r#type| r#type.as_str()) {
            Some("object") => {
                if let Some(properties) = schema
                    .get("properties")
                    .and_then(|properties| properties.as_object())
                {
                    for (k, v) in properties {
                        let mut path = Vec::from(path);
                        path.push(k);

                        _ = ids.insert(path.join("."), *id);
                        *id += 1;

                        ids.extend(field_ids_with_path(&path[..], v, id))
                    }
                }
            }

            Some("array") => {
                let mut path = Vec::from(path);
                path.push(ARROW_LIST_FIELD_NAME);
                _ = ids.insert(path.join("."), *id);
                *id += 1;

                if let Some(items) = schema.get("items") {
                    debug!(?items);

                    ids.extend(field_ids_with_path(&path[..], items, id))
                }
            }

            None | Some(_) => (),
        }

        ids
    }

    let mut ids = BTreeMap::new();
    let mut id = 1;
    let kinds = [MessageKind::Meta, MessageKind::Key, MessageKind::Value];

    for kind in kinds {
        if schema
            .get("properties")
            .and_then(|schema| schema.get(kind.as_ref()))
            .inspect(|schema| debug!(?kind, ?schema))
            .is_some()
        {
            _ = ids.insert(kind.as_ref().into(), id);
            id += 1;
        }
    }

    for kind in kinds {
        if let Some(schema) = schema
            .get("properties")
            .and_then(|schema| schema.get(kind.as_ref()))
            .inspect(|schema| debug!(?kind, ?schema))
        {
            ids.extend(field_ids_with_path(&[kind.as_ref()], schema, &mut id));
        }
    }

    ids
}

#[cfg(test)]
mod tests;
