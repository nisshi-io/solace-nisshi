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

use crate::{AsJsonValue, AsKafkaRecord, Error, Generator, Result, Validator};

use bytes::Bytes;

use serde_json::{Map, Value};

use nisshi_sans_io::{ErrorCode, record::inflated::Batch};
use tracing::{debug, instrument, warn};

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
mod arrow;

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
mod declared;

#[derive(Debug)]
pub struct Schema {
    key: Option<jsonschema::Validator>,
    value: Option<jsonschema::Validator>,

    /// The JSON schema of the record's key, which the lake's columns are declared from.
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    key_schema: Option<Value>,

    /// The JSON schema of the record's value, which the lake's columns are declared from.
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    value_schema: Option<Value>,

    /// The columns of the topic's table in each lake, declared the first time that a lake needs
    /// them. A schema whose columns take the resolver past its limits then fails only on a broker
    /// that writes a lake, instead of refusing every produce to the topic.
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    lake_columns: std::sync::OnceLock<Result<declared::LakeColumns>>,
}

#[derive(Copy, Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub(crate) enum MessageKind {
    Key,
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    Meta,
    Value,
}

impl AsRef<str> for MessageKind {
    fn as_ref(&self) -> &str {
        match self {
            MessageKind::Key => "key",
            #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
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

/// Compiles the JSON schema of a record's key or value into a validator, which checks `format`.
///
/// Since draft 2019-09, `format` is only an annotation unless a validator is asked to check it. The
/// lake stores a `date-time` or a `date` in a typed column, which needs a valid value, so the
/// validator checks each format that the schema's draft defines. It ignores any other format.
///
/// Returns [`Error::InvalidJsonSchema`] if the schema does not compile. A topic with such a schema
/// then refuses every produce, instead of accepting records that nothing validates.
fn validator(message_kind: MessageKind, schema: &Value) -> Result<jsonschema::Validator> {
    jsonschema::options()
        .should_validate_formats(true)
        .build(schema)
        .map_err(|err| Error::InvalidJsonSchema {
            message_kind: message_kind.as_ref().to_owned(),
            reason: err.to_string(),
        })
}

impl TryFrom<Bytes> for Schema {
    type Error = Error;

    fn try_from(encoded: Bytes) -> Result<Self, Self::Error> {
        debug!(encoded = &encoded[..]);
        const PROPERTIES: &str = "properties";

        let schema = serde_json::from_slice::<Value>(&encoded[..])?;
        let key_schema = schema
            .get(PROPERTIES)
            .and_then(|properties| properties.get(MessageKind::Key.as_ref()))
            .inspect(|key| debug!(?key));
        let value_schema = schema
            .get(PROPERTIES)
            .and_then(|properties| properties.get(MessageKind::Value.as_ref()))
            .inspect(|value| debug!(?value));

        let key = key_schema
            .map(|key| validator(MessageKind::Key, key))
            .transpose()?;
        let value = value_schema
            .map(|value| validator(MessageKind::Value, value))
            .transpose()?;

        Ok(Self {
            key,
            value,
            #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
            key_schema: key_schema.cloned(),
            #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
            value_schema: value_schema.cloned(),
            #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
            lake_columns: std::sync::OnceLock::new(),
        })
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

#[cfg(test)]
mod tests;
