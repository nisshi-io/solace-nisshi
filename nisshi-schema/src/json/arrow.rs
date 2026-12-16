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

use std::{any::type_name_of_val, collections::BTreeMap, sync::Arc};

use crate::{
    ARROW_LIST_FIELD_NAME, AsArrow, Error, Result,
    json::{MessageKind, Schema},
    lake::LakeHouseType,
};

use arrow::{
    array::{
        ArrayBuilder, BooleanBuilder, Float64Builder, Int64Builder, ListBuilder, NullBuilder,
        StringBuilder, StructBuilder,
    },
    datatypes::{DataType, Field, FieldRef, Fields, Schema as ArrowSchema},
    record_batch::RecordBatch,
};

use chrono::{DateTime, Datelike};

use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use serde_json::{Value, json};

use nisshi_sans_io::record::inflated::Batch;
use tracing::{debug, error, instrument};

const NULLABLE: bool = true;

struct Record {
    meta: Value,
    key: Option<Value>,
    value: Option<Value>,
}

fn sort_dedup(mut input: Vec<DataType>) -> Vec<DataType> {
    input.sort();
    input.dedup();
    input
}

impl Schema {
    fn new_list_field(&self, path: &[&str], data_type: DataType) -> Field {
        self.new_field(path, ARROW_LIST_FIELD_NAME, data_type)
    }

    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    fn new_field(&self, path: &[&str], name: &str, data_type: DataType) -> Field {
        debug!(?path, name, ?data_type, ids = ?self.ids);

        let path = {
            let mut path = Vec::from(path);
            path.push(name);
            path.join(".")
        };

        Field::new(name.to_owned(), data_type, NULLABLE).with_metadata(
            self.ids
                .get(path.as_str())
                .inspect(|field_id| debug!(?path, field_id))
                .map(|field_id| (PARQUET_FIELD_ID_META_KEY.to_string(), field_id.to_string()))
                .into_iter()
                .collect(),
        )
    }

    #[cfg(not(any(feature = "parquet", feature = "iceberg", feature = "delta")))]
    fn new_field(&self, path: &[&str], name: &str, data_type: DataType) -> Field {
        debug!(?path, name, ?data_type, ids = ?self.ids);

        Field::new(name.to_owned(), data_type, NULLABLE)
    }

    fn data_type(&self, path: &[&str], value: &Value) -> Result<DataType> {
        match value {
            Value::Null => Ok(DataType::Null),

            Value::Bool(_) => Ok(DataType::Boolean),

            Value::Number(value) => {
                if value.is_i64() | value.is_u64() {
                    Ok(DataType::Int64)
                } else {
                    Ok(DataType::Float64)
                }
            }

            Value::String(_) => Ok(DataType::Utf8),

            // The type of an array's items must use the path of the list's element field,
            // because `data_type_builder` and the schema's field ids use that path. If the
            // two paths differ, the field ids differ, and Arrow panics when it builds the
            // list.
            Value::Array(values) => self
                .common_data_type(&append_path(path, ARROW_LIST_FIELD_NAME)[..], values)
                .map(|data_type| {
                    DataType::List(FieldRef::new(self.new_list_field(path, data_type)))
                }),

            Value::Object(object) => object
                .iter()
                .map(|(k, v)| {
                    let child_path = {
                        let mut path = Vec::from(path);
                        path.push(k.as_str());
                        path
                    };

                    self.data_type(&child_path[..], v)
                        .map(|data_type| self.new_field(path, k, data_type))
                })
                .collect::<Result<Vec<_>>>()
                .map(Fields::from)
                .map(DataType::Struct),
        }
        .inspect(|data_type| debug!(?path, ?data_type))
        .inspect_err(|err| error!(?err, ?path))
    }

    fn common_data_type(&self, path: &[&str], values: &[Value]) -> Result<DataType> {
        debug!(?path, values = values.len());

        values
            .iter()
            .map(|value| self.data_type(path, value))
            .inspect(|data_type| debug!(?data_type))
            .collect::<Result<Vec<_>>>()
            .map(sort_dedup)
            .inspect(|data_types| debug!(?data_types))
            .and_then(|data_types| {
                data_types
                    .iter()
                    .cloned()
                    .try_fold(DataType::Null, |merged, data_type| {
                        self.merge_data_types(path, merged, data_type)
                    })
                    .ok_or(Error::NoCommonType(data_types))
            })
            .inspect(|data_type| debug!(?path, ?data_type))
            .inspect_err(|err| error!(?err, ?path))
    }

    /// Returns the data type that holds every value of both data types, or `None` if no data
    /// type does.
    ///
    /// Null merges into any data type, and an integer merges into a float. A merged struct
    /// holds each field of either struct, in order of name, so that the order does not depend
    /// on which value came first.
    fn merge_data_types(&self, path: &[&str], left: DataType, right: DataType) -> Option<DataType> {
        match (left, right) {
            (left, right) if left == right => Some(left),

            (DataType::Null, other) | (other, DataType::Null) => Some(other),

            (DataType::Int64, DataType::Float64) | (DataType::Float64, DataType::Int64) => {
                Some(DataType::Float64)
            }

            (DataType::List(left), DataType::List(right)) => self
                .merge_data_types(
                    &append_path(path, ARROW_LIST_FIELD_NAME)[..],
                    left.data_type().to_owned(),
                    right.data_type().to_owned(),
                )
                .map(|element| DataType::List(FieldRef::new(self.new_list_field(path, element)))),

            (DataType::Struct(left), DataType::Struct(right)) => {
                let mut merged = BTreeMap::<&str, DataType>::new();

                for field in left.iter().chain(right.iter()) {
                    let data_type = match merged.remove(field.name().as_str()) {
                        Some(previous) => self.merge_data_types(
                            &append_path(path, field.name())[..],
                            previous,
                            field.data_type().to_owned(),
                        )?,
                        None => field.data_type().to_owned(),
                    };
                    _ = merged.insert(field.name(), data_type);
                }

                Some(DataType::Struct(
                    merged
                        .into_iter()
                        .map(|(name, data_type)| self.new_field(path, name, data_type))
                        .collect(),
                ))
            }

            _ => None,
        }
    }

    fn data_type_builder(&self, path: &[&str], data_type: &DataType) -> Box<dyn ArrayBuilder> {
        debug!(path = path.join("."), ?data_type);

        match data_type {
            DataType::Null => Box::new(NullBuilder::new()),
            DataType::Boolean => Box::new(BooleanBuilder::new()),
            DataType::UInt64 => Box::new(Int64Builder::new()),
            DataType::Int64 => Box::new(Int64Builder::new()),
            DataType::Float64 => Box::new(Float64Builder::new()),
            DataType::Utf8 => Box::new(StringBuilder::new()),

            DataType::List(element) => {
                debug!(?element);

                Box::new(
                    ListBuilder::new(self.data_type_builder(
                        &append_path(path, ARROW_LIST_FIELD_NAME)[..],
                        element.data_type(),
                    ))
                    .with_field(self.new_list_field(path, element.data_type().to_owned())),
                ) as Box<dyn ArrayBuilder>
            }

            DataType::Struct(fields) => {
                debug!(?fields);

                Box::new(StructBuilder::new(
                    fields.to_owned(),
                    fields
                        .iter()
                        .map(|field| {
                            self.data_type_builder(
                                &append_path(path, field.name())[..],
                                field.data_type(),
                            )
                        })
                        .collect::<Vec<_>>(),
                ))
            }

            _ => unimplemented!("unexpected: {}", type_name_of_val(data_type)),
        }
    }
}

fn append_path<'a>(path: &[&'a str], name: &'a str) -> Vec<&'a str> {
    let mut path = Vec::from(path);
    path.push(name);
    path
}

/// Appends a JSON value to a builder of the given data type.
///
/// If the value is null, or an object leaves out a field, the function appends a null. It
/// appends an integer to a float builder as a float.
fn append(data_type: &DataType, value: Value, builder: &mut dyn ArrayBuilder) -> Result<()> {
    debug!(?data_type, builder = type_name_of_val(builder));

    match (data_type, value) {
        (data_type, Value::Null) => append_null(data_type, builder),

        (DataType::Boolean, Value::Bool(value)) => {
            downcast::<BooleanBuilder>(builder).map(|builder| builder.append_value(value))
        }

        // The conversion rejects an integer above i64::MAX, instead of storing it as a float
        // or in an unsigned column, because a float loses precision, and Delta and Iceberg
        // have no unsigned 64-bit type.
        (DataType::Int64, Value::Number(value)) if !value.is_f64() => {
            let value = value
                .as_i64()
                .map(Ok)
                .or_else(|| value.as_u64().map(i64::try_from))
                .transpose()?;
            downcast::<Int64Builder>(builder).map(|builder| builder.append_option(value))
        }

        (DataType::Float64, Value::Number(value)) => {
            downcast::<Float64Builder>(builder).map(|builder| builder.append_option(value.as_f64()))
        }

        (DataType::Utf8, Value::String(value)) => {
            downcast::<StringBuilder>(builder).map(|builder| builder.append_value(value))
        }

        (DataType::List(element), Value::Array(items)) => {
            let builder = downcast::<ListBuilder<Box<dyn ArrayBuilder>>>(builder)?;
            for item in items {
                append(element.data_type(), item, builder.values().as_mut())?;
            }
            builder.append(true);
            Ok(())
        }

        (DataType::Struct(fields), Value::Object(mut object)) => {
            let builder = downcast::<StructBuilder>(builder)?;
            for (field, field_builder) in fields.iter().zip(builder.field_builders_mut()) {
                append(
                    field.data_type(),
                    object.remove(field.name()).unwrap_or(Value::Null),
                    field_builder.as_mut(),
                )?;
            }
            builder.append(true);
            Ok(())
        }

        (data_type, value) => Err(Error::UnsupportedSchemaRuntimeValue(
            data_type.to_owned(),
            crate::json_kind(&value),
        )),
    }
    .inspect_err(|err| error!(?err, ?data_type))
}

/// Appends a null to a builder of the given data type.
fn append_null(data_type: &DataType, builder: &mut dyn ArrayBuilder) -> Result<()> {
    match data_type {
        DataType::Null => downcast::<NullBuilder>(builder).map(NullBuilder::append_null),
        DataType::Boolean => downcast::<BooleanBuilder>(builder).map(BooleanBuilder::append_null),
        DataType::Int64 => downcast::<Int64Builder>(builder).map(Int64Builder::append_null),
        DataType::Float64 => downcast::<Float64Builder>(builder).map(Float64Builder::append_null),
        DataType::Utf8 => downcast::<StringBuilder>(builder).map(StringBuilder::append_null),

        DataType::List(_) => {
            downcast::<ListBuilder<Box<dyn ArrayBuilder>>>(builder).map(ListBuilder::append_null)
        }

        // Arrow requires each child of a struct array to hold one slot for each row of the
        // struct, also for a null row.
        DataType::Struct(fields) => {
            let builder = downcast::<StructBuilder>(builder)?;
            for (field, field_builder) in fields.iter().zip(builder.field_builders_mut()) {
                append_null(field.data_type(), field_builder.as_mut())?;
            }
            builder.append_null();
            Ok(())
        }

        data_type => Err(Error::UnsupportedSchemaRuntimeValue(
            data_type.to_owned(),
            crate::json_kind(&Value::Null),
        )),
    }
}

fn downcast<T: ArrayBuilder>(builder: &mut dyn ArrayBuilder) -> Result<&mut T> {
    builder
        .as_any_mut()
        .downcast_mut::<T>()
        .ok_or(Error::Downcast)
}

impl AsArrow for Schema {
    #[instrument(skip(self, batch))]
    async fn as_arrow(
        &self,
        topic: &str,
        partition: i32,
        batch: &Batch,
        _lake_type: LakeHouseType,
    ) -> Result<RecordBatch> {
        let mut builders = vec![];
        let mut fields = vec![];

        {
            let meta = DateTime::from_timestamp_millis(batch.base_timestamp)
                .as_ref()
                .map(|date_time| {
                    json!({
                    "partition": partition,
                    "timestamp": date_time.to_rfc3339(),
                    "year": date_time.date_naive().year(),
                    "month": date_time.date_naive().month(),
                    "day": date_time.date_naive().day()})
                })
                .unwrap_or(json!({"partition": partition}));

            let data_type = self.common_data_type(&[MessageKind::Meta.as_ref()], &[meta][..])?;

            debug!(?data_type);
            builders.push(self.data_type_builder(&[MessageKind::Meta.as_ref()], &data_type));
            fields.push(self.new_field(&[], MessageKind::Meta.as_ref(), data_type))
        }

        if let Some(data_type) = batch
            .records
            .iter()
            .map(|record| {
                record.key.clone().map_or(Ok(None), |encoded| {
                    serde_json::from_slice::<Value>(&encoded[..])
                        .map(Some)
                        .map_err(Into::into)
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(|values| values.into_iter().flatten().collect::<Vec<_>>())
            .and_then(|values| {
                if values.is_empty() {
                    Ok(None)
                } else {
                    self.common_data_type(&[MessageKind::Key.as_ref()], values.as_slice())
                        .map(Some)
                }
            })
            .inspect(|data_type| debug!(?data_type))?
        {
            builders.push(self.data_type_builder(&[MessageKind::Key.as_ref()], &data_type));
            fields.push(self.new_field(&[], MessageKind::Key.as_ref(), data_type))
        };

        if let Some(data_type) = batch
            .records
            .iter()
            .map(|record| {
                record.value.clone().map_or(Ok(None), |encoded| {
                    serde_json::from_slice::<Value>(&encoded[..])
                        .map(Some)
                        .map_err(Into::into)
                })
            })
            .collect::<Result<Vec<_>>>()
            .map(|values| values.into_iter().flatten().collect::<Vec<_>>())
            .and_then(|values| {
                if values.is_empty() {
                    Ok(None)
                } else {
                    self.common_data_type(&[MessageKind::Value.as_ref()], values.as_slice())
                        .map(Some)
                }
            })
            .inspect(|data_type| debug!(?data_type))?
        {
            builders.push(self.data_type_builder(&[MessageKind::Value.as_ref()], &data_type));
            fields.push(self.new_field(&[], MessageKind::Value.as_ref(), data_type))
        };

        for kv in batch
            .records
            .iter()
            .map(|record| {
                record
                    .key
                    .as_ref()
                    .map(|encoded| serde_json::from_slice::<Value>(&encoded[..]))
                    .transpose()
                    .map_err(Into::into)
                    .and_then(|key| {
                        let meta = DateTime::from_timestamp_millis(batch.record_timestamp(record))
                            .as_ref()
                            .map(|date_time| {
                                json!({
                            "partition": partition,
                            "timestamp": date_time.to_rfc3339(),
                            "year": date_time.date_naive().year(),
                            "month": date_time.date_naive().month(),
                            "day": date_time.date_naive().day()})
                            })
                            .unwrap_or(json!({"partition": partition}));

                        record
                            .value
                            .as_ref()
                            .map(|encoded| serde_json::from_slice::<Value>(&encoded[..]))
                            .transpose()
                            .map_err(Into::into)
                            .map(|value| Record { meta, key, value })
                    })
            })
            .collect::<Result<Vec<_>>>()?
        {
            let mut i = fields.iter().zip(builders.iter_mut());

            let (field, builder) = i
                .next()
                .ok_or_else(|| Error::Message("fields/builders out of sync".into()))?;
            debug!(meta = %kv.meta, ?field);
            append(field.data_type(), kv.meta, builder.as_mut())?;

            if let Some(key) = kv.key {
                let (field, builder) = i
                    .next()
                    .ok_or_else(|| Error::Message("fields/builders out of sync".into()))?;
                debug!(?field);
                append(field.data_type(), key, builder.as_mut())?;
            }

            if let Some(value) = kv.value {
                let (field, builder) = i
                    .next()
                    .ok_or_else(|| Error::Message("fields/builders out of sync".into()))?;
                debug!(?field);
                append(field.data_type(), value, builder.as_mut())?;
            }
        }

        debug!(len = ?builders.iter().map(|builder|builder.len()).collect::<Vec<_>>());

        RecordBatch::try_new(
            Arc::new(ArrowSchema::new(Fields::from(fields))),
            builders
                .iter_mut()
                .map(|builder| builder.finish())
                .collect(),
        )
        .map_err(Into::into)
    }
}

#[cfg(test)]
mod tests;
