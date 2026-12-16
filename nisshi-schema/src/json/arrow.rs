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
mod tests {
    use std::assert_matches;

    use super::*;

    #[cfg(feature = "iceberg")]
    use arrow::util::pretty::pretty_format_batches;

    #[cfg(feature = "iceberg")]
    use datafusion::prelude::*;

    #[cfg(feature = "iceberg")]
    use iceberg::{
        io::FileIO,
        spec::{
            DataFile, DataFileFormat::Parquet, Schema as IcebergSchema,
            SchemaRef as IcebergSchemaRef,
        },
        writer::{
            IcebergWriter, IcebergWriterBuilder,
            base_writer::data_file_writer::DataFileWriterBuilder,
            file_writer::{
                ParquetWriterBuilder,
                location_generator::{DefaultFileNameGenerator, LocationGenerator},
                rolling_writer::RollingFileWriterBuilder,
            },
        },
    };

    #[cfg(feature = "iceberg")]
    use parquet::file::properties::WriterProperties;

    use bytes::Bytes;
    use nisshi_sans_io::record::Record;
    use serde_json::json;
    use std::{fs::File, sync::Arc, thread};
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

    #[cfg(feature = "iceberg")]
    async fn iceberg_write(record_batch: RecordBatch) -> Result<Vec<DataFile>> {
        let iceberg_schema = IcebergSchema::try_from(record_batch.schema().as_ref())
            .map(IcebergSchemaRef::new)
            .inspect(|schema| debug!(?schema))
            .inspect_err(|err| debug!(?err))?;

        let memory = FileIO::new_with_memory();

        #[derive(Clone)]
        struct Location;

        impl LocationGenerator for Location {
            fn generate_location(
                &self,
                _partition_key: Option<&iceberg::spec::PartitionKey>,
                file_name: &str,
            ) -> String {
                format!("abc/{file_name}")
            }
        }

        let parquet_writer_builder =
            ParquetWriterBuilder::new(WriterProperties::default(), iceberg_schema);

        let rolling_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
            parquet_writer_builder,
            memory,
            Location,
            DefaultFileNameGenerator::new("pqr".into(), None, Parquet),
        );

        let mut data_file_writer = DataFileWriterBuilder::new(rolling_writer_builder)
            .build(None)
            .await
            .inspect_err(|err| error!(?err))?;

        data_file_writer
            .write(record_batch)
            .await
            .inspect_err(|err| debug!(?err))?;

        data_file_writer
            .close()
            .await
            .inspect(|data_files| debug!(?data_files))
            .inspect_err(|err| debug!(?err))
            .map_err(Into::into)
    }

    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn key_and_value_as_arrow() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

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

        let kv = [
            (
                json!(12321),
                json!({"name": "alice", "email": "alice@example.com"}),
            ),
            (
                json!(32123),
                json!({"name": "bob", "email": "bob@example.com"}),
            ),
        ];

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(2, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------------------------------------------------------------------------------------+-------+-----------------------------------------+",
            "| meta                                                                                | key   | value                                   |",
            "+-------------------------------------------------------------------------------------+-------+-----------------------------------------+",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 12321 | {email: alice@example.com, name: alice} |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 32123 | {email: bob@example.com, name: bob}     |",
            "+-------------------------------------------------------------------------------------+-------+-----------------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn grade() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../etc/schema/grade.json"
        )))?;

        let kv = if let Value::Array(values) =
            serde_json::from_slice::<Value>(include_bytes!("../../../etc/data/grades.json"))?
        {
            values
                .into_iter()
                .map(|value| {
                    (
                        value.get("key").cloned().unwrap(),
                        value.get("value").cloned().unwrap(),
                    )
                })
                .collect::<Vec<_>>()
        } else {
            vec![]
        };

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                debug!(?key, ?value);

                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(16, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
            "| meta                                                                                | key         | value                                                                                                         |",
            "+-------------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 123-45-6789 | {final: 49.0, first: Aloysius, grade: D-, last: Alfalfa, test1: 40.0, test2: 90.0, test3: 100.0, test4: 83.0} |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 123-12-1234 | {final: 48.0, first: University, grade: D+, last: Alfred, test1: 41.0, test2: 97.0, test3: 96.0, test4: 97.0} |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 567-89-0123 | {final: 44.0, first: Gramma, grade: C, last: Gerty, test1: 41.0, test2: 80.0, test3: 60.0, test4: 40.0}       |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 087-65-4321 | {final: 47.0, first: Electric, grade: B-, last: Android, test1: 42.0, test2: 23.0, test3: 36.0, test4: 45.0}  |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 456-78-9012 | {final: 45.0, first: Fred, grade: A-, last: Bumpkin, test1: 43.0, test2: 78.0, test3: 88.0, test4: 77.0}      |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 234-56-7890 | {final: 46.0, first: Betty, grade: C-, last: Rubble, test1: 44.0, test2: 90.0, test3: 80.0, test4: 90.0}      |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 345-67-8901 | {final: 43.0, first: Cecil, grade: F, last: Noshow, test1: 45.0, test2: 11.0, test3: -1.0, test4: 4.0}        |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 632-79-9939 | {final: 50.0, first: Bif, grade: B+, last: Buff, test1: 46.0, test2: 20.0, test3: 30.0, test4: 40.0}          |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 223-45-6789 | {final: 83.0, first: Andrew, grade: A, last: Airpump, test1: 49.0, test2: 1.0, test3: 90.0, test4: 100.0}     |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 143-12-1234 | {final: 97.0, first: Jim, grade: A+, last: Backus, test1: 48.0, test2: 1.0, test3: 97.0, test4: 96.0}         |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 565-89-0123 | {final: 40.0, first: Art, grade: D+, last: Carnivore, test1: 44.0, test2: 1.0, test3: 80.0, test4: 60.0}      |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 087-75-4321 | {final: 45.0, first: Jim, grade: C+, last: Dandy, test1: 47.0, test2: 1.0, test3: 23.0, test4: 36.0}          |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 456-71-9012 | {final: 77.0, first: Ima, grade: B-, last: Elephant, test1: 45.0, test2: 1.0, test3: 78.0, test4: 88.0}       |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 234-56-2890 | {final: 90.0, first: Benny, grade: B-, last: Franklin, test1: 50.0, test2: 1.0, test3: 90.0, test4: 80.0}     |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 345-67-3901 | {final: 4.0, first: Boy, grade: B, last: George, test1: 40.0, test2: 1.0, test3: 11.0, test4: -1.0}           |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 632-79-9439 | {final: 40.0, first: Harvey, grade: C, last: Heffalump, test1: 30.0, test2: 1.0, test3: 20.0, test4: 30.0}    |",
            "+-------------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn key_as_arrow() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

        let schema = serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                "key": {
                    "type": "number"
                }
            }
        }))
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

        let keys = [json!(12321), json!(23432), json!(34543)];

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for ref key in keys {
                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(3, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------------------------------------------------------------------------------------+-------+",
            "| meta                                                                                | key   |",
            "+-------------------------------------------------------------------------------------+-------+",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 12321 |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 23432 |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 34543 |",
            "+-------------------------------------------------------------------------------------+-------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn primitive_key_and_value_as_arrow() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

        let schema = serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                "key": {
                    "type": "number"
                },
                "value": {
                    "type": "string",
                }
            }
        }))
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

        let kv = [
            (json!(12321), json!("alice@example.com")),
            (json!(32123), json!("bob@example.com")),
        ];

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(2, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------------------------------------------------------------------------------------+-------+-------------------+",
            "| meta                                                                                | key   | value             |",
            "+-------------------------------------------------------------------------------------+-------+-------------------+",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 12321 | alice@example.com |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 32123 | bob@example.com   |",
            "+-------------------------------------------------------------------------------------+-------+-------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn primitive_key_and_array_value_as_arrow() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

        let schema = serde_json::to_vec(&json!({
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
        }))
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

        let kv = [
            (json!(12321), json!(["a", "b", "c"])),
            (json!(32123), json!(["p", "q", "r"])),
        ];

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(2, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------------------------------------------------------------------------------------+-------+-----------+",
            "| meta                                                                                | key   | value     |",
            "+-------------------------------------------------------------------------------------+-------+-----------+",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 12321 | [a, b, c] |",
            "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 32123 | [p, q, r] |",
            "+-------------------------------------------------------------------------------------+-------+-----------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[ignore]
    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn primitive_key_and_array_object_value_as_arrow() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

        let schema = serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                "key": {
                    "type": "number"
                },
                "value": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "quantity": {
                                "type": "integer",
                            },
                            "location": {
                                "type": "string",
                            }
                        }
                    }
                }
            }
        }))
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

        let kv = [
            (
                json!(12321),
                json!([{"quantity": 6, "location": "abc"}, {"quantity": 11, "location": "pqr"}]),
            ),
            (
                json!(32123),
                json!([{"quantity": 3, "location": "abc"},
                       {"quantity": 33, "location": "def"},
                       {"quantity": 21, "location": "xyz"}]),
            ),
        ];

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(3, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------+----------------------------------------------------------------------------------------------+",
            "| key   | value                                                                                        |",
            "+-------+----------------------------------------------------------------------------------------------+",
            "| 12321 | [{location: abc, quantity: 6}, {location: pqr, quantity: 11}]                                |",
            "| 32123 | [{location: abc, quantity: 3}, {location: def, quantity: 33}, {location: xyz, quantity: 21}] |",
            "+-------+----------------------------------------------------------------------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[ignore]
    #[tokio::test]
    #[cfg(feature = "iceberg")]
    async fn primitive_key_and_struct_with_array_field_value_as_arrow() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "def";

        let schema = serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                "key": {
                    "type": "number"
                },
                "value": {
                    "type": "object",
                    "properties": {
                        "zone": {
                            "type": "number",
                        },
                        "locations": {
                            "type": "array",
                            "items": {
                                "type": "string"
                            }
                        }
                    }
                }
            }
        }))
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

        let kv = [
            (
                json!(12321),
                json!({"zone": 6, "locations": ["abc", "def"]}),
            ),
            (json!(32123), json!({"zone": 11, "locations": ["pqr"]})),
        ];

        let batch = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            batch.build()?
        };

        let record_batch = schema
            .as_arrow(topic, 0, &batch, LakeHouseType::Parquet)
            .await?;
        let data_files = iceberg_write(record_batch.clone()).await?;
        assert_eq!(1, data_files.len());
        assert_eq!(2, data_files[0].record_count());

        let ctx = SessionContext::new();

        _ = ctx.register_batch(topic, record_batch)?;
        let df = ctx.sql(format!("select * from {topic}").as_str()).await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------+----------------------------------+",
            "| key   | value                            |",
            "+-------+----------------------------------+",
            "| 12321 | {locations: [abc, def], zone: 6} |",
            "| 32123 | {locations: [pqr], zone: 11}     |",
            "+-------+----------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    /// Returns the `value` column of the batch that the schema makes from the given values,
    /// formatted as a table.
    async fn value_column(schema: Value, values: &[Value]) -> Result<Vec<String>> {
        let schema = serde_json::to_vec(&schema)
            .map_err(Into::into)
            .map(Bytes::from)
            .and_then(Schema::try_from)?;

        let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);
        for value in values {
            batch = batch.record(
                Record::builder().value(serde_json::to_vec(value).map(Bytes::from)?.into()),
            );
        }
        let batch = batch.build()?;

        crate::Validator::validate(&schema, &batch)?;

        let record_batch = schema
            .as_arrow("abc", 0, &batch, LakeHouseType::Parquet)
            .await?;
        let value = record_batch
            .column_by_name(MessageKind::Value.as_ref())
            .cloned()
            .ok_or_else(|| Error::Message(String::from("value column")))?;

        Ok(
            arrow::util::pretty::pretty_format_columns(MessageKind::Value.as_ref(), &[value])?
                .to_string()
                .trim()
                .lines()
                .map(String::from)
                .collect(),
        )
    }

    #[tokio::test]
    async fn objects_in_one_array_merge_their_properties() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": {
                "value": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "quantity": { "type": "number" },
                            "location": { "type": ["string", "null"] }
                        }
                    }
                }
            }
        });

        let values = value_column(
            schema,
            &[json!([
                { "quantity": 6 },
                { "location": "abc" },
                { "quantity": 1.5, "location": null }
            ])],
        )
        .await?;

        // Arrow prints a null as an empty string.
        assert_eq!(
            values,
            [
                "+-----------------------------------------------------------------------------------------+",
                "| value                                                                                   |",
                "+-----------------------------------------------------------------------------------------+",
                "| [{location: , quantity: 6.0}, {location: abc, quantity: }, {location: , quantity: 1.5}] |",
                "+-----------------------------------------------------------------------------------------+",
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn null_value_is_a_null_struct() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": {
                "value": {
                    "type": ["object", "null"],
                    "properties": { "name": { "type": "string" } }
                }
            }
        });

        let values = value_column(schema, &[json!({ "name": "abc" }), Value::Null]).await?;

        assert_eq!(
            values,
            [
                "+-------------+",
                "| value       |",
                "+-------------+",
                "| {name: abc} |",
                "|             |",
                "+-------------+",
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn list_of_lists_is_stored() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": {
                "value": {
                    "type": "array",
                    "items": { "type": "array", "items": { "type": "integer" } }
                }
            }
        });

        let values = value_column(schema, &[json!([[1, 2], [3]]), json!([[], [4]])]).await?;

        assert_eq!(
            values,
            [
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| [[1, 2], [3]] |",
                "| [[], [4]]     |",
                "+---------------+",
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn lists_in_objects_in_a_list_are_stored() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": {
                "value": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": {
                            "cells": { "type": "array", "items": { "type": "integer" } }
                        }
                    }
                }
            }
        });

        let values =
            value_column(schema, &[json!([{ "cells": [1, 2] }, { "cells": [3] }])]).await?;

        assert_eq!(
            values,
            [
                "+---------------------------------+",
                "| value                           |",
                "+---------------------------------+",
                "| [{cells: [1, 2]}, {cells: [3]}] |",
                "+---------------------------------+",
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn properties_of_objects_in_a_list_have_field_ids() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = serde_json::to_vec(&json!({
            "type": "object",
            "properties": {
                "value": {
                    "type": "array",
                    "items": {
                        "type": "object",
                        "properties": { "name": { "type": "string" } }
                    }
                }
            }
        }))
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

        let batch = Batch::builder()
            .base_timestamp(1_234_567_890 * 1_000)
            .record(
                Record::builder().value(
                    serde_json::to_vec(&json!([{ "name": "abc" }]))
                        .map(Bytes::from)?
                        .into(),
                ),
            )
            .build()?;

        let record_batch = schema
            .as_arrow("abc", 0, &batch, LakeHouseType::Parquet)
            .await?;

        let DataType::List(element) = record_batch
            .schema()
            .field_with_name("value")?
            .data_type()
            .to_owned()
        else {
            panic!("value is not a list");
        };
        let DataType::Struct(fields) = element.data_type() else {
            panic!("the element of value is not a struct");
        };
        let (_, name) = fields
            .find("name")
            .expect("the element of value has a name field");

        assert_eq!(
            name.metadata().get(PARQUET_FIELD_ID_META_KEY),
            schema
                .ids
                .get("value.element.name")
                .map(i32::to_string)
                .as_ref()
        );

        Ok(())
    }

    #[tokio::test]
    async fn integers_at_the_i64_limits_are_stored() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": { "value": { "type": "integer" } }
        });

        let values = value_column(schema, &[json!(i64::MIN), json!(i64::MAX)]).await?;

        assert_eq!(
            values,
            [
                "+----------------------+",
                "| value                |",
                "+----------------------+",
                "| -9223372036854775808 |",
                "| 9223372036854775807  |",
                "+----------------------+",
            ]
        );

        Ok(())
    }

    #[tokio::test]
    async fn integer_above_i64_max_is_an_error() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": { "value": { "type": "integer" } }
        });

        let result = value_column(schema, &[json!(i64::MAX as u64 + 1)]).await;

        assert_matches!(result, Err(Error::TryFromInt(_)));

        Ok(())
    }
}
