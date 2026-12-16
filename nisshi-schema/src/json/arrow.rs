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

//! Converts the records of a JSON schema topic into an Arrow record batch, in the columns that the
//! schema declares.

use std::sync::Arc;

use crate::{
    AsArrow, Error, Result,
    json::{
        Schema,
        declared::{Column, ColumnKind, MAP_ENTRIES},
    },
    lake::LakeHouseType,
};

use arrow::{
    array::{
        ArrayBuilder, BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, ListBuilder,
        MapBuilder, MapFieldNames, StringBuilder, StructBuilder, TimestampMicrosecondBuilder,
    },
    datatypes::{DataType, Fields, Schema as ArrowSchema},
    record_batch::RecordBatch,
};

use chrono::{DateTime, Datelike, NaiveDate};

use serde_json::{Value, json};

use nisshi_sans_io::record::inflated::Batch;
use tracing::{error, instrument};

type JsonMapBuilder = MapBuilder<StringBuilder, Box<dyn ArrayBuilder>>;

/// Returns an empty builder for the column's values.
fn builder(column: &Column) -> Box<dyn ArrayBuilder> {
    match &column.kind {
        ColumnKind::Boolean => Box::new(BooleanBuilder::new()),
        ColumnKind::Integer => Box::new(Int64Builder::new()),
        ColumnKind::Number => Box::new(Float64Builder::new()),
        ColumnKind::String | ColumnKind::Json => Box::new(StringBuilder::new()),
        ColumnKind::Timestamp => Box::new(
            TimestampMicrosecondBuilder::new().with_data_type(column.field.data_type().to_owned()),
        ),
        ColumnKind::Date => Box::new(Date32Builder::new()),

        ColumnKind::List(element) => {
            Box::new(ListBuilder::new(builder(element)).with_field(element.field.clone()))
        }

        ColumnKind::Struct(fields) => Box::new(StructBuilder::new(
            fields
                .iter()
                .map(|field| field.field.clone())
                .collect::<Fields>(),
            fields.iter().map(builder).collect::<Vec<_>>(),
        )),

        ColumnKind::Map { key, value } => Box::new(
            MapBuilder::new(
                Some(MapFieldNames {
                    entry: MAP_ENTRIES.to_owned(),
                    key: key.name().to_owned(),
                    value: value.field.name().to_owned(),
                }),
                StringBuilder::new(),
                builder(value),
            )
            .with_keys_field(key.clone())
            .with_values_field(value.field.clone()),
        ),
    }
}

/// Appends a JSON value to the builder of the column.
///
/// The function appends a null for a null value, and for a property that an object leaves out.
fn append(column: &Column, value: Value, builder: &mut dyn ArrayBuilder) -> Result<()> {
    match (&column.kind, value) {
        (_, Value::Null) => append_null(column, builder),

        (ColumnKind::Boolean, Value::Bool(value)) => {
            downcast::<BooleanBuilder>(builder).map(|builder| builder.append_value(value))
        }

        (ColumnKind::Integer, Value::Number(value)) => {
            let value = integer(&value)?;
            downcast::<Int64Builder>(builder).map(|builder| builder.append_value(value))
        }

        (ColumnKind::Number, Value::Number(value)) => {
            let value = number(&value)?;
            downcast::<Float64Builder>(builder).map(|builder| builder.append_value(value))
        }

        (ColumnKind::String, Value::String(value)) => {
            downcast::<StringBuilder>(builder).map(|builder| builder.append_value(value))
        }

        (ColumnKind::Timestamp, Value::String(value)) => {
            let micros = timestamp_micros(&value).ok_or_else(|| {
                Error::UnsupportedSchemaRuntimeValue(column.field.data_type().to_owned(), "string")
            })?;
            downcast::<TimestampMicrosecondBuilder>(builder)
                .map(|builder| builder.append_value(micros))
        }

        (ColumnKind::Date, Value::String(value)) => {
            let days = days_since_epoch(&value)?;
            downcast::<Date32Builder>(builder).map(|builder| builder.append_value(days))
        }

        (ColumnKind::Json, value) => downcast::<StringBuilder>(builder)
            .map(|builder| builder.append_value(value.to_string())),

        (ColumnKind::List(element), Value::Array(items)) => {
            let builder = downcast::<ListBuilder<Box<dyn ArrayBuilder>>>(builder)?;
            for item in items {
                append(element, item, builder.values().as_mut())?;
            }
            builder.append(true);
            Ok(())
        }

        (ColumnKind::Struct(fields), Value::Object(mut object)) => {
            let builder = downcast::<StructBuilder>(builder)?;
            for (field, field_builder) in fields.iter().zip(builder.field_builders_mut()) {
                append(
                    field,
                    object.remove(field.field.name()).unwrap_or(Value::Null),
                    field_builder.as_mut(),
                )?;
            }
            builder.append(true);
            Ok(())
        }

        (
            ColumnKind::Map {
                value: value_column,
                ..
            },
            Value::Object(object),
        ) => {
            let builder = downcast::<JsonMapBuilder>(builder)?;
            for (key, value) in object {
                builder.keys().append_value(key);
                append(value_column, value, builder.values().as_mut())?;
            }
            builder.append(true).map_err(Into::into)
        }

        (_, value) => Err(Error::UnsupportedSchemaRuntimeValue(
            column.field.data_type().to_owned(),
            crate::json_kind(&value),
        )),
    }
    .inspect_err(|err| error!(?err, column = column.field.name()))
}

/// Returns a JSON number of an `integer` column as an `i64`.
///
/// JSON Schema counts a number with a zero fraction, such as `1.0`, as an integer. The function
/// rejects an integer outside the range of `i64`, instead of storing it as a float or in an
/// unsigned column, because a float loses precision, and Delta and Iceberg have no unsigned 64-bit
/// type.
fn integer(value: &serde_json::Number) -> Result<i64> {
    if let Some(value) = value.as_i64() {
        Ok(value)
    } else if let Some(value) = value.as_u64() {
        i64::try_from(value).map_err(Into::into)
    } else {
        value
            .as_f64()
            .filter(|value| {
                value.fract() == 0.0 && (i64::MIN as f64..i64::MAX as f64).contains(value)
            })
            .map(|value| value as i64)
            .ok_or(Error::UnsupportedSchemaRuntimeValue(
                DataType::Int64,
                "number",
            ))
    }
}

/// Returns a JSON number of a `number` column as an `f64`.
///
/// A float holds every integer up to 2^53 exactly, but rounds some larger ones, such as
/// 2^53 + 1 to 2^53. The function rejects an integer in the range of `i64` or `u64` that the
/// float would round, so that the lake never holds a different integer from the record's. serde_json
/// parses any other number as a float, so the function stores it as it is: a number written with
/// a fraction or an exponent, and an integer outside both ranges, which serde_json has already
/// rounded.
fn number(value: &serde_json::Number) -> Result<f64> {
    let integer = value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from));

    value
        .as_f64()
        .filter(|float| integer.is_none_or(|integer| *float as i128 == integer))
        .ok_or(Error::UnsupportedSchemaRuntimeValue(
            DataType::Float64,
            "integer",
        ))
}

/// Returns an RFC 3339 `date-time` as microseconds since the epoch, in UTC.
///
/// The lakes store a timestamp in microseconds, so the function drops any digits after them. A
/// leap second, such as `23:59:60Z`, is the first microsecond of the next minute.
fn timestamp_micros(value: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|date_time| date_time.timestamp_micros())
}

/// Returns an RFC 3339 full `date` as days since the epoch.
fn days_since_epoch(value: &str) -> Result<i32> {
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| Error::UnsupportedSchemaRuntimeValue(DataType::Date32, "string"))
        .and_then(|date| {
            i32::try_from(date.signed_duration_since(NaiveDate::default()).num_days())
                .map_err(Into::into)
        })
}

/// Appends a null to the builder of the column.
fn append_null(column: &Column, builder: &mut dyn ArrayBuilder) -> Result<()> {
    match &column.kind {
        ColumnKind::Boolean => downcast::<BooleanBuilder>(builder).map(BooleanBuilder::append_null),
        ColumnKind::Integer => downcast::<Int64Builder>(builder).map(Int64Builder::append_null),
        ColumnKind::Number => downcast::<Float64Builder>(builder).map(Float64Builder::append_null),
        ColumnKind::String | ColumnKind::Json => {
            downcast::<StringBuilder>(builder).map(StringBuilder::append_null)
        }
        ColumnKind::Timestamp => downcast::<TimestampMicrosecondBuilder>(builder)
            .map(TimestampMicrosecondBuilder::append_null),
        ColumnKind::Date => downcast::<Date32Builder>(builder).map(Date32Builder::append_null),

        ColumnKind::List(_) => {
            downcast::<ListBuilder<Box<dyn ArrayBuilder>>>(builder).map(ListBuilder::append_null)
        }

        // Arrow requires each child of a struct array to hold one slot for each row of the
        // struct, also for a null row.
        ColumnKind::Struct(fields) => {
            let builder = downcast::<StructBuilder>(builder)?;
            for (field, field_builder) in fields.iter().zip(builder.field_builders_mut()) {
                append_null(field, field_builder.as_mut())?;
            }
            builder.append_null();
            Ok(())
        }

        ColumnKind::Map { .. } => downcast::<JsonMapBuilder>(builder)?
            .append(false)
            .map_err(Into::into),
    }
}

fn downcast<T: ArrayBuilder>(builder: &mut dyn ArrayBuilder) -> Result<&mut T> {
    builder
        .as_any_mut()
        .downcast_mut::<T>()
        .ok_or(Error::Downcast)
}

/// Parses an encoded key or value as JSON. A record without one has a null.
fn parse(encoded: Option<&bytes::Bytes>) -> Result<Value> {
    encoded.map_or(Ok(Value::Null), |encoded| {
        serde_json::from_slice(&encoded[..]).map_err(Into::into)
    })
}

/// Returns the metadata of a record: its partition, and the date and time of its timestamp.
fn meta(partition: i32, timestamp: i64) -> Value {
    DateTime::from_timestamp_millis(timestamp).map_or(
        json!({ "partition": partition }),
        |date_time| {
            json!({
                "partition": partition,
                "timestamp": date_time.to_rfc3339(),
                "year": date_time.date_naive().year(),
                "month": date_time.date_naive().month(),
                "day": date_time.date_naive().day(),
            })
        },
    )
}

impl AsArrow for Schema {
    #[instrument(skip(self, batch))]
    async fn as_arrow(
        &self,
        topic: &str,
        partition: i32,
        batch: &Batch,
        lake_type: LakeHouseType,
    ) -> Result<RecordBatch> {
        let columns = if lake_type.is_iceberg() {
            &self.iceberg_columns
        } else {
            &self.columns
        };

        let meta_column = &columns.meta;
        let mut meta_builder = builder(meta_column);

        // A key or a value that the schema has no schema for has no column, so the record does
        // not need to hold JSON there.
        let mut key = columns.key.as_ref().map(|column| (column, builder(column)));
        let mut value = columns
            .value
            .as_ref()
            .map(|column| (column, builder(column)));

        for record in &batch.records {
            append(
                meta_column,
                meta(partition, batch.record_timestamp(record)),
                meta_builder.as_mut(),
            )?;

            if let Some((column, builder)) = &mut key {
                append(column, parse(record.key.as_ref())?, builder.as_mut())?;
            }

            if let Some((column, builder)) = &mut value {
                append(column, parse(record.value.as_ref())?, builder.as_mut())?;
            }
        }

        let (fields, arrays): (Vec<_>, Vec<_>) = [Some((meta_column, meta_builder)), key, value]
            .into_iter()
            .flatten()
            .map(|(column, mut builder)| (column.field.clone(), builder.finish()))
            .unzip();

        RecordBatch::try_new(Arc::new(ArrowSchema::new(Fields::from(fields))), arrays)
            .map_err(Into::into)
    }
}

#[cfg(test)]
mod tests;
