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
    AsArrow, Error, Result, Unstorable,
    json::{
        MessageKind, Schema,
        declared::{Column, ColumnKind, Columns, LakeColumns, MAP_ENTRIES},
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

use serde_json::Value;

use nisshi_sans_io::record::{MAX_DECODED_BATCH_BYTES, inflated::Batch};
use tracing::instrument;

type JsonMapBuilder = MapBuilder<StringBuilder, Box<dyn ArrayBuilder>>;

/// The most values that the Arrow arrays of one batch hold, null slots included.
///
/// A record takes a slot for each column that the schema declares, also for a property that it
/// leaves out, and for each property nested in that one. So a batch of small records, with a
/// schema of many properties, would build arrays many times larger than the batch. A value takes
/// at most 8 bytes in a fixed-width array, so this limit keeps the values in those arrays within
/// [`MAX_DECODED_BATCH_BYTES`], the most that a decoded batch may take. An array can reserve up
/// to twice the space of its values as it grows. The bytes of a string come from the record, so
/// the batch's own limit already bounds them.
const MAX_VALUES: usize = MAX_DECODED_BATCH_BYTES / size_of::<i64>();

/// The number of values that the conversion of a batch may still append, out of [`MAX_VALUES`].
struct Budget(usize);

impl Budget {
    /// Takes one value from the budget, or returns [`Error::TooManyArrowValues`] if none is left,
    /// so that the conversion stops before its arrays grow past the limit.
    fn take(&mut self) -> Result<()> {
        self.0 = self
            .0
            .checked_sub(1)
            .ok_or(Error::TooManyArrowValues { limit: MAX_VALUES })?;
        Ok(())
    }
}

/// Returns an empty builder for the column's values.
///
/// Each builder starts with a capacity of 0, because a schema of many columns would otherwise
/// reserve space for 1,024 values in each, before the batch has any. A list, map or string
/// builder still reserves its first offset.
fn builder(column: &Column) -> Box<dyn ArrayBuilder> {
    match &column.kind {
        ColumnKind::Boolean => Box::new(BooleanBuilder::with_capacity(0)),
        ColumnKind::Integer => Box::new(Int64Builder::with_capacity(0)),
        ColumnKind::Number => Box::new(Float64Builder::with_capacity(0)),
        ColumnKind::String | ColumnKind::Json => Box::new(StringBuilder::with_capacity(0, 0)),
        ColumnKind::Timestamp => Box::new(
            TimestampMicrosecondBuilder::with_capacity(0)
                .with_data_type(column.field.data_type().to_owned()),
        ),
        ColumnKind::Date => Box::new(Date32Builder::with_capacity(0)),

        ColumnKind::List(element) => Box::new(
            ListBuilder::with_capacity(builder(element), 0).with_field(element.field.clone()),
        ),

        ColumnKind::Struct(fields) => Box::new(StructBuilder::new(
            fields
                .iter()
                .map(|field| field.field.clone())
                .collect::<Fields>(),
            fields.iter().map(builder).collect::<Vec<_>>(),
        )),

        ColumnKind::Map { key, value } => Box::new(
            MapBuilder::with_capacity(
                Some(MapFieldNames {
                    entry: MAP_ENTRIES.to_owned(),
                    key: key.name().to_owned(),
                    value: value.field.name().to_owned(),
                }),
                StringBuilder::with_capacity(0, 0),
                builder(value),
                0,
            )
            .with_keys_field(key.clone())
            .with_values_field(value.field.clone()),
        ),
    }
}

/// Appends a JSON value to the builder of the column.
///
/// The function appends a null for a null value, and for a property that an object leaves out.
/// An [`Error::UnstorableValue`] names the path of the column that refused the value.
fn append(
    column: &Column,
    value: Value,
    builder: &mut dyn ArrayBuilder,
    budget: &mut Budget,
) -> Result<()> {
    append_to_column(column, value, builder, budget).map_err(|err| err.within(column.field.name()))
}

fn append_to_column(
    column: &Column,
    value: Value,
    builder: &mut dyn ArrayBuilder,
    budget: &mut Budget,
) -> Result<()> {
    if !value.is_null() {
        budget.take()?;
    }

    match (&column.kind, value) {
        (_, Value::Null) => append_null(column, builder, budget),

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
            let micros = timestamp_micros(&value).ok_or(Error::unstorable(Unstorable::DateTime))?;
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
                append(element, item, builder.values().as_mut(), budget)?;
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
                    budget,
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
                budget.take()?;
                builder.keys().append_value(key);
                append(value_column, value, builder.values().as_mut(), budget)?;
            }
            builder.append(true).map_err(Into::into)
        }

        (_, value) => Err(Error::unstorable(Unstorable::Kind {
            column: column.field.data_type().to_owned(),
            value: crate::json_kind(&value),
        })),
    }
}

/// 2^53. A float holds every integer below this magnitude exactly. From 2^53 up, a float can be
/// the rounding of a larger integer, as 2^53 is the rounding of 2^53 + 1.
const EXACT_IN_A_FLOAT: f64 = 9_007_199_254_740_992.0;

/// Returns a JSON number of an `integer` column as an `i64`.
///
/// The function rejects an integer outside the range of `i64`, instead of storing it as a float or
/// in an unsigned column, because a float loses precision, and Delta and Iceberg have no unsigned
/// 64-bit type.
///
/// JSON Schema counts a number with a zero fraction, such as `1.0`, as an integer. serde_json
/// parses a number written with a fraction or an exponent as a float, so the function stores it
/// only below 2^53, where the float still holds the integer that the record wrote.
fn integer(value: &serde_json::Number) -> Result<i64> {
    if let Some(value) = value.as_i64() {
        Ok(value)
    } else if value.is_u64() {
        Err(Error::unstorable(Unstorable::IntegerOutOfRange))
    } else {
        match value.as_f64() {
            Some(float) if float.fract() == 0.0 && float.abs() < EXACT_IN_A_FLOAT => {
                Ok(float as i64)
            }
            Some(float) if float.fract() == 0.0 => {
                Err(Error::unstorable(Unstorable::InexactInteger))
            }
            _ => Err(Error::unstorable(Unstorable::Kind {
                column: DataType::Int64,
                value: "number",
            })),
        }
    }
}

/// Returns a JSON number of a `number` column as an `f64`.
///
/// A float holds every integer up to 2^53 exactly, but rounds some larger ones, such as
/// 2^53 + 1 to 2^53. The function rejects an integer written without a fraction or an exponent,
/// in the range of `i64` or `u64`, that the float would round. serde_json parses any other number
/// as the nearest float, as it parses `0.1`, so the function stores that float: a number written
/// with a fraction or an exponent, and an integer outside both ranges.
fn number(value: &serde_json::Number) -> Result<f64> {
    let integer = value
        .as_i64()
        .map(i128::from)
        .or_else(|| value.as_u64().map(i128::from));

    value
        .as_f64()
        .filter(|float| integer.is_none_or(|integer| *float as i128 == integer))
        .ok_or(Error::unstorable(Unstorable::RoundedInteger))
}

/// Returns an RFC 3339 `date-time` as microseconds since the epoch, in UTC.
///
/// The lakes store a timestamp in microseconds, so the function drops any digits after them. A
/// leap second carries into the next minute: `23:59:60.5Z` is `00:00:00.5Z` of the next day.
fn timestamp_micros(value: &str) -> Option<i64> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|date_time| date_time.timestamp_micros())
}

/// Returns an RFC 3339 full `date` as days since the epoch.
fn days_since_epoch(value: &str) -> Result<i32> {
    NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|date| {
            i32::try_from(date.signed_duration_since(NaiveDate::default()).num_days()).ok()
        })
        .ok_or(Error::unstorable(Unstorable::DateTime))
}

fn append_null(column: &Column, builder: &mut dyn ArrayBuilder, budget: &mut Budget) -> Result<()> {
    budget.take()?;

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
                append_null(field, field_builder.as_mut(), budget)?;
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

/// Appends the metadata of a record to the builder of the `meta` column: its partition, and the
/// date and time of its timestamp, in milliseconds since the epoch.
///
/// The function converts the timestamp to microseconds directly, not through RFC 3339 text, which
/// has no year before 0 or after 9999. A timestamp outside the range of a date has a null date and
/// time. Every timestamp in that range fits an `i64` of microseconds, so the checked multiplication
/// only guards a change in that range.
fn append_meta(
    column: &Column,
    builder: &mut dyn ArrayBuilder,
    partition: i32,
    timestamp: i64,
    budget: &mut Budget,
) -> Result<()> {
    let ColumnKind::Struct(fields) = &column.kind else {
        return Err(Error::Downcast);
    };

    let date_time = DateTime::from_timestamp_millis(timestamp);
    let micros = date_time.and(timestamp.checked_mul(1_000));
    let date = micros
        .and(date_time)
        .map(|date_time| date_time.date_naive());

    budget.take()?;
    let builder = downcast::<StructBuilder>(builder)?;
    for (field, field_builder) in fields.iter().zip(builder.field_builders_mut()) {
        budget.take()?;
        let field_builder = field_builder.as_mut();

        match field.field.name().as_str() {
            "partition" => downcast::<Int64Builder>(field_builder)
                .map(|builder| builder.append_value(i64::from(partition))),
            "timestamp" => downcast::<TimestampMicrosecondBuilder>(field_builder)
                .map(|builder| builder.append_option(micros)),
            "year" => downcast::<Int64Builder>(field_builder)
                .map(|builder| builder.append_option(date.map(|date| i64::from(date.year())))),
            "month" => downcast::<Int64Builder>(field_builder)
                .map(|builder| builder.append_option(date.map(|date| i64::from(date.month())))),
            "day" => downcast::<Int64Builder>(field_builder)
                .map(|builder| builder.append_option(date.map(|date| i64::from(date.day())))),
            _ => Err(Error::Downcast),
        }?;
    }
    builder.append(true);
    Ok(())
}

/// Returns [`Unstorable::Undeclared`] for a property of the value that no column holds, with the
/// path of the object that holds it.
fn check_declared(column: &Column, value: &Value) -> Result<()> {
    match (&column.kind, value) {
        (ColumnKind::Struct(fields), Value::Object(object)) => {
            if object
                .keys()
                .any(|key| !fields.iter().any(|field| field.field.name() == key))
            {
                Err(Error::unstorable(Unstorable::Undeclared))
            } else {
                fields.iter().try_for_each(|field| {
                    object
                        .get(field.field.name())
                        .map_or(Ok(()), |value| check_declared(field, value))
                })
            }
        }

        (ColumnKind::List(element), Value::Array(items)) => items
            .iter()
            .try_for_each(|item| check_declared(element, item)),

        (ColumnKind::Map { value: column, .. }, Value::Object(object)) => object
            .values()
            .try_for_each(|value| check_declared(column, value)),

        _ => Ok(()),
    }
    .map_err(|err| err.within(column.field.name()))
}

impl Schema {
    /// Returns the columns of the topic's table in the lake of `lake_type`, which the first call
    /// declares for every lake.
    ///
    /// Returns [`Error::InvalidJsonSchema`] for a schema whose columns would take the resolver
    /// past its limits, on this call and on every later one.
    fn columns(&self, lake_type: LakeHouseType) -> Result<&Columns> {
        let lake_columns = match self.lake_columns.get_or_init(|| {
            LakeColumns::declared(self.key_schema.as_ref(), self.value_schema.as_ref())
        }) {
            Ok(lake_columns) => lake_columns,

            // The cell keeps the first error, which `Error` can't clone, so each call builds its
            // own copy.
            Err(Error::InvalidJsonSchema {
                message_kind,
                reason,
            }) => {
                return Err(Error::InvalidJsonSchema {
                    message_kind: message_kind.to_owned(),
                    reason: reason.to_owned(),
                });
            }
            Err(other) => return Err(Error::Message(other.to_string())),
        };

        #[cfg(feature = "iceberg")]
        if lake_type.is_iceberg() {
            return Ok(&lake_columns.iceberg_columns);
        }

        let _ = lake_type;
        Ok(&lake_columns.columns)
    }

    /// Checks that the lake of `lake_type` can store the batch, as
    /// [`Registry::validate_for_lake`](crate::Registry::validate_for_lake) describes, by
    /// converting it to the lake's columns.
    ///
    /// With `sink`, the lake holds the only copy of the records, so the function also refuses a
    /// record with a key or a value that the schema has no column for, or with a property that
    /// its struct does not declare.
    pub(crate) async fn check_lake(
        &self,
        batch: &Batch,
        lake_type: LakeHouseType,
        sink: bool,
    ) -> Result<()> {
        _ = self.as_arrow("", 0, batch, lake_type).await?;

        if !sink {
            return Ok(());
        }

        let columns = self.columns(lake_type)?;

        for record in &batch.records {
            for (column, encoded, side) in [
                (&columns.key, record.key.as_ref(), MessageKind::Key),
                (&columns.value, record.value.as_ref(), MessageKind::Value),
            ] {
                match (column, encoded) {
                    (None, Some(_)) => {
                        return Err(Error::unstorable(Unstorable::Undeclared).within(side.as_ref()));
                    }
                    (Some(column), Some(encoded)) => {
                        check_declared(column, &parse(Some(encoded))?)?;
                    }
                    (_, None) => (),
                }
            }
        }

        Ok(())
    }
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
        let columns = self.columns(lake_type)?;

        let meta_column = &columns.meta;
        let mut meta_builder = builder(meta_column);

        // A key or a value that the schema has no schema for has no column, so the record does
        // not need to hold JSON there.
        let mut key = columns.key.as_ref().map(|column| (column, builder(column)));
        let mut value = columns
            .value
            .as_ref()
            .map(|column| (column, builder(column)));

        let mut budget = Budget(MAX_VALUES);
        for record in &batch.records {
            append_meta(
                meta_column,
                meta_builder.as_mut(),
                partition,
                batch.record_timestamp(record),
                &mut budget,
            )?;

            if let Some((column, builder)) = &mut key {
                append(
                    column,
                    parse(record.key.as_ref())?,
                    builder.as_mut(),
                    &mut budget,
                )?;
            }

            if let Some((column, builder)) = &mut value {
                append(
                    column,
                    parse(record.value.as_ref())?,
                    builder.as_mut(),
                    &mut budget,
                )?;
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
