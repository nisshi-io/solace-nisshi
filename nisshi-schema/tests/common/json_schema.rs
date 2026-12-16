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

//! Cases that store JSON values of a JSON Schema topic in a lake, and the check that each lake
//! runs on them.
//!
//! Each case is a schema for a topic's value, the batches of values that a producer sends, and
//! the table that the lake must hold after it stores those batches in order. The `delta` and
//! `berg` test targets each run every case through [`json_schema_cases`], so both lakes give one
//! expected result.

use std::{assert_matches, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Fields},
    util::pretty::pretty_format_batches,
};
use bytes::Bytes;
use nisshi_sans_io::{
    ErrorCode,
    record::{Record, inflated::Batch},
};
use nisshi_schema::{Error, Registry, Result};

use super::ProducedVersion;
use object_store::{ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};
use serde_json::{Value, json};

/// The query that reads a case's table, named `t`, in the order that the records were produced.
///
/// Each record of a case has its own timestamp, one second after the record before it, so that
/// the order does not depend on how the lake lays out its files.
pub(crate) const SELECT_VALUES: &str = "select value from t order by meta.timestamp";

const BASE_TIMESTAMP: i64 = 1_234_567_890 * 1_000;
const MILLIS_PER_SECOND: i64 = 1_000;

/// What a lake holds after it stores a case's batches.
#[derive(Debug)]
pub(crate) struct Stored {
    /// The data type of the `value` column in the table's schema, as the lake records it.
    ///
    /// A query can read a column as another type: DataFusion reads a string column as
    /// `Utf8View`. So this type comes from the table's schema, not from a query.
    pub(crate) value_type: DataType,

    /// The rows of [`SELECT_VALUES`].
    pub(crate) rows: Vec<RecordBatch>,
}

/// The schemas that a topic's value has, one after another, the batches of values that a
/// producer sends with each, and what the lake must do with them.
pub(crate) struct Case {
    pub(crate) versions: Vec<Version>,
    pub(crate) expected: Expected,
}

/// One schema of a topic's value, and the batches of values that a producer sends while the topic
/// has it.
pub(crate) struct Version {
    pub(crate) value_schema: Value,
    pub(crate) batches: Vec<Vec<Value>>,
}

/// What the lake must do after it stores a case's batches.
pub(crate) enum Expected {
    /// The table's `value` column has this Arrow data type, and [`SELECT_VALUES`] formats as these
    /// lines.
    Stored {
        data_type: &'static str,
        rows: &'static [&'static str],
    },

    /// The store of a batch fails, because its type for the column differs from the table's.
    ColumnTypeMismatch { column: &'static str },

    /// The validation of a batch fails with `INVALID_RECORD`, so a produce of it fails, and the
    /// lake never sees it.
    InvalidRecord,
}

impl Case {
    /// Returns a case whose topic keeps one schema for its value.
    pub(crate) fn new(value_schema: Value, batches: Vec<Vec<Value>>, expected: Expected) -> Self {
        Self {
            versions: vec![Version {
                value_schema,
                batches,
            }],
            expected,
        }
    }

    /// Returns the batches of each version, with a registry for the version's schema. Each record
    /// has a timestamp one second after the record before it, across all versions.
    async fn produced_versions(&self, topic: &str) -> Result<Vec<ProducedVersion>> {
        let mut next_timestamp = BASE_TIMESTAMP;
        let mut produced = Vec::new();

        for version in &self.versions {
            let mut batches = Vec::new();
            for values in &version.batches {
                let base_timestamp = next_timestamp;
                let mut batch = Batch::builder().base_timestamp(base_timestamp);
                for value in values {
                    batch = batch.record(
                        Record::builder()
                            .timestamp_delta(next_timestamp - base_timestamp)
                            .value(serde_json::to_vec(value).map(Bytes::from)?.into()),
                    );
                    next_timestamp += MILLIS_PER_SECOND;
                }
                batches.push(batch.build()?);
            }

            produced.push(ProducedVersion {
                registry: version.registry(topic).await?,
                batches,
            });
        }

        Ok(produced)
    }
}

impl Version {
    async fn registry(&self, topic: &str) -> Result<Registry> {
        let schema = json!({
            "type": "object",
            "properties": { "value": self.value_schema }
        });

        let object_store = InMemory::new();
        _ = object_store
            .put(
                &Path::from(format!("{topic}.json")),
                serde_json::to_vec(&schema)
                    .map(Bytes::from)
                    .map(PutPayload::from)?,
            )
            .await?;
        Ok(Registry::new(object_store))
    }
}

/// Validates each batch of the case against its schema, stores the batches in order with
/// `store_and_select`, and checks what the lake does.
///
/// `store_and_select` stores the batches of each version through a lake house of its own, as a
/// broker that restarts with the version's schema does, all in one table for the topic. It
/// registers that table as `t`, and returns what the table holds.
pub(crate) async fn check(
    store_and_select: impl AsyncFnOnce(&str, Vec<ProducedVersion>) -> Result<Stored>,
    topic: &str,
    case: Case,
) -> Result<()> {
    let versions = case.produced_versions(topic).await?;

    let mut validation = Ok(());
    for version in &versions {
        for batch in &version.batches {
            validation = validation.and(version.registry.validate(topic, batch).await);
        }
    }

    if let Expected::InvalidRecord = case.expected {
        assert_matches!(validation, Err(Error::Api(ErrorCode::InvalidRecord)));
        return Ok(());
    }
    validation?;

    let stored = store_and_select(topic, versions).await;

    match case.expected {
        Expected::Stored { data_type, rows } => {
            let stored = stored?;
            let stored_rows = pretty_format_batches(&stored.rows)?.to_string();

            pretty_assertions::assert_eq!(
                without_metadata(&stored.value_type).to_string(),
                data_type
            );
            pretty_assertions::assert_eq!(stored_rows.trim().lines().collect::<Vec<_>>(), rows);
        }

        Expected::ColumnTypeMismatch { column } => {
            assert_matches!(
                stored,
                Err(Error::ColumnTypeMismatch { column: mismatched, .. }) if mismatched == column
            );
        }

        Expected::InvalidRecord => unreachable!("the check returns after the validation"),
    }

    Ok(())
}

/// Returns the data type with the metadata of each nested field removed, and with `UTC` as the
/// name of the UTC time zone.
///
/// The metadata holds the field ids, which depend on how many fields the table has before the
/// `value` column, so a case compares names and types only. Iceberg names UTC `+00:00` and Delta
/// names it `UTC`, so a case expects one name for both.
fn without_metadata(data_type: &DataType) -> DataType {
    let field = |field: &Field| {
        Field::new(
            field.name(),
            without_metadata(field.data_type()),
            field.is_nullable(),
        )
    };

    match data_type {
        DataType::List(element) => DataType::List(Arc::new(field(element))),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|nested| field(nested))
                .collect::<Fields>(),
        ),
        DataType::Map(entries, sorted) => DataType::Map(Arc::new(field(entries)), *sorted),
        DataType::Timestamp(unit, Some(zone)) if zone.as_ref() == "+00:00" => {
            DataType::Timestamp(*unit, Some(Arc::from("UTC")))
        }
        other => other.to_owned(),
    }
}

/// Defines a test for each case in this module, that runs the case through the given function.
///
/// The function stores the batches of a case in one lake, as [`check`] describes. Each lake's
/// test target calls this macro once, so every lake runs every case.
#[macro_export]
macro_rules! json_schema_cases {
    ($store_and_select:path) => {
        $crate::json_schema_cases!(
            $store_and_select;
            array_of_strings,
            boolean,
            date,
            date_time_in_utc,
            email_that_is_not_an_email,
            integer,
            integer_property_that_becomes_a_number,
            integers_then_floats_in_a_number_property,
            invalid_date_time,
            null_then_string_in_a_nullable_property,
            number_with_fractions,
            object,
            object_in_array,
            optional_property_left_out_then_present,
            string,
        );
    };

    ($store_and_select:path; $($case:ident),* $(,)?) => {
        $(
            #[tokio::test]
            async fn $case() -> nisshi_schema::Result<()> {
                _ = dotenv::dotenv().ok();
                let _guard = $crate::common::init_tracing()?;
                let topic = $crate::common::alphanumeric_string(8);
                $crate::common::json_schema::check(
                    $store_and_select,
                    &topic,
                    $crate::common::json_schema::$case(),
                )
                .await
            }
        )*
    };
}

pub(crate) fn string() -> Case {
    Case::new(
        json!({ "type": "string" }),
        vec![vec![json!("Déjà vu"), json!("")]],
        Expected::Stored {
            data_type: "Utf8",
            rows: &[
                "+---------+",
                "| value   |",
                "+---------+",
                "| Déjà vu |",
                "|         |",
                "+---------+",
            ],
        },
    )
}

pub(crate) fn integer() -> Case {
    Case::new(
        json!({ "type": "integer" }),
        vec![vec![json!(42), json!(-1), json!(i64::MAX)]],
        Expected::Stored {
            data_type: "Int64",
            rows: &[
                "+---------------------+",
                "| value               |",
                "+---------------------+",
                "| 42                  |",
                "| -1                  |",
                "| 9223372036854775807 |",
                "+---------------------+",
            ],
        },
    )
}

pub(crate) fn number_with_fractions() -> Case {
    Case::new(
        json!({ "type": "number" }),
        vec![vec![json!(5.5), json!(2.99792458e8)]],
        Expected::Stored {
            data_type: "Float64",
            rows: &[
                "+-------------+",
                "| value       |",
                "+-------------+",
                "| 5.5         |",
                "| 299792458.0 |",
                "+-------------+",
            ],
        },
    )
}

pub(crate) fn boolean() -> Case {
    Case::new(
        json!({ "type": "boolean" }),
        vec![vec![json!(true), json!(false)]],
        Expected::Stored {
            data_type: "Boolean",
            rows: &[
                "+-------+",
                "| value |",
                "+-------+",
                "| true  |",
                "| false |",
                "+-------+",
            ],
        },
    )
}

pub(crate) fn object() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "number": { "type": "integer" },
                "street_name": { "type": "string" }
            }
        }),
        vec![vec![
            json!({ "number": 1600, "street_name": "Pennsylvania" }),
            json!({ "number": 24, "street_name": "Sussex" }),
        ]],
        Expected::Stored {
            data_type: "Struct(\"number\": Int64, \"street_name\": Utf8)",
            rows: &[
                "+-------------------------------------------+",
                "| value                                     |",
                "+-------------------------------------------+",
                "| {number: 1600, street_name: Pennsylvania} |",
                "| {number: 24, street_name: Sussex}         |",
                "+-------------------------------------------+",
            ],
        },
    )
}

pub(crate) fn array_of_strings() -> Case {
    Case::new(
        json!({ "type": "array", "items": { "type": "string" } }),
        vec![vec![json!(["a", "b"]), json!([])]],
        Expected::Stored {
            data_type: "List(Utf8, field: 'element')",
            rows: &[
                "+--------+",
                "| value  |",
                "+--------+",
                "| [a, b] |",
                "| []     |",
                "+--------+",
            ],
        },
    )
}

pub(crate) fn object_in_array() -> Case {
    Case::new(
        json!({
            "type": "array",
            "items": {
                "type": "object",
                "properties": { "quantity": { "type": "integer" } }
            }
        }),
        vec![vec![json!([{ "quantity": 6 }, { "quantity": 11 }])]],
        Expected::Stored {
            data_type: "List(Struct(\"quantity\": Int64), field: 'element')",
            rows: &[
                "+---------------------------------+",
                "| value                           |",
                "+---------------------------------+",
                "| [{quantity: 6}, {quantity: 11}] |",
                "+---------------------------------+",
            ],
        },
    )
}

/// A later schema declares a property as a `number` where the table holds it as an integer. The
/// lake refuses the batch, instead of storing a float in an integer column.
pub(crate) fn integer_property_that_becomes_a_number() -> Case {
    let score = |score_type: &str| {
        json!({
            "type": "object",
            "properties": { "score": { "type": score_type } }
        })
    };

    Case {
        versions: vec![
            Version {
                value_schema: score("integer"),
                batches: vec![vec![json!({ "score": 40 })]],
            },
            Version {
                value_schema: score("number"),
                batches: vec![vec![json!({ "score": 40.5 })]],
            },
        ],
        expected: Expected::ColumnTypeMismatch {
            column: "value.score",
        },
    }
}

/// A batch of integers, then a batch with a float, in a `number` property. Both batches store the
/// property as a float, so the second batch matches the table that the first one created.
pub(crate) fn integers_then_floats_in_a_number_property() -> Case {
    Case::new(
        json!({ "type": "object", "properties": { "score": { "type": "number" } } }),
        vec![
            vec![json!({ "score": 40 }), json!({ "score": 41 })],
            vec![json!({ "score": 40.5 })],
        ],
        Expected::Stored {
            data_type: "Struct(\"score\": Float64)",
            rows: &[
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| {score: 40.0} |",
                "| {score: 41.0} |",
                "| {score: 40.5} |",
                "+---------------+",
            ],
        },
    )
}

/// A batch that holds only nulls in a nullable property, then a batch with a string. The first
/// batch already gives the property the string type that its schema declares.
pub(crate) fn null_then_string_in_a_nullable_property() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": { "name": { "type": ["string", "null"] } }
        }),
        vec![
            vec![json!({ "name": null })],
            vec![json!({ "name": "alice" })],
        ],
        Expected::Stored {
            data_type: "Struct(\"name\": Utf8)",
            rows: &[
                "+---------------+",
                "| value         |",
                "+---------------+",
                "| {name: }      |",
                "| {name: alice} |",
                "+---------------+",
            ],
        },
    )
}

/// A batch whose values leave out an optional property, then a batch that holds it. The first
/// batch already has a column for the property, holding nulls.
pub(crate) fn optional_property_left_out_then_present() -> Case {
    Case::new(
        json!({
            "type": "object",
            "properties": {
                "name": { "type": "string" },
                "email": { "type": "string" }
            },
            "required": ["name"]
        }),
        vec![
            vec![json!({ "name": "alice" })],
            vec![json!({ "name": "bob", "email": "bob@example.com" })],
        ],
        Expected::Stored {
            data_type: "Struct(\"email\": Utf8, \"name\": Utf8)",
            rows: &[
                "+-------------------------------------+",
                "| value                               |",
                "+-------------------------------------+",
                "| {email: , name: alice}              |",
                "| {email: bob@example.com, name: bob} |",
                "+-------------------------------------+",
            ],
        },
    )
}

/// A `date-time` is a timestamp in UTC. The lake converts an offset to UTC, drops digits after the
/// microsecond, and stores a leap second as the first microsecond of the next minute.
pub(crate) fn date_time_in_utc() -> Case {
    Case::new(
        json!({ "type": "string", "format": "date-time" }),
        vec![vec![
            json!("2009-02-13T23:31:30Z"),
            json!("2009-02-13T23:31:30+05:30"),
            json!("2009-02-13T23:31:30.123456789Z"),
            json!("2016-12-31T23:59:60Z"),
        ]],
        Expected::Stored {
            data_type: "Timestamp(µs, \"UTC\")",
            rows: &[
                "+-----------------------------+",
                "| value                       |",
                "+-----------------------------+",
                "| 2009-02-13T23:31:30Z        |",
                "| 2009-02-13T18:01:30Z        |",
                "| 2009-02-13T23:31:30.123456Z |",
                "| 2017-01-01T00:00:00Z        |",
                "+-----------------------------+",
            ],
        },
    )
}

/// A `date` is a date, also before the epoch.
pub(crate) fn date() -> Case {
    Case::new(
        json!({ "type": "string", "format": "date" }),
        vec![vec![json!("2009-02-13"), json!("1969-12-31")]],
        Expected::Stored {
            data_type: "Date32",
            rows: &[
                "+------------+",
                "| value      |",
                "+------------+",
                "| 2009-02-13 |",
                "| 1969-12-31 |",
                "+------------+",
            ],
        },
    )
}

/// The validator checks `format`, so a `date-time` that is not one fails the produce, instead of
/// the store into the lake.
pub(crate) fn invalid_date_time() -> Case {
    Case::new(
        json!({ "type": "string", "format": "date-time" }),
        vec![vec![json!("yesterday")]],
        Expected::InvalidRecord,
    )
}

/// The validator checks every `format`, also one that the lake stores as a string.
pub(crate) fn email_that_is_not_an_email() -> Case {
    Case::new(
        json!({ "type": "string", "format": "email" }),
        vec![vec![json!("not an email")]],
        Expected::InvalidRecord,
    )
}
