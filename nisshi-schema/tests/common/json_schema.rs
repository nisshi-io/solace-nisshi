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

use std::sync::Arc;

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Fields},
    util::pretty::pretty_format_batches,
};
use bytes::Bytes;
use nisshi_sans_io::record::{Record, inflated::Batch};
use nisshi_schema::{Registry, Result};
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
pub(crate) struct Stored {
    /// The data type of the `value` column in the table's schema, as the lake records it.
    ///
    /// A query can read a column as another type: DataFusion reads a string column as
    /// `Utf8View`. So this type comes from the table's schema, not from a query.
    pub(crate) value_type: DataType,

    /// The rows of [`SELECT_VALUES`].
    pub(crate) rows: Vec<RecordBatch>,
}

/// A schema for a topic's value, the batches of values that a producer sends, and the table that
/// the lake must hold after it stores them.
pub(crate) struct Case {
    pub(crate) value_schema: Value,
    pub(crate) batches: Vec<Vec<Value>>,
    pub(crate) expected: Expected,
}

/// What the lake must hold after it stores a case's batches.
pub(crate) enum Expected {
    /// The table's `value` column has this Arrow data type, and [`SELECT_VALUES`] formats as these
    /// lines.
    Stored {
        data_type: &'static str,
        rows: &'static [&'static str],
    },
}

impl Case {
    fn schema(&self) -> Value {
        json!({
            "type": "object",
            "properties": { "value": self.value_schema }
        })
    }

    async fn registry(&self, topic: &str) -> Result<Registry> {
        let object_store = InMemory::new();
        _ = object_store
            .put(
                &Path::from(format!("{topic}.json")),
                serde_json::to_vec(&self.schema())
                    .map(Bytes::from)
                    .map(PutPayload::from)?,
            )
            .await?;
        Ok(Registry::new(object_store))
    }

    fn produced_batches(&self) -> Result<Vec<Batch>> {
        let mut next_timestamp = BASE_TIMESTAMP;
        self.batches
            .iter()
            .map(|values| {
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
                batch.build().map_err(Into::into)
            })
            .collect()
    }
}

/// Validates each batch of the case against its schema, stores the batches in order with
/// `store_and_select`, and checks the table that the lake holds.
///
/// `store_and_select` stores the batches in a new table for the topic, registers that table as
/// `t`, and returns what the table holds.
pub(crate) async fn check(
    store_and_select: impl AsyncFnOnce(&str, Registry, &[Batch]) -> Result<Stored>,
    topic: &str,
    case: Case,
) -> Result<()> {
    let registry = case.registry(topic).await?;
    let batches = case.produced_batches()?;

    for batch in &batches {
        registry.validate(topic, batch).await?;
    }

    let stored = store_and_select(topic, registry, &batches).await?;

    match case.expected {
        Expected::Stored { data_type, rows } => {
            let stored_rows = pretty_format_batches(&stored.rows)?.to_string();

            pretty_assertions::assert_eq!(
                without_metadata(&stored.value_type).to_string(),
                data_type
            );
            pretty_assertions::assert_eq!(stored_rows.trim().lines().collect::<Vec<_>>(), rows);
        }
    }

    Ok(())
}

/// Returns the data type with the metadata of each nested field removed.
///
/// The metadata holds the field ids, which depend on how many fields the table has before the
/// `value` column, so a case compares names and types only.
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
            integer,
            number_with_fractions,
            object,
            object_in_array,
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
    Case {
        value_schema: json!({ "type": "string" }),
        batches: vec![vec![json!("Déjà vu"), json!("")]],
        expected: Expected::Stored {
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
    }
}

pub(crate) fn integer() -> Case {
    Case {
        value_schema: json!({ "type": "integer" }),
        batches: vec![vec![json!(42), json!(-1), json!(i64::MAX)]],
        expected: Expected::Stored {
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
    }
}

pub(crate) fn number_with_fractions() -> Case {
    Case {
        value_schema: json!({ "type": "number" }),
        batches: vec![vec![json!(5.5), json!(2.99792458e8)]],
        expected: Expected::Stored {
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
    }
}

pub(crate) fn boolean() -> Case {
    Case {
        value_schema: json!({ "type": "boolean" }),
        batches: vec![vec![json!(true), json!(false)]],
        expected: Expected::Stored {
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
    }
}

pub(crate) fn object() -> Case {
    Case {
        value_schema: json!({
            "type": "object",
            "properties": {
                "number": { "type": "integer" },
                "street_name": { "type": "string" }
            }
        }),
        batches: vec![vec![
            json!({ "number": 1600, "street_name": "Pennsylvania" }),
            json!({ "number": 24, "street_name": "Sussex" }),
        ]],
        expected: Expected::Stored {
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
    }
}

pub(crate) fn array_of_strings() -> Case {
    Case {
        value_schema: json!({ "type": "array", "items": { "type": "string" } }),
        batches: vec![vec![json!(["a", "b"]), json!([])]],
        expected: Expected::Stored {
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
    }
}

pub(crate) fn object_in_array() -> Case {
    Case {
        value_schema: json!({
            "type": "array",
            "items": {
                "type": "object",
                "properties": { "quantity": { "type": "integer" } }
            }
        }),
        batches: vec![vec![json!([{ "quantity": 6 }, { "quantity": 11 }])]],
        expected: Expected::Stored {
            data_type: "List(Struct(\"quantity\": Int64), field: 'element')",
            rows: &[
                "+---------------------------------+",
                "| value                           |",
                "+---------------------------------+",
                "| [{quantity: 6}, {quantity: 11}] |",
                "+---------------------------------+",
            ],
        },
    }
}
