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

//! Runs each Delta scenario on a taxi topic in each schema format: Avro, JSON and Protobuf.
//!
//! The topic settings work on the Arrow batch that each format makes, and each format makes
//! its batch in its own way. A scenario that passes for one format shows nothing about the
//! others, so each scenario here runs once for each format, with one expected result.

use std::assert_matches;

use serde_json::Value;
use tempfile::TempDir;

use crate::{AsKafkaRecord as _, Schema, Validator as _};

use super::*;

const TOPIC: &str = "taxi";
const DATABASE: &str = "pqr";
const PARTITION: i32 = 32123;
const BASE_TIMESTAMP: i64 = 119_731_017_000;

/// The schema format of the taxi topic.
#[derive(Clone, Copy, Debug)]
enum Format {
    Avro,
    Json,
    Protobuf,
}

impl Format {
    /// Returns the file name that the registry finds the taxi schema by, and the schema.
    fn taxi_schema(self) -> (&'static str, Bytes) {
        match self {
            Self::Avro => (
                "taxi.avsc",
                Bytes::from_static(include_bytes!("../../../../tests/taxi.avsc")),
            ),
            Self::Json => (
                "taxi.json",
                Bytes::from_static(include_bytes!("../../../../tests/taxi.json")),
            ),
            Self::Protobuf => (
                "taxi.proto",
                Bytes::from_static(include_bytes!("../../../../../etc/schema/taxi.proto")),
            ),
        }
    }
}

/// A Delta lake house in a temporary directory, for the taxi topic in one schema format.
struct Lake {
    schema: Schema,
    house: House,
    location: String,
    // Dropping the `TempDir` deletes the directory, and the lake house writes its tables there.
    _directory: TempDir,
}

impl Lake {
    async fn new(format: Format) -> Result<Self> {
        let (file_name, definition) = format.taxi_schema();

        let object_store = InMemory::new();
        _ = object_store
            .put(&Path::from(file_name), PutPayload::from(definition))
            .await?;
        let registry = Registry::new(object_store);

        let schema = registry
            .schema(TOPIC)
            .await?
            .ok_or_else(|| Error::Message(format!("{file_name} is not in the registry")))?;

        let directory = tempdir()?;
        let location = format!("file://{}", directory.path().to_str().unwrap());

        let house = Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
            .location(Url::parse(&location)?)
            .database(Some(DATABASE.into()))
            .schema_registry(registry)
            .build()?;

        Ok(Self {
            schema,
            house,
            location,
            _directory: directory,
        })
    }

    /// Encodes each value in the lake's schema format, and stores the values as one batch,
    /// with the given topic settings.
    async fn store(&self, settings: &[(&str, &str)], values: &[Value]) -> Result<()> {
        let mut batch = Batch::builder().base_timestamp(BASE_TIMESTAMP);
        for value in values {
            batch = batch.record(self.schema.as_kafka_record(&json!({ "value": value }))?);
        }
        let batch = batch.build()?;

        self.schema.validate(&batch)?;

        self.house
            .store(TOPIC, PARTITION, 0, &batch, topic_config(settings))
            .await
    }

    async fn table(&self) -> Result<DeltaTable> {
        let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
            "{}/{DATABASE}.{TOPIC}",
            self.location
        ))?)?
        .build()?;
        table.load().await?;
        Ok(table)
    }

    /// Returns the names of the taxi table's partition columns.
    async fn partition_columns(&self) -> Result<Vec<String>> {
        Ok(self
            .table()
            .await?
            .snapshot()?
            .metadata()
            .partition_columns()
            .to_owned())
    }

    /// Returns the names of the taxi table's columns, in order of name, because the column
    /// order differs by format.
    async fn column_names(&self) -> Result<Vec<String>> {
        let mut names = self
            .table()
            .await?
            .snapshot()?
            .schema()
            .fields()
            .map(|field| field.name().to_owned())
            .collect::<Vec<_>>();
        names.sort();
        Ok(names)
    }

    /// Runs the query on the taxi table, which it names `t`, and returns the result formatted
    /// as a table.
    async fn query(&self, sql: &str) -> Result<Vec<String>> {
        let ctx = SessionContext::new();
        _ = ctx.register_table("t", self.table().await?.table_provider().await?)?;
        let results = ctx.sql(sql).await?.collect().await?;

        Ok(pretty_format_batches(&results)?
            .to_string()
            .trim()
            .lines()
            .map(String::from)
            .collect())
    }
}

/// Returns the describe-configs result of the taxi topic, with the given topic settings.
fn topic_config(settings: &[(&str, &str)]) -> DescribeConfigsResult {
    DescribeConfigsResult::default()
        .error_code(ErrorCode::None.into())
        .error_message(None)
        .resource_type(ConfigResource::Topic.into())
        .resource_name(TOPIC.into())
        .configs(Some(
            settings
                .iter()
                .map(|(name, value)| {
                    DescribeConfigsResourceResult::default()
                        .name(String::from(*name))
                        .value(Some(String::from(*value)))
                        .read_only(true)
                        .is_default(None)
                        .config_source(None)
                        .is_sensitive(false)
                        .synonyms(None)
                        .config_type(None)
                        .documentation(None)
                })
                .collect(),
        ))
}

fn taxi_trip() -> Value {
    json!({
        "vendor_id": 1,
        "trip_id": 1000371,
        "trip_distance": 1.8,
        "fare_amount": 15.32,
        "store_and_fwd": "N"
    })
}

/// Defines a module for each scenario, with a test that runs the scenario for each format.
macro_rules! each_format {
    ($($scenario:ident),+ $(,)?) => {
        $(
            mod $scenario {
                use super::*;

                #[tokio::test]
                async fn avro() -> Result<()> {
                    super::$scenario(Format::Avro).await
                }

                #[tokio::test]
                async fn json() -> Result<()> {
                    super::$scenario(Format::Json).await
                }

                #[tokio::test]
                async fn protobuf() -> Result<()> {
                    super::$scenario(Format::Protobuf).await
                }
            }
        )+
    };
}

each_format!(
    meta_and_value_are_struct_columns,
    normalize_makes_a_column_of_each_field,
    normalize_separator_joins_column_names,
    timestamp_and_enum_columns,
    generate_adds_a_column,
    partition_on_a_normalized_column,
    partition_on_an_unnormalized_column_is_an_error,
    partition_on_a_generated_column,
    partition_on_columns_generated_from_meta_and_value,
    unsafe_generated_column_is_left_out,
);

async fn meta_and_value_are_struct_columns(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(&[], &[taxi_trip()]).await?;

    let rows = lake
        .query(
            "select meta['partition'] as partition, meta['year'] as year, \
             meta['month'] as month, meta['day'] as day, \
             value['vendor_id'] as vendor_id, value['trip_id'] as trip_id, \
             value['trip_distance'] as trip_distance, value['fare_amount'] as fare_amount \
             from t",
        )
        .await?;

    assert_eq!(
        rows,
        [
            "+-----------+------+-------+-----+-----------+---------+---------------+-------------+",
            "| partition | year | month | day | vendor_id | trip_id | trip_distance | fare_amount |",
            "+-----------+------+-------+-----+-----------+---------+---------------+-------------+",
            "| 32123     | 1973 | 10    | 17  | 1         | 1000371 | 1.8           | 15.32       |",
            "+-----------+------+-------+-----+-----------+---------+---------------+-------------+",
        ]
    );

    Ok(())
}

async fn normalize_makes_a_column_of_each_field(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(&[("tansu.lake.normalize", "true")], &[taxi_trip()])
        .await?;

    let rows = lake
        .query(
            r#"select "meta.partition", "meta.year", "meta.month", "meta.day",
               "value.vendor_id", "value.trip_id", "value.trip_distance", "value.fare_amount"
               from t"#,
        )
        .await?;

    assert_eq!(
        rows,
        [
            "+----------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+",
            "| meta.partition | meta.year | meta.month | meta.day | value.vendor_id | value.trip_id | value.trip_distance | value.fare_amount |",
            "+----------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+",
            "| 32123          | 1973      | 10         | 17       | 1               | 1000371       | 1.8                 | 15.32             |",
            "+----------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+",
        ]
    );

    Ok(())
}

async fn normalize_separator_joins_column_names(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(
        &[
            ("tansu.lake.normalize", "true"),
            ("tansu.lake.normalize.separator", "_"),
        ],
        &[taxi_trip()],
    )
    .await?;

    let rows = lake
        .query("select meta_partition, value_vendor_id, value_fare_amount from t")
        .await?;

    assert_eq!(
        rows,
        [
            "+----------------+-----------------+-------------------+",
            "| meta_partition | value_vendor_id | value_fare_amount |",
            "+----------------+-----------------+-------------------+",
            "| 32123          | 1               | 15.32             |",
            "+----------------+-----------------+-------------------+",
        ]
    );

    Ok(())
}

async fn timestamp_and_enum_columns(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(&[], &[taxi_trip()]).await?;

    let rows = lake
        .query(
            "select meta['timestamp'] as timestamp, value['store_and_fwd'] as store_and_fwd \
             from t",
        )
        .await?;

    // These columns differ by format. JSON stores the timestamp as an RFC 3339 string, and
    // Avro and Protobuf store it as a timestamp. Protobuf stores the number of an enum value,
    // and Avro and JSON store its symbol.
    let expected = match format {
        Format::Avro => [
            "+---------------------+---------------+",
            "| timestamp           | store_and_fwd |",
            "+---------------------+---------------+",
            "| 1973-10-17T18:36:57 | N             |",
            "+---------------------+---------------+",
        ],
        Format::Json => [
            "+---------------------------+---------------+",
            "| timestamp                 | store_and_fwd |",
            "+---------------------------+---------------+",
            "| 1973-10-17T18:36:57+00:00 | N             |",
            "+---------------------------+---------------+",
        ],
        Format::Protobuf => [
            "+---------------------+---------------+",
            "| timestamp           | store_and_fwd |",
            "+---------------------+---------------+",
            "| 1973-10-17T18:36:57 | 0             |",
            "+---------------------+---------------+",
        ],
    };

    assert_eq!(rows, expected);

    Ok(())
}

async fn generate_adds_a_column(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(
        &[("tansu.lake.generate.date", "cast(meta.timestamp as date)")],
        &[taxi_trip()],
    )
    .await?;

    let rows = lake.query("select date from t").await?;

    assert_eq!(
        rows,
        [
            "+------------+",
            "| date       |",
            "+------------+",
            "| 1973-10-17 |",
            "+------------+",
        ]
    );

    Ok(())
}

async fn partition_on_a_normalized_column(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(
        &[
            ("tansu.lake.normalize", "true"),
            ("tansu.lake.partition", "value.vendor_id"),
        ],
        &[taxi_trip()],
    )
    .await?;

    assert_eq!(lake.partition_columns().await?, ["value.vendor_id"]);

    let rows = lake
        .query(r#"select "value.vendor_id", "value.trip_id" from t"#)
        .await?;

    assert_eq!(
        rows,
        [
            "+-----------------+---------------+",
            "| value.vendor_id | value.trip_id |",
            "+-----------------+---------------+",
            "| 1               | 1000371       |",
            "+-----------------+---------------+",
        ]
    );

    Ok(())
}

async fn partition_on_an_unnormalized_column_is_an_error(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    let result = lake
        .store(
            &[("tansu.lake.partition", "value.vendor_id")],
            &[taxi_trip()],
        )
        .await;

    // Without normalization, `value` is one struct column, and the table has no column
    // named `value.vendor_id`.
    assert_matches!(
        result,
        Err(Error::DeltaTable(ref error))
            if matches!(
                &**error,
                deltalake::errors::DeltaTableError::Generic(message)
                    if message == "Partition column value.vendor_id not found in schema"
            )
    );

    Ok(())
}

async fn partition_on_a_generated_column(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(
        &[
            ("tansu.lake.generate.date", "cast(meta.timestamp as date)"),
            ("tansu.lake.partition", "date"),
        ],
        &[taxi_trip()],
    )
    .await?;

    assert_eq!(lake.partition_columns().await?, ["date"]);

    let rows = lake.query("select date from t").await?;

    assert_eq!(
        rows,
        [
            "+------------+",
            "| date       |",
            "+------------+",
            "| 1973-10-17 |",
            "+------------+",
        ]
    );

    Ok(())
}

async fn partition_on_columns_generated_from_meta_and_value(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(
        &[
            ("tansu.lake.generate.year", "cast(meta.year as integer)"),
            ("tansu.lake.generate.month", "cast(meta.month as integer)"),
            ("tansu.lake.generate.day", "cast(meta.day as integer)"),
            (
                "tansu.lake.generate.vendor_id",
                "cast(value.vendor_id as integer)",
            ),
            ("tansu.lake.partition", "year,month,day,vendor_id"),
        ],
        &[taxi_trip()],
    )
    .await?;

    assert_eq!(
        lake.partition_columns().await?,
        ["year", "month", "day", "vendor_id"]
    );

    let rows = lake
        .query("select year, month, day, vendor_id from t")
        .await?;

    assert_eq!(
        rows,
        [
            "+------+-------+-----+-----------+",
            "| year | month | day | vendor_id |",
            "+------+-------+-----+-----------+",
            "| 1973 | 10    | 17  | 1         |",
            "+------+-------+-----+-----------+",
        ]
    );

    Ok(())
}

async fn unsafe_generated_column_is_left_out(format: Format) -> Result<()> {
    let _guard = init_tracing()?;

    let lake = Lake::new(format).await?;
    lake.store(
        &[
            ("tansu.lake.generate.date", "cast(meta.timestamp as date)"),
            // A generated column accepts only a cast of a column path, and `1/0` is not a
            // column path.
            ("tansu.lake.generate.evil", "cast(1/0 as integer)"),
        ],
        &[taxi_trip()],
    )
    .await?;

    assert_eq!(lake.column_names().await?, ["date", "meta", "value"]);

    Ok(())
}
