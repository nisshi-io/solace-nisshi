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

use std::assert_matches;

use super::*;
use crate::json::MessageKind;
use tracing::{debug, error};

#[cfg(feature = "iceberg")]
use arrow::util::pretty::pretty_format_batches;

#[cfg(feature = "iceberg")]
use datafusion::prelude::*;

#[cfg(feature = "iceberg")]
use iceberg::{
    io::FileIO,
    spec::{
        DataFile, DataFileFormat::Parquet, Schema as IcebergSchema, SchemaRef as IcebergSchemaRef,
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
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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
        "+--------------------------------------------------------------------------------+---------+-----------------------------------------+",
        "| meta                                                                           | key     | value                                   |",
        "+--------------------------------------------------------------------------------+---------+-----------------------------------------+",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 12321.0 | {email: alice@example.com, name: alice} |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 32123.0 | {email: bob@example.com, name: bob}     |",
        "+--------------------------------------------------------------------------------+---------+-----------------------------------------+",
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
        "../../../../etc/schema/grade.json"
    )))?;

    let kv = if let Value::Array(values) =
        serde_json::from_slice::<Value>(include_bytes!("../../../../etc/data/grades.json"))?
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
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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
        "+--------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
        "| meta                                                                           | key         | value                                                                                                         |",
        "+--------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 123-45-6789 | {final: 49.0, first: Aloysius, grade: D-, last: Alfalfa, test1: 40.0, test2: 90.0, test3: 100.0, test4: 83.0} |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 123-12-1234 | {final: 48.0, first: University, grade: D+, last: Alfred, test1: 41.0, test2: 97.0, test3: 96.0, test4: 97.0} |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 567-89-0123 | {final: 44.0, first: Gramma, grade: C, last: Gerty, test1: 41.0, test2: 80.0, test3: 60.0, test4: 40.0}       |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 087-65-4321 | {final: 47.0, first: Electric, grade: B-, last: Android, test1: 42.0, test2: 23.0, test3: 36.0, test4: 45.0}  |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 456-78-9012 | {final: 45.0, first: Fred, grade: A-, last: Bumpkin, test1: 43.0, test2: 78.0, test3: 88.0, test4: 77.0}      |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 234-56-7890 | {final: 46.0, first: Betty, grade: C-, last: Rubble, test1: 44.0, test2: 90.0, test3: 80.0, test4: 90.0}      |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 345-67-8901 | {final: 43.0, first: Cecil, grade: F, last: Noshow, test1: 45.0, test2: 11.0, test3: -1.0, test4: 4.0}        |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 632-79-9939 | {final: 50.0, first: Bif, grade: B+, last: Buff, test1: 46.0, test2: 20.0, test3: 30.0, test4: 40.0}          |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 223-45-6789 | {final: 83.0, first: Andrew, grade: A, last: Airpump, test1: 49.0, test2: 1.0, test3: 90.0, test4: 100.0}     |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 143-12-1234 | {final: 97.0, first: Jim, grade: A+, last: Backus, test1: 48.0, test2: 1.0, test3: 97.0, test4: 96.0}         |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 565-89-0123 | {final: 40.0, first: Art, grade: D+, last: Carnivore, test1: 44.0, test2: 1.0, test3: 80.0, test4: 60.0}      |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 087-75-4321 | {final: 45.0, first: Jim, grade: C+, last: Dandy, test1: 47.0, test2: 1.0, test3: 23.0, test4: 36.0}          |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 456-71-9012 | {final: 77.0, first: Ima, grade: B-, last: Elephant, test1: 45.0, test2: 1.0, test3: 78.0, test4: 88.0}       |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 234-56-2890 | {final: 90.0, first: Benny, grade: B-, last: Franklin, test1: 50.0, test2: 1.0, test3: 90.0, test4: 80.0}     |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 345-67-3901 | {final: 4.0, first: Boy, grade: B, last: George, test1: 40.0, test2: 1.0, test3: 11.0, test4: -1.0}           |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 632-79-9439 | {final: 40.0, first: Harvey, grade: C, last: Heffalump, test1: 30.0, test2: 1.0, test3: 20.0, test4: 30.0}    |",
        "+--------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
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
                Record::builder().key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?),
            );
        }

        batch.build()?
    };

    let record_batch = schema
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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
        "+--------------------------------------------------------------------------------+---------+",
        "| meta                                                                           | key     |",
        "+--------------------------------------------------------------------------------+---------+",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 12321.0 |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 23432.0 |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 34543.0 |",
        "+--------------------------------------------------------------------------------+---------+",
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
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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
        "+--------------------------------------------------------------------------------+---------+-------------------+",
        "| meta                                                                           | key     | value             |",
        "+--------------------------------------------------------------------------------+---------+-------------------+",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 12321.0 | alice@example.com |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 32123.0 | bob@example.com   |",
        "+--------------------------------------------------------------------------------+---------+-------------------+",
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
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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
        "+--------------------------------------------------------------------------------+---------+-----------+",
        "| meta                                                                           | key     | value     |",
        "+--------------------------------------------------------------------------------+---------+-----------+",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 12321.0 | [a, b, c] |",
        "| {day: 13, month: 2, partition: 0, timestamp: 2009-02-13T23:31:30Z, year: 2009} | 32123.0 | [p, q, r] |",
        "+--------------------------------------------------------------------------------+---------+-----------+",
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
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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
        .as_arrow_for_lake(topic, 0, &batch, LakeHouseType::Iceberg, false)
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

/// Returns the `value` column of the batch that the schema makes from records of the given encoded
/// values, after the schema validates them.
async fn value_array(schema: Value, encoded: &[&str]) -> Result<arrow::array::ArrayRef> {
    let schema = serde_json::to_vec(&schema)
        .map_err(Into::into)
        .map(Bytes::from)
        .and_then(Schema::try_from)?;

    let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);
    for encoded in encoded {
        batch = batch.record(Record::builder().value(Bytes::from(encoded.to_string()).into()));
    }
    let batch = batch.build()?;

    crate::Validator::validate(&schema, &batch)?;

    schema
        .as_arrow_for_lake("abc", 0, &batch, LakeHouseType::Parquet, false)
        .await?
        .column_by_name(MessageKind::Value.as_ref())
        .cloned()
        .ok_or_else(|| Error::Message(String::from("value column")))
}

/// Returns the `value` column of the batch that the schema makes from the given values,
/// formatted as a table, with a null as `NULL` so that it differs from an empty string or list.
async fn value_column(schema: Value, values: &[Value]) -> Result<Vec<String>> {
    let encoded = values.iter().map(Value::to_string).collect::<Vec<_>>();
    let value = value_array(
        schema,
        &encoded.iter().map(String::as_str).collect::<Vec<_>>(),
    )
    .await?;

    Ok(arrow::util::pretty::pretty_format_columns_with_options(
        MessageKind::Value.as_ref(),
        &[value],
        &arrow::util::display::FormatOptions::new().with_null("NULL"),
    )?
    .to_string()
    .trim()
    .lines()
    .map(String::from)
    .collect())
}

#[tokio::test]
async fn objects_in_one_array_hold_null_for_each_property_they_leave_out() -> Result<()> {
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

    assert_eq!(
        values,
        [
            "+-----------------------------------------------------------------------------------------------------+",
            "| value                                                                                               |",
            "+-----------------------------------------------------------------------------------------------------+",
            "| [{location: NULL, quantity: 6.0}, {location: abc, quantity: NULL}, {location: NULL, quantity: 1.5}] |",
            "+-----------------------------------------------------------------------------------------------------+",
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
            "| NULL        |",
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

    let values = value_column(schema, &[json!([{ "cells": [1, 2] }, { "cells": [3] }])]).await?;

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
        .as_arrow_for_lake("abc", 0, &batch, LakeHouseType::Parquet, false)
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

    // The columns meta and value take ids 1 and 2, the five fields of meta take 3 to 7, and the
    // element of value takes 8.
    assert_eq!(
        name.metadata()
            .get(parquet::arrow::PARQUET_FIELD_ID_META_KEY)
            .map(String::as_str),
        Some("9")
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

    let values = value_array(schema, &[&i64::MIN.to_string(), &i64::MAX.to_string()]).await?;

    assert_eq!(
        values.as_any().downcast_ref::<arrow::array::Int64Array>(),
        Some(&arrow::array::Int64Array::from(vec![i64::MIN, i64::MAX]))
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

    assert_matches!(
        result,
        Err(Error::UnstorableValue {
            column,
            reason: Unstorable::IntegerOutOfRange,
        }) if column == "value"
    );

    Ok(())
}

#[tokio::test]
async fn integer_above_i64_max_beside_one_written_with_a_fraction_is_an_error() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "integer" } }
    });

    let result = value_array(schema, &["9223372036854775809", "1.0"]).await;

    assert_matches!(
        result,
        Err(Error::UnstorableValue {
            reason: Unstorable::IntegerOutOfRange,
            ..
        })
    );

    Ok(())
}

#[tokio::test]
async fn integers_written_with_a_fraction_or_an_exponent_are_stored() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "integer" } }
    });

    let values = value_array(
        schema,
        &["1.0", "-1e2", "9007199254740991.0", "-9007199254740991e0"],
    )
    .await?;

    assert_eq!(
        values.as_any().downcast_ref::<arrow::array::Int64Array>(),
        Some(&arrow::array::Int64Array::from(vec![
            1,
            -100,
            TWO_TO_THE_53 - 1,
            -(TWO_TO_THE_53 - 1)
        ]))
    );

    Ok(())
}

#[tokio::test]
async fn integer_that_the_float_rounds_is_an_error_in_an_integer_column() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "integer" } }
    });

    // serde_json parses each as a float that differs from the integer written: -2^63, 2^53, 2^53
    // and 2^63.
    for encoded in [
        "-9223372036854775809",
        "9007199254740993.0",
        "9007199254740993e0",
        "9223372036854775807.0",
    ] {
        let result = value_array(schema.clone(), &[encoded]).await;

        assert_matches!(
            result,
            Err(Error::UnstorableValue {
                reason: Unstorable::InexactNumber,
                ..
            }),
            "{encoded}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn integer_written_with_an_exponent_outside_the_range_of_i64_is_an_error() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "integer" } }
    });

    // A float holds each exactly: 2^63 and -2^63 - 2^11.
    for encoded in ["9223372036854775808.0", "-9223372036854777856e0"] {
        let result = value_array(schema.clone(), &[encoded]).await;

        assert_matches!(
            result,
            Err(Error::UnstorableValue {
                reason: Unstorable::IntegerOutOfRange,
                ..
            }),
            "{encoded}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn unstorable_value_names_the_path_of_its_column() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "object",
                "properties": {
                    "order": {
                        "type": "object",
                        "properties": { "amount": { "type": "integer" } }
                    },
                    "prices": { "type": "array", "items": { "type": "number" } }
                }
            }
        }
    });

    for (encoded, path, expected) in [
        (
            r#"{"order": {"amount": 9223372036854775808}}"#,
            "value.order.amount",
            Unstorable::IntegerOutOfRange,
        ),
        (
            r#"{"prices": [0.5, 9007199254740993]}"#,
            "value.prices.element",
            Unstorable::RoundedInteger,
        ),
    ] {
        let result = value_array(schema.clone(), &[encoded]).await;

        assert_matches!(
            result,
            Err(Error::UnstorableValue { column, reason })
                if column == path && reason == expected,
            "{encoded}"
        );
    }

    Ok(())
}

/// 2^53, the largest power of two below which a float holds every integer.
const TWO_TO_THE_53: i64 = 1 << 53;

#[tokio::test]
async fn integers_that_a_float_holds_exactly_are_stored_in_a_number_column() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "number" } }
    });

    // A float holds 2^53 + 2 exactly, but not 2^53 + 1.
    let values = value_column(
        schema,
        &[
            json!(-TWO_TO_THE_53),
            json!(TWO_TO_THE_53),
            json!(TWO_TO_THE_53 + 2),
            json!(0.5),
        ],
    )
    .await?;

    assert_eq!(
        values,
        [
            "+---------------------+",
            "| value               |",
            "+---------------------+",
            "| -9007199254740992.0 |",
            "| 9007199254740992.0  |",
            "| 9007199254740994.0  |",
            "| 0.5                 |",
            "+---------------------+",
        ]
    );

    Ok(())
}

#[tokio::test]
async fn integer_that_a_float_rounds_is_an_error_in_a_number_column() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": { "value": { "type": "number" } }
    });

    for value in [
        json!(TWO_TO_THE_53 + 1),
        json!(-TWO_TO_THE_53 - 1),
        json!(u64::MAX),
    ] {
        let result = value_column(schema.clone(), &[json!(0.5), value.clone()]).await;

        assert_matches!(
            result,
            Err(Error::UnstorableValue {
                reason: Unstorable::RoundedInteger,
                ..
            }),
            "{value}"
        );
    }

    Ok(())
}

/// The number of `integer` properties in the schema of [`batch_of_empty_objects`], chosen so that
/// [`MAX_VALUES`] is a whole number of records.
const PROPERTIES: usize = 10_233;

/// The values that one record of [`batch_of_empty_objects`] takes: a slot for each property, one
/// for the value's struct, and six for the meta struct and its partition, timestamp, year, month
/// and day.
const VALUES_PER_RECORD: usize = PROPERTIES + 1 + 6;

/// Returns the batch of `records` empty objects, as Arrow, for a schema of [`PROPERTIES`] optional
/// `integer` properties. Each record leaves out every property, so each takes a null slot for each.
async fn batch_of_empty_objects(records: usize) -> Result<RecordBatch> {
    let properties = (0..PROPERTIES)
        .map(|property| (format!("p{property}"), json!({ "type": "integer" })))
        .collect::<serde_json::Map<_, _>>();

    let schema = serde_json::to_vec(&json!({
        "type": "object",
        "properties": { "value": { "type": "object", "properties": properties } }
    }))
    .map_err(Into::into)
    .map(Bytes::from)
    .and_then(Schema::try_from)?;

    let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);
    for _ in 0..records {
        batch = batch.record(Record::builder().value(Bytes::from_static(b"{}").into()));
    }
    let batch = batch.build()?;

    crate::Validator::validate(&schema, &batch)?;

    schema
        .as_arrow_for_lake("abc", 0, &batch, LakeHouseType::Parquet, false)
        .await
}

#[tokio::test]
async fn batch_within_the_value_limit_is_converted() -> Result<()> {
    let _guard = init_tracing()?;

    assert_eq!(MAX_VALUES % VALUES_PER_RECORD, 0);
    let records = MAX_VALUES / VALUES_PER_RECORD;

    let record_batch = batch_of_empty_objects(records).await?;

    assert_eq!(record_batch.num_rows(), records);

    Ok(())
}

#[tokio::test]
async fn batch_over_the_value_limit_is_an_error() -> Result<()> {
    let _guard = init_tracing()?;

    let records = MAX_VALUES / VALUES_PER_RECORD + 1;

    let result = batch_of_empty_objects(records).await;

    assert_matches!(
        result,
        Err(Error::TooManyArrowValues { limit }) if limit == MAX_VALUES
    );

    Ok(())
}

/// Returns the number of Arrow values that one record's `value` column takes from the budget.
fn values_taken(schema: Value, value: Value) -> Result<usize> {
    let schema =
        serde_json::to_vec(&json!({ "type": "object", "properties": { "value": schema } }))
            .map_err(Into::into)
            .map(Bytes::from)
            .and_then(Schema::try_from)?;
    let column = schema
        .columns(LakeHouseType::Delta)?
        .value
        .as_ref()
        .ok_or_else(|| Error::Message(String::from("value column")))?;

    let mut budget = Budget(MAX_VALUES);
    append(column, value, builder(column).as_mut(), &mut budget, false)?;
    Ok(MAX_VALUES - budget.0)
}

#[test]
fn each_value_takes_one_from_the_budget() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": {
            "tags": { "type": "array", "items": { "type": "string" } },
            "scores": { "type": "object", "additionalProperties": { "type": "integer" } },
            "address": {
                "type": ["object", "null"],
                "properties": { "city": { "type": "string" }, "zip": { "type": "string" } }
            }
        }
    });

    // The object, its list and its two items, its map and its key and value, and its null
    // address and the address's two properties.
    assert_eq!(
        values_taken(
            schema.clone(),
            json!({ "tags": ["a", "b"], "scores": { "x": 1 }, "address": null })
        )?,
        1 + 3 + 3 + 3
    );

    // The null object, and a null for each property and for each property nested in one: tags,
    // scores, address, city and zip.
    assert_eq!(values_taken(schema, Value::Null)?, 1 + 5);

    Ok(())
}

/// Returns the `meta` column of a batch of one record with the given timestamp, in milliseconds.
async fn meta_of(timestamp: i64) -> Result<arrow::array::StructArray> {
    let schema = serde_json::to_vec(&json!({
        "type": "object",
        "properties": { "value": { "type": "integer" } }
    }))
    .map_err(Into::into)
    .map(Bytes::from)
    .and_then(Schema::try_from)?;

    let batch = Batch::builder()
        .base_timestamp(timestamp)
        .record(Record::builder().value(Bytes::from_static(b"1").into()))
        .build()?;

    schema
        .as_arrow_for_lake("abc", 0, &batch, LakeHouseType::Parquet, false)
        .await?
        .column_by_name(MessageKind::Meta.as_ref())
        .and_then(|meta| meta.as_any().downcast_ref::<arrow::array::StructArray>())
        .cloned()
        .ok_or_else(|| Error::Message(String::from("meta column")))
}

#[tokio::test]
async fn meta_holds_a_timestamp_before_year_0_to_the_millisecond() -> Result<()> {
    let _guard = init_tracing()?;

    // 0.123 seconds past noon on 1 June of the year -1.
    let timestamp = NaiveDate::from_ymd_opt(-1, 6, 1)
        .and_then(|date| date.and_hms_milli_opt(12, 0, 0, 123))
        .map(|date_time| date_time.and_utc().timestamp_millis())
        .ok_or_else(|| Error::Message(String::from("date")))?;

    let meta = meta_of(timestamp).await?;

    let column = |name: &str| {
        meta.column_by_name(name)
            .cloned()
            .ok_or_else(|| Error::Message(name.to_owned()))
    };

    assert_eq!(
        column("timestamp")?
            .as_any()
            .downcast_ref::<arrow::array::TimestampMicrosecondArray>()
            .map(|timestamps| timestamps.value(0)),
        Some(timestamp * 1_000)
    );
    for (name, expected) in [("year", -1), ("month", 6), ("day", 1)] {
        assert_eq!(
            column(name)?
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .map(|values| values.value(0)),
            Some(expected),
            "{name}"
        );
    }

    Ok(())
}

/// A table formats a null and the string `NULL` alike, so this test reads the null bits and the
/// strings of the column.
#[tokio::test]
async fn null_and_missing_strings_are_nulls_and_the_string_null_is_a_string() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "object",
                "properties": { "name": { "type": ["string", "null"] } }
            }
        }
    });

    let values = value_array(schema, &[r#"{"name": "NULL"}"#, r#"{"name": null}"#, "{}"]).await?;

    let names = values
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .and_then(|value| value.column_by_name("name"))
        .and_then(|names| names.as_any().downcast_ref::<arrow::array::StringArray>())
        .cloned()
        .ok_or_else(|| Error::Message(String::from("name column")))?;

    assert_eq!(names.iter().collect::<Vec<_>>(), [Some("NULL"), None, None]);

    Ok(())
}

mod exact_numbers;
