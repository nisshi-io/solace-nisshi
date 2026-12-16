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

use arrow::util::pretty::pretty_format_batches;
use bytes::Bytes;
use datafusion::execution::context::SessionContext;
use deltalake::DeltaTableBuilder;
use nisshi_sans_io::{
    ConfigResource, ErrorCode,
    describe_configs_response::DescribeConfigsResourceResult,
    record::{Record, inflated::Batch},
};
use object_store::{ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};
use serde_json::json;
use std::{fs::File, marker::PhantomData, str::FromStr as _, sync::Arc, thread};
use tempfile::tempdir;
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::EnvFilter;

use crate::Error;

use super::*;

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

mod sql {
    use datafusion::{
        logical_expr::sqlparser::ast::Expr,
        sql::sqlparser::{
            ast::{CastKind, DataType as SqlDataType},
            dialect::GenericDialect,
            parser::Parser,
        },
    };

    use super::*;

    #[test]
    fn sql_parser_cast() -> Result<()> {
        let _guard = init_tracing()?;

        let dialect = GenericDialect {};

        let sql = "cast(meta.timestamp as date)";

        let expr = Parser::new(&dialect)
            .try_with_sql(sql)?
            .parse_expr()
            .inspect(|ast| debug!(?ast))?;

        assert!(matches!(
            expr,
            Expr::Cast {
                kind: CastKind::Cast,
                data_type: SqlDataType::Date,
                format: None,
                ..
            }
        ));

        Ok(())
    }
}

mod proto {

    use super::*;
    use crate::{
        Generator,
        proto::{MessageKind, Schema},
    };

    #[tokio::test]
    async fn message_descriptor_singular_to_field() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "abc";

        let proto = Bytes::from_static(
            br#"
            syntax = 'proto3';

            message Key {
                int32 id = 1;
            }

            message Value {
                double a = 1;
                float b = 2;
                int32 c = 3;
                int64 d = 4;
                uint32 e = 5;
                uint64 f = 6;
                sint32 g = 7;
                sint64 h = 8;
                fixed32 i = 9;
                fixed64 j = 10;
                sfixed32 k = 11;
                sfixed64 l = 12;
                bool m = 13;
                string n = 14;
            }
            "#,
        );

        let object_store = InMemory::new();

        let location = Path::from(format!("{topic}.proto"));
        _ = object_store
            .put(&location, PutPayload::from(proto.clone()))
            .await?;
        let schema_registry = Registry::new(object_store);

        let kv = [(
            json!({"id": 32123}),
            json!({"a": 567.65,
                    "b": 45.654,
                    "c": -6,
                    "d": -66,
                    "e": 23432,
                    "f": 34543,
                    "g": 45654,
                    "h": 67876,
                    "i": 78987,
                    "j": 89098,
                    "k": 90109,
                    "l": 12321,
                    "m": true,
                    "n": "Hello World!"}),
        )];

        let partition = 32123;

        let schema = Schema::try_from(proto)?;

        let record_batch = {
            let mut batch = Batch::builder().base_timestamp(119_731_017_000);

            for (delta, (key, value)) in kv.iter().enumerate() {
                batch = batch.record(
                    Record::builder()
                        .key(schema.encode_from_value(MessageKind::Key, key)?.into())
                        .value(schema.encode_from_value(MessageKind::Value, value)?.into())
                        .timestamp_delta(delta as i64)
                        .offset_delta(delta as i32),
                );
            }

            batch.build()
        }?;

        schema_registry.validate(topic, &record_batch).await?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.date"))
                    .value(Some(String::from("cast(meta.timestamp as date)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+------------------------------------------------------------------------------------+-------------+-------------------------------------------------------------------------------------------------------------------------------------------------+------------+",
            "| meta                                                                               | key         | value                                                                                                                                           | date       |",
            "+------------------------------------------------------------------------------------+-------------+-------------------------------------------------------------------------------------------------------------------------------------------------+------------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {id: 32123} | {a: 567.65, b: 45.654, c: -6, d: -66, e: 23432, f: 34543, g: 45654, h: 67876, i: 78987, j: 89098, k: 90109, l: 12321, m: true, n: Hello World!} | 1973-10-17 |",
            "+------------------------------------------------------------------------------------+-------------+-------------------------------------------------------------------------------------------------------------------------------------------------+------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_plain() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+",
            "| meta                                                                               | value                                                                                      |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {vendor_id: 1, trip_id: 1000371, trip_distance: 1.8, fare_amount: 15.32, store_and_fwd: 0} |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_normalized() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.normalize"))
                    .value(Some(String::from("true")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
            "| meta.partition | meta.timestamp      | meta.year | meta.month | meta.day | value.vendor_id | value.trip_id | value.trip_distance | value.fare_amount | value.store_and_fwd |",
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | 1               | 1000371       | 1.8                 | 15.32             | 0                   |",
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_normalized_with_separator() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.normalize"))
                    .value(Some(String::from("true")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.normalize.separator"))
                    .value(Some(String::from("_")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
            "| meta_partition | meta_timestamp      | meta_year | meta_month | meta_day | value_vendor_id | value_trip_id | value_trip_distance | value_fare_amount | value_store_and_fwd |",
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | 1               | 1000371       | 1.8                 | 15.32             | 0                   |",
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_normalized_partition_on_value_dot_vendor_id() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.normalize"))
                    .value(Some(String::from("true")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.partition"))
                    .value(Some(String::from("value.vendor_id")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        // deltalake 0.32's table provider returns columns in table schema
        // order. Earlier versions moved partition columns to the end, so
        // value.vendor_id used to come last here. The data is unchanged.
        let expected = vec![
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
            "| meta.partition | meta.timestamp      | meta.year | meta.month | meta.day | value.vendor_id | value.trip_id | value.trip_distance | value.fare_amount | value.store_and_fwd |",
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | 1               | 1000371       | 1.8                 | 15.32             | 0                   |",
            "+----------------+---------------------+-----------+------------+----------+-----------------+---------------+---------------------+-------------------+---------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_date_generated_field() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.date"))
                    .value(Some(String::from("cast(meta.timestamp as date)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
            "| meta                                                                               | value                                                                                      | date       |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {vendor_id: 1, trip_id: 1000371, trip_distance: 1.8, fare_amount: 15.32, store_and_fwd: 0} | 1973-10-17 |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_partition_on_date_generated_field() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.date"))
                    .value(Some(String::from("cast(meta.timestamp as date)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.partition"))
                    .value(Some(String::from("date")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
            "| meta                                                                               | value                                                                                      | date       |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {vendor_id: 1, trip_id: 1000371, trip_distance: 1.8, fare_amount: 15.32, store_and_fwd: 0} | 1973-10-17 |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_partition_on_value_vendor_id_is_an_error() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.partition"))
                    .value(Some(String::from("value.vendor_id")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        let not_found_in_schema = "Partition column value.vendor_id not found in schema";

        assert!(matches!(
            lake_house
                .store(topic, partition, offset, &record_batch, config)
                .await
                .inspect(|result| debug!(?result))
                .inspect_err(|err| debug!(?err)),
            Err(Error::DeltaTable(ref boxed)) if matches!(&**boxed, deltalake::errors::DeltaTableError::Generic(error) if error == not_found_in_schema)
        ));

        Ok(())
    }

    #[tokio::test]
    async fn taxi_partition_on_vendor_id_generated_field() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.year"))
                    .value(Some(String::from("cast(meta.year as integer)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.month"))
                    .value(Some(String::from("cast(meta.month as integer)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.day"))
                    .value(Some(String::from("cast(meta.day as integer)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.vendor_id"))
                    .value(Some(String::from("cast(value.vendor_id as integer)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.partition"))
                    .value(Some(String::from("year,month,day,vendor_id")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------+-------+-----+-----------+",
            "| meta                                                                               | value                                                                                      | year | month | day | vendor_id |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------+-------+-----+-----------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {vendor_id: 1, trip_id: 1000371, trip_distance: 1.8, fare_amount: 15.32, store_and_fwd: 0} | 1973 | 10    | 17  | 1         |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------+-------+-----+-----------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn taxi_generated_field_expression_injection_is_rejected() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "taxi";

        let schema = Schema::try_from(Bytes::from_static(include_bytes!(
            "../../../../etc/schema/taxi.proto"
        )))?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "vendor_id": 1,
              "trip_id": 1000371,
              "trip_distance": 1.8,
              "fare_amount": 15.32,
              "store_and_fwd": "N"
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let schema_registry = Registry::from_str("file://../../../etc/schema")?;

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        // "date" is a legitimate generated column. "evil" is an
        // attacker-controlled topic-config value (topic config can
        // currently be set by any connected client) that is
        // syntactically a valid `CAST(... AS INTEGER)` expression, so
        // it is not rejected by the schema-building validation, but
        // its inner expression is not a plain column reference.
        // Pre-fix, this raw string is spliced verbatim into the SQL
        // text executed by `write_with_datafusion`'s DataFusion
        // `ctx.sql()` call, so `1/0` is actually evaluated and the
        // write fails with a runtime divide-by-zero error, proving
        // the injected expression executes. Post-fix, the expression
        // grammar validator requires the CAST's inner expression to
        // be a plain (optionally dotted) column reference, so the
        // malicious entry is dropped before it ever reaches SQL
        // text, and the write proceeds using only the legitimate
        // "date" column.
        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.date"))
                    .value(Some(String::from("cast(meta.timestamp as date)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.evil"))
                    .value(Some(String::from("cast(1/0 as integer)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        // Only the legitimate "date" column is present: the
        // malicious "evil" expression was rejected outright, never
        // reached SQL execution, and never appears as a column.
        let expected = vec![
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
            "| meta                                                                               | value                                                                                      | date       |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {vendor_id: 1, trip_id: 1000371, trip_distance: 1.8, fare_amount: 15.32, store_and_fwd: 0} | 1973-10-17 |",
            "+------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------------+------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn repeated_string() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "t";

        let proto = Bytes::from_static(include_bytes!("../../../tests/repeated-string.proto"));
        let object_store = InMemory::new();

        let location = Path::from(format!("{topic}.proto"));
        _ = object_store
            .put(&location, PutPayload::from(proto.clone()))
            .await?;
        let schema_registry = Registry::new(object_store);

        let schema = Schema::try_from(proto)?;

        let value = schema.encode_from_value(
            MessageKind::Value,
            &json!({
              "id": 12321,
              "industry": ["abc", "def", "pqr"],
            }),
        )?;

        let partition = 32123;

        let record_batch = Batch::builder()
            .record(Record::builder().value(value.into()))
            .base_timestamp(119_731_017_000)
            .build()?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        schema_registry.validate(topic, &record_batch).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+------------------------------------------------------------------------------------+----------------------------------------+",
            "| meta                                                                               | value                                  |",
            "+------------------------------------------------------------------------------------+----------------------------------------+",
            "| {partition: 32123, timestamp: 1973-10-17T18:36:57, year: 1973, month: 10, day: 17} | {id: 12321, industry: [abc, def, pqr]} |",
            "+------------------------------------------------------------------------------------+----------------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    #[tokio::test]
    async fn customer_schema_migration() -> Result<()> {
        let _guard = init_tracing()?;

        let topic = "t";
        let partition = 32123;

        let (schema_registry, record_batch_001) = {
            let proto = Bytes::from_static(include_bytes!("../../../tests/migrate-001.proto"));
            let schema = Schema::try_from(proto.clone())?;

            let object_store = InMemory::new();

            let location = Path::from(format!("{topic}.proto"));
            _ = object_store.put(&location, PutPayload::from(proto)).await?;

            (
                Registry::new(object_store),
                Batch::builder()
                    .record(schema.generate()?)
                    .base_timestamp(119_731_017_000)
                    .build()?,
            )
        };

        schema_registry.validate(topic, &record_batch_001).await?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.normalize"))
                    .value(Some(String::from("true")))
                    .read_only(true),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch_001, config.clone())
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();
        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+----------------+---------------------+-----------+------------+----------+---------------------+",
            "| meta.partition | meta.timestamp      | meta.year | meta.month | meta.day | value.email_address |",
            "+----------------+---------------------+-----------+------------+----------+---------------------+",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | lorem               |",
            "+----------------+---------------------+-----------+------------+----------+---------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        let (schema_registry, record_batch_002) = {
            let proto = Bytes::from_static(include_bytes!("../../../tests/migrate-002.proto"));
            let schema = Schema::try_from(proto.clone())?;

            let object_store = InMemory::new();

            let location = Path::from(format!("{topic}.proto"));
            _ = object_store.put(&location, PutPayload::from(proto)).await?;

            (
                Registry::new(object_store),
                Batch::builder()
                    .record(schema.generate()?)
                    .base_timestamp(119_731_017_000)
                    .build()?,
            )
        };

        schema_registry.validate(topic, &record_batch_002).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let offset = 654323456;

        lake_house
            .store(topic, partition, offset, &record_batch_002, config.clone())
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();
        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+----------------+---------------------+-----------+------------+----------+---------------------+-----------------+",
            "| meta.partition | meta.timestamp      | meta.year | meta.month | meta.day | value.email_address | value.full_name |",
            "+----------------+---------------------+-----------+------------+----------+---------------------+-----------------+",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | lorem               | ipsum           |",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | lorem               |                 |",
            "+----------------+---------------------+-----------+------------+----------+---------------------+-----------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        let (schema_registry, record_batch_003) = {
            let proto = Bytes::from_static(include_bytes!("../../../tests/migrate-003.proto"));
            let schema = Schema::try_from(proto.clone())?;

            let object_store = InMemory::new();

            let location = Path::from(format!("{topic}.proto"));
            _ = object_store.put(&location, PutPayload::from(proto)).await?;

            (
                Registry::new(object_store),
                Batch::builder()
                    .record(schema.generate()?)
                    .base_timestamp(119_731_017_000)
                    .build()?,
            )
        };

        schema_registry.validate(topic, &record_batch_003).await?;

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let offset = 765434567;

        lake_house
            .store(topic, partition, offset, &record_batch_003, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();
        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+----------------+---------------------+-----------+------------+----------+---------------------+-----------------+----------------------------+------------------------+-----------------+----------------------+-------------------------+--------------------+",
            "| meta.partition | meta.timestamp      | meta.year | meta.month | meta.day | value.email_address | value.full_name | value.home.building_number | value.home.street_name | value.home.city | value.home.post_code | value.home.country_name | value.industry     |",
            "+----------------+---------------------+-----------+------------+----------+---------------------+-----------------+----------------------------+------------------------+-----------------+----------------------+-------------------------+--------------------+",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | lorem               | ipsum           | dolor                      | sit                    | amet            | consectetur          | adipiscing              | [elit, elit, elit] |",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | lorem               | ipsum           |                            |                        |                 |                      |                         |                    |",
            "| 32123          | 1973-10-17T18:36:57 | 1973      | 10         | 17       | lorem               |                 |                            |                        |                 |                      |                         |                    |",
            "+----------------+---------------------+-----------+------------+----------+---------------------+-----------------+----------------------------+------------------------+-----------------+----------------------+-------------------------+--------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }
}

mod avro {
    use super::*;
    use crate::avro::{Schema, r, schema_write};

    #[tokio::test]
    async fn record_of_primitive_data_types() -> Result<()> {
        let _guard = init_tracing()?;

        let definition = json!({
                      "type": "record",
                      "name": "Message",
                      "fields": [
                        {
                          "name": "value",
                          "type": {
                            "name": "sub",
                            "type": "record",
                            "fields": [
                              { "name": "b", "type": "boolean" },
                              { "name": "c", "type": "int" },
                              { "name": "d", "type": "long" },
                              { "name": "e", "type": "float" },
                              { "name": "f", "type": "double" },
                              { "name": "h", "type": "string" }
                            ]
                          }
                        }
                      ]
                    }
        );

        let topic = "abc";
        let partition = 32123;

        let (schema_registry, record_batch) = {
            let schema = Schema::try_from(definition.clone())?;
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            let values = [r(
                schema.value.as_ref().unwrap(),
                [
                    ("b", false.into()),
                    ("c", i32::MAX.into()),
                    ("d", i64::MAX.into()),
                    ("e", f32::MAX.into()),
                    ("f", f64::MAX.into()),
                    ("h", "pqr".into()),
                ],
            )?];

            for value in values {
                batch = batch.record(
                    Record::builder()
                        .value(schema_write(schema.value.as_ref().unwrap(), value.into())?.into()),
                )
            }

            let object_store = InMemory::new();
            {
                let location = Path::from(format!("{topic}.avsc"));
                _ = object_store
                    .put(
                        &location,
                        serde_json::to_vec(&definition)
                            .map(Bytes::from)
                            .map(PutPayload::from)?,
                    )
                    .await?;
            }

            let registry = Registry::new(object_store);

            (registry, batch.build()?)
        };

        schema_registry.validate(topic, &record_batch).await?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![
                DescribeConfigsResourceResult::default()
                    .name(String::from("tansu.lake.generate.date"))
                    .value(Some(String::from("cast(meta.timestamp as date)")))
                    .read_only(true)
                    .is_default(None)
                    .config_source(None)
                    .is_sensitive(false)
                    .synonyms(None)
                    .config_type(None)
                    .documentation(None),
            ]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-------------------------------------------------------------------------------------------------------+-----------------------------------------------------------------------------------+------------+",
            "| value                                                                                                 | meta                                                                              | date       |",
            "+-------------------------------------------------------------------------------------------------------+-----------------------------------------------------------------------------------+------------+",
            "| {b: false, c: 2147483647, d: 9223372036854775807, e: 3.4028235e38, f: 1.7976931348623157e308, h: pqr} | {partition: 32123, timestamp: 2009-02-13T23:31:30, year: 2009, month: 2, day: 13} | 2009-02-13 |",
            "+-------------------------------------------------------------------------------------------------------+-----------------------------------------------------------------------------------+------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }
}

mod json {
    use serde_json::Value;

    use super::*;

    #[tokio::test]
    async fn grade() -> Result<()> {
        let _guard = init_tracing()?;

        let definition = Bytes::from_static(include_bytes!("../../../../etc/schema/grade.json"));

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

        let topic = "abc";
        let partition = 32123;

        let (schema_registry, record_batch) = {
            let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);

            for (ref key, ref value) in kv {
                debug!(?key, ?value);

                batch = batch.record(
                    Record::builder()
                        .key(serde_json::to_vec(key).map(Bytes::from).map(Into::into)?)
                        .value(serde_json::to_vec(value).map(Bytes::from).map(Into::into)?),
                );
            }

            let object_store = InMemory::new();
            {
                let location = Path::from(format!("{topic}.json"));
                _ = object_store
                    .put(&location, PutPayload::from(definition))
                    .await?;
            }

            let registry = Registry::new(object_store);

            (registry, batch.build()?)
        };

        schema_registry.validate(topic, &record_batch).await?;

        let temp_dir = tempdir().inspect(|temporary| debug!(?temporary))?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let database = "pqr";

        let lake_house =
            Url::parse(location.as_ref())
                .map_err(Into::into)
                .and_then(|location| {
                    Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
                        .location(location)
                        .database(Some(database.into()))
                        .schema_registry(schema_registry)
                        .build()
                })?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![]));

        let offset = 543212345;

        lake_house
            .store(topic, partition, offset, &record_batch, config)
            .await
            .inspect(|result| debug!(?result))
            .inspect_err(|err| debug!(?err))?;

        let table = {
            let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
                "{location}/{database}.{topic}"
            ))?)?
            .build()?;
            table.load().await?;
            table
        };

        let ctx = SessionContext::new();

        _ = ctx.register_table("t", table.table_provider().await?)?;

        let df = ctx.sql("select * from t").await?;
        let results = df.collect().await?;

        let pretty_results = pretty_format_batches(&results)?.to_string();

        let expected = vec![
            "+-----------------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
            "| meta                                                                                    | key         | value                                                                                                         |",
            "+-----------------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 123-45-6789 | {final: 49.0, first: Aloysius, grade: D-, last: Alfalfa, test1: 40.0, test2: 90.0, test3: 100.0, test4: 83.0} |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 123-12-1234 | {final: 48.0, first: University, grade: D+, last: Alfred, test1: 41.0, test2: 97.0, test3: 96.0, test4: 97.0} |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 567-89-0123 | {final: 44.0, first: Gramma, grade: C, last: Gerty, test1: 41.0, test2: 80.0, test3: 60.0, test4: 40.0}       |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 087-65-4321 | {final: 47.0, first: Electric, grade: B-, last: Android, test1: 42.0, test2: 23.0, test3: 36.0, test4: 45.0}  |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 456-78-9012 | {final: 45.0, first: Fred, grade: A-, last: Bumpkin, test1: 43.0, test2: 78.0, test3: 88.0, test4: 77.0}      |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 234-56-7890 | {final: 46.0, first: Betty, grade: C-, last: Rubble, test1: 44.0, test2: 90.0, test3: 80.0, test4: 90.0}      |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 345-67-8901 | {final: 43.0, first: Cecil, grade: F, last: Noshow, test1: 45.0, test2: 11.0, test3: -1.0, test4: 4.0}        |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 632-79-9939 | {final: 50.0, first: Bif, grade: B+, last: Buff, test1: 46.0, test2: 20.0, test3: 30.0, test4: 40.0}          |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 223-45-6789 | {final: 83.0, first: Andrew, grade: A, last: Airpump, test1: 49.0, test2: 1.0, test3: 90.0, test4: 100.0}     |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 143-12-1234 | {final: 97.0, first: Jim, grade: A+, last: Backus, test1: 48.0, test2: 1.0, test3: 97.0, test4: 96.0}         |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 565-89-0123 | {final: 40.0, first: Art, grade: D+, last: Carnivore, test1: 44.0, test2: 1.0, test3: 80.0, test4: 60.0}      |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 087-75-4321 | {final: 45.0, first: Jim, grade: C+, last: Dandy, test1: 47.0, test2: 1.0, test3: 23.0, test4: 36.0}          |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 456-71-9012 | {final: 77.0, first: Ima, grade: B-, last: Elephant, test1: 45.0, test2: 1.0, test3: 78.0, test4: 88.0}       |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 234-56-2890 | {final: 90.0, first: Benny, grade: B-, last: Franklin, test1: 50.0, test2: 1.0, test3: 90.0, test4: 80.0}     |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 345-67-3901 | {final: 4.0, first: Boy, grade: B, last: George, test1: 40.0, test2: 1.0, test3: 11.0, test4: -1.0}           |",
            "| {day: 13, month: 2, partition: 32123, timestamp: 2009-02-13T23:31:30+00:00, year: 2009} | 632-79-9439 | {final: 40.0, first: Harvey, grade: C, last: Heffalump, test1: 30.0, test2: 1.0, test3: 20.0, test4: 30.0}    |",
            "+-----------------------------------------------------------------------------------------+-------------+---------------------------------------------------------------------------------------------------------------+",
        ];

        assert_eq!(pretty_results.trim().lines().collect::<Vec<_>>(), expected);

        Ok(())
    }

    /// Stores one batch, of the given keys and values, in a Delta lake house for a topic with
    /// the given JSON schema, and returns the table's `value` column, formatted as a table.
    ///
    /// The batch must conform to the schema: the function validates it before the store, and
    /// returns the validation error if it does not.
    async fn stored_values(
        schema: Value,
        records: &[(Option<Value>, Option<Value>)],
    ) -> Result<Vec<String>> {
        let topic = "abc";
        let database = "pqr";

        let object_store = InMemory::new();
        _ = object_store
            .put(
                &Path::from(format!("{topic}.json")),
                serde_json::to_vec(&schema)
                    .map(Bytes::from)
                    .map(PutPayload::from)?,
            )
            .await?;
        let schema_registry = Registry::new(object_store);

        let mut batch = Batch::builder().base_timestamp(1_234_567_890 * 1_000);
        for (key, value) in records {
            let mut record = Record::builder();
            if let Some(key) = key {
                record = record.key(serde_json::to_vec(key).map(Bytes::from)?.into());
            }
            if let Some(value) = value {
                record = record.value(serde_json::to_vec(value).map(Bytes::from)?.into());
            }
            batch = batch.record(record);
        }
        let batch = batch.build()?;

        schema_registry.validate(topic, &batch).await?;

        let temp_dir = tempdir()?;
        let location = format!("file://{}", temp_dir.path().to_str().unwrap());
        let lake_house = Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
            .location(Url::parse(&location)?)
            .database(Some(database.into()))
            .schema_registry(schema_registry)
            .build()?;

        let config = DescribeConfigsResult::default()
            .error_code(ErrorCode::None.into())
            .error_message(None)
            .resource_type(ConfigResource::Topic.into())
            .resource_name(topic.into())
            .configs(Some(vec![]));

        lake_house
            .store(topic, 32123, 543212345, &batch, config)
            .await?;

        let mut table =
            DeltaTableBuilder::from_url(Url::parse(&format!("{location}/{database}.{topic}"))?)?
                .build()?;
        table.load().await?;

        let ctx = SessionContext::new();
        _ = ctx.register_table("t", table.table_provider().await?)?;
        let results = ctx.sql("select value from t").await?.collect().await?;

        Ok(pretty_format_batches(&results)?
            .to_string()
            .trim()
            .lines()
            .map(String::from)
            .collect())
    }

    #[tokio::test]
    async fn list_of_lists_is_stored() -> Result<()> {
        let _guard = init_tracing()?;

        let schema = json!({
            "type": "object",
            "properties": {
                "value": {
                    "type": "object",
                    "properties": {
                        "matrix": {
                            "type": "array",
                            "items": { "type": "array", "items": { "type": "integer" } }
                        }
                    }
                }
            }
        });

        let values =
            stored_values(schema, &[(None, Some(json!({ "matrix": [[1, 2], [3]] })))]).await?;

        assert_eq!(
            values,
            [
                "+-------------------------+",
                "| value                   |",
                "+-------------------------+",
                "| {matrix: [[1, 2], [3]]} |",
                "+-------------------------+",
            ]
        );

        Ok(())
    }

    mod declared_type {
        use super::*;

        #[tokio::test]
        async fn integer_and_float_in_one_number_property_are_stored_as_floats() -> Result<()> {
            let _guard = init_tracing()?;

            let schema = json!({
                "type": "object",
                "properties": {
                    "value": {
                        "type": "object",
                        "properties": { "score": { "type": "number" } }
                    }
                }
            });

            // serde_json reads 40 as an integer and 40.5 as a float, and the schema's
            // `number` accepts both.
            let values = stored_values(
                schema,
                &[
                    (None, Some(json!({ "score": 40 }))),
                    (None, Some(json!({ "score": 40.5 }))),
                ],
            )
            .await?;

            assert_eq!(
                values,
                [
                    "+---------------+",
                    "| value         |",
                    "+---------------+",
                    "| {score: 40.0} |",
                    "| {score: 40.5} |",
                    "+---------------+",
                ]
            );

            Ok(())
        }

        #[tokio::test]
        async fn string_and_null_in_one_nullable_property_are_stored_as_strings() -> Result<()> {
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

            let values = stored_values(
                schema,
                &[
                    (None, Some(json!({ "name": "abc" }))),
                    (None, Some(json!({ "name": null }))),
                ],
            )
            .await?;

            // Arrow prints a null as an empty string.
            assert_eq!(
                values,
                [
                    "+-------------+",
                    "| value       |",
                    "+-------------+",
                    "| {name: abc} |",
                    "| {name: }    |",
                    "+-------------+",
                ]
            );

            Ok(())
        }

        #[tokio::test]
        async fn optional_property_missing_from_a_value_is_stored_as_null() -> Result<()> {
            let _guard = init_tracing()?;

            let schema = json!({
                "type": "object",
                "properties": {
                    "value": {
                        "type": "object",
                        "properties": { "name": { "type": "string" } }
                    }
                }
            });

            let values = stored_values(
                schema,
                &[
                    (None, Some(json!({ "name": "abc" }))),
                    (None, Some(json!({}))),
                ],
            )
            .await?;

            // Arrow prints a null as an empty string.
            assert_eq!(
                values,
                [
                    "+-------------+",
                    "| value       |",
                    "+-------------+",
                    "| {name: abc} |",
                    "| {name: }    |",
                    "+-------------+",
                ]
            );

            Ok(())
        }
    }

    /// A property whose schema allows values of several types is a column of JSON text.
    mod json_text {
        use super::*;

        #[tokio::test]
        async fn array_of_integer_and_string_items() -> Result<()> {
            let _guard = init_tracing()?;

            let schema = json!({
                "type": "object",
                "properties": {
                    "value": {
                        "type": "object",
                        "properties": {
                            "tags": {
                                "type": "array",
                                "items": { "type": ["integer", "string"] }
                            }
                        }
                    }
                }
            });

            let values =
                stored_values(schema, &[(None, Some(json!({ "tags": [1, "abc"] })))]).await?;

            // Each item is the JSON text of the item, so the string keeps its quotes.
            assert_eq!(
                values,
                [
                    "+--------------------+",
                    "| value              |",
                    "+--------------------+",
                    "| {tags: [1, \"abc\"]} |",
                    "+--------------------+",
                ]
            );

            Ok(())
        }

        #[tokio::test]
        async fn integer_and_string_values() -> Result<()> {
            let _guard = init_tracing()?;

            let schema = json!({
                "type": "object",
                "properties": {
                    "value": { "type": ["integer", "string"] }
                }
            });

            let values = stored_values(
                schema,
                &[(None, Some(json!(123))), (None, Some(json!("abc")))],
            )
            .await?;

            assert_eq!(
                values,
                [
                    "+-------+",
                    "| value |",
                    "+-------+",
                    "| 123   |",
                    "| \"abc\" |",
                    "+-------+",
                ]
            );

            Ok(())
        }
    }
}

mod config_aliases;
