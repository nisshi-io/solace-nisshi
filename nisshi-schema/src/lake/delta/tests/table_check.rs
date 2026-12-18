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

//! The check that a batch's columns have the types of the table's, generated columns included,
//! and what a mismatch leaves behind.

use std::{assert_matches, path::Path as FilePath};

use super::*;

const TOPIC: &str = "abc";
const DATABASE: &str = "pqr";

/// Returns a Delta lake under `location` for a topic whose value has `value_schema`.
async fn lake_with(location: &FilePath, value_schema: serde_json::Value) -> Result<Delta> {
    let object_store = InMemory::new();
    _ = object_store
        .put(
            &Path::from(format!("{TOPIC}.json")),
            serde_json::to_vec(&json!({
                "type": "object",
                "properties": { "value": value_schema }
            }))
            .map(Bytes::from)
            .map(PutPayload::from)?,
        )
        .await?;

    Delta::try_from(
        Builder::<PhantomData<Url>, PhantomData<Registry>>::default()
            .location(Url::parse(&format!("file://{}", location.display()))?)
            .database(Some(DATABASE.into()))
            .schema_registry(Registry::new(object_store)),
    )
}

/// Returns a topic configuration that generates each column of `generated` from its expression.
fn generating(generated: &[(&str, &str)]) -> DescribeConfigsResult {
    DescribeConfigsResult::default()
        .error_code(ErrorCode::None.into())
        .resource_type(ConfigResource::Topic.into())
        .resource_name(TOPIC.into())
        .configs(Some(
            generated
                .iter()
                .map(|(name, expression)| {
                    DescribeConfigsResourceResult::default()
                        .name(format!("nisshi.lake.generate.{name}"))
                        .value(Some((*expression).into()))
                })
                .collect(),
        ))
}

/// Stores a batch of one record with `value` at `offset`.
async fn store(
    lake: &Delta,
    offset: i64,
    value: serde_json::Value,
    config: DescribeConfigsResult,
) -> Result<()> {
    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(Record::builder().value(serde_json::to_vec(&value).map(Bytes::from)?.into()))
        .build()?;

    lake.store(TOPIC, 0, offset, &batch, config).await
}

/// Returns the number of rows in the topic's table.
async fn rows(location: &FilePath) -> Result<usize> {
    let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
        "file://{}/{DATABASE}.{TOPIC}",
        location.display()
    ))?)?
    .build()?;
    table.load().await?;

    let ctx = SessionContext::new();
    _ = ctx.register_table("t", table.table_provider().await?)?;
    Ok(ctx
        .sql("select * from t")
        .await?
        .collect()
        .await?
        .iter()
        .map(RecordBatch::num_rows)
        .sum())
}

/// Returns a topic configuration that generates `day` as the date of the record's timestamp.
fn day_from_timestamp() -> DescribeConfigsResult {
    generating(&[("day", "cast(meta.timestamp as date)")])
}

fn score(score_type: &str) -> serde_json::Value {
    json!({ "type": "object", "properties": { "score": { "type": score_type } } })
}

#[tokio::test]
async fn changed_type_of_a_generated_column_is_a_mismatch() -> Result<()> {
    let _guard = init_tracing()?;

    let location = tempdir()?;

    let lake = lake_with(location.path(), score("integer")).await?;
    store(&lake, 0, json!({ "score": 40 }), day_from_timestamp()).await?;

    let stored = store(
        &lake,
        1,
        json!({ "score": 41 }),
        generating(&[("day", "cast(meta.day as int)")]),
    )
    .await;

    assert_matches!(
        stored,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "day" && table == "date" && batch == "integer"
    );
    assert_eq!(1, rows(location.path()).await?);

    Ok(())
}

#[tokio::test]
async fn table_replaced_after_a_mismatch_takes_the_next_batch() -> Result<()> {
    let _guard = init_tracing()?;

    let location = tempdir()?;

    store(
        &lake_with(location.path(), score("integer")).await?,
        0,
        json!({ "score": 40 }),
        generating(&[]),
    )
    .await?;

    let lake = lake_with(location.path(), score("number")).await?;
    assert_matches!(
        store(&lake, 1, json!({ "score": 40.5 }), generating(&[])).await,
        Err(Error::ColumnTypeMismatch { .. })
    );

    // An operator replaces the table, and the same lake stores the next batch in the new one.
    std::fs::remove_dir_all(location.path().join(format!("{DATABASE}.{TOPIC}")))?;
    store(&lake, 2, json!({ "score": 40.5 }), generating(&[])).await?;

    assert_eq!(1, rows(location.path()).await?);

    Ok(())
}

#[tokio::test]
async fn table_replaced_under_a_cached_table_is_a_mismatch_with_generated_columns() -> Result<()> {
    let _guard = init_tracing()?;

    let location = tempdir()?;

    let lake = lake_with(location.path(), score("integer")).await?;
    store(&lake, 0, json!({ "score": 40 }), day_from_timestamp()).await?;

    // An operator replaces the table with one whose `score` is a double, while `lake` still
    // holds the table that it created.
    std::fs::remove_dir_all(location.path().join(format!("{DATABASE}.{TOPIC}")))?;
    store(
        &lake_with(location.path(), score("number")).await?,
        0,
        json!({ "score": 40.5 }),
        day_from_timestamp(),
    )
    .await?;

    assert_matches!(
        store(&lake, 1, json!({ "score": 41 }), day_from_timestamp()).await,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "value.score" && table == "double" && batch == "long"
    );
    assert_eq!(1, rows(location.path()).await?);

    Ok(())
}

#[tokio::test]
async fn table_replaced_under_a_cached_table_is_a_mismatch() -> Result<()> {
    let _guard = init_tracing()?;

    let location = tempdir()?;

    let lake = lake_with(location.path(), score("integer")).await?;
    store(&lake, 0, json!({ "score": 40 }), generating(&[])).await?;

    // An operator replaces the table with one whose `score` is a double, while `lake` still
    // holds the table that it created. The new table's versions start again from 0.
    std::fs::remove_dir_all(location.path().join(format!("{DATABASE}.{TOPIC}")))?;
    store(
        &lake_with(location.path(), score("number")).await?,
        0,
        json!({ "score": 40.5 }),
        generating(&[]),
    )
    .await?;

    assert_matches!(
        store(&lake, 1, json!({ "score": 41 }), generating(&[])).await,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "value.score" && table == "double" && batch == "long"
    );
    assert_eq!(1, rows(location.path()).await?);

    Ok(())
}

/// The replacement's log goes past the cached table's version, so reading only the commits after
/// that version would apply the replacement's later commits to the cached table.
#[tokio::test]
async fn table_replaced_with_more_commits_than_the_cached_table_is_a_mismatch() -> Result<()> {
    let _guard = init_tracing()?;

    let location = tempdir()?;

    let lake = lake_with(location.path(), score("integer")).await?;
    store(&lake, 0, json!({ "score": 40 }), generating(&[])).await?;

    std::fs::remove_dir_all(location.path().join(format!("{DATABASE}.{TOPIC}")))?;
    let replacement = lake_with(location.path(), score("number")).await?;
    for (offset, score) in [(0, 40.5), (1, 41.5), (2, 42.5)] {
        store(
            &replacement,
            offset,
            json!({ "score": score }),
            generating(&[]),
        )
        .await?;
    }

    assert_matches!(
        store(&lake, 1, json!({ "score": 41 }), generating(&[])).await,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "value.score" && table == "double" && batch == "long"
    );
    assert_eq!(3, rows(location.path()).await?);

    Ok(())
}

#[tokio::test]
async fn schema_changed_by_another_writer_is_a_mismatch_at_the_next_store() -> Result<()> {
    use arrow::{
        array::{Array as _, ArrayRef, Float64Array, StructArray},
        datatypes::DataType,
    };
    use deltalake::operations::write::SchemaMode;

    let _guard = init_tracing()?;

    let location = tempdir()?;
    let lake = lake_with(location.path(), score("integer")).await?;
    store(&lake, 0, json!({ "score": 40 }), generating(&[])).await?;

    // Another writer overwrites the table and its schema with one whose `score` is a double.
    // The overwrite is a later version of the same table, so `lake` still holds the version
    // that it created.
    let mut table = DeltaTableBuilder::from_url(Url::parse(&format!(
        "file://{}/{DATABASE}.{TOPIC}",
        location.path().display()
    ))?)?
    .build()?;
    table.load().await?;
    let value = StructArray::from(vec![(
        Arc::new(Field::new("score", DataType::Float64, true)),
        Arc::new(Float64Array::from(vec![40.5])) as ArrayRef,
    )]);
    let overwrite = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![Field::new(
            "value",
            value.data_type().clone(),
            true,
        )])),
        vec![Arc::new(value)],
    )?;
    _ = table
        .write([overwrite])
        .with_save_mode(SaveMode::Overwrite)
        .with_schema_mode(SchemaMode::Overwrite)
        .await?;

    // The cached table reads the overwrite's commit before the check.
    assert_matches!(
        store(&lake, 1, json!({ "score": 41 }), generating(&[])).await,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "value.score" && table == "double" && batch == "long"
    );
    assert_eq!(1, rows(location.path()).await?);

    Ok(())
}

/// An earlier version of the broker stored `meta.timestamp` as a string. A JSON Schema topic's
/// batch now holds a timestamp there, so the table refuses it.
#[tokio::test]
async fn table_with_a_string_timestamp_refuses_a_batch() -> Result<()> {
    use arrow::datatypes::{DataType, Fields};

    let _guard = init_tracing()?;

    let location = tempdir()?;
    let lake = lake_with(location.path(), score("integer")).await?;

    let legacy = ArrowSchema::new(vec![
        Field::new(
            "meta",
            DataType::Struct(Fields::from(vec![
                Field::new("day", DataType::Int64, true),
                Field::new("month", DataType::Int64, true),
                Field::new("partition", DataType::Int64, true),
                Field::new("timestamp", DataType::Utf8, true),
                Field::new("year", DataType::Int64, true),
            ])),
            true,
        ),
        Field::new(
            "value",
            DataType::Struct(Fields::from(vec![Field::new(
                "score",
                DataType::Int64,
                true,
            )])),
            true,
        ),
    ]);
    _ = lake
        .create_initialized_table(TOPIC, &legacy, Config::from(generating(&[])))
        .await?;

    assert_matches!(
        store(&lake, 0, json!({ "score": 40 }), generating(&[])).await,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "meta.timestamp" && table == "string" && batch == "timestamp"
    );
    assert_eq!(0, rows(location.path()).await?);

    Ok(())
}
