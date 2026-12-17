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

//! The check that a batch's columns have the names, order and types of the table's, and what a
//! mismatch leaves behind.

use super::*;

/// Returns an in-memory catalog that the lakes of one test share, as the restarts of a broker
/// with a new schema share the catalog.
async fn memory_catalog() -> Result<Arc<dyn Catalog>> {
    MemoryCatalogBuilder::default()
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                String::from("memory://warehouse"),
            )]),
        )
        .await
        .map(|catalog| Arc::new(catalog) as Arc<dyn Catalog>)
        .map_err(Into::into)
}

/// Returns a lake in `catalog` for a topic whose value has `value_schema`.
async fn lake_with(
    catalog: Arc<dyn Catalog>,
    namespace: &str,
    topic: &str,
    value_schema: serde_json::Value,
) -> Result<Iceberg> {
    use object_store::{ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};

    let object_store = InMemory::new();
    _ = object_store
        .put(
            &Path::from(format!("{topic}.json")),
            serde_json::to_vec(&serde_json::json!({
                "type": "object",
                "properties": { "value": value_schema }
            }))
            .map(bytes::Bytes::from)
            .map(PutPayload::from)?,
        )
        .await?;

    Ok(Iceberg {
        catalog,
        namespace: namespace.to_owned(),
        tables: Arc::default(),
        schema_registry: Registry::new(object_store),
    })
}

/// Stores a batch of one record with `value` in the lake, at `offset`.
async fn store_value(
    lake: &Iceberg,
    topic: &str,
    offset: i64,
    value: serde_json::Value,
) -> Result<()> {
    let batch = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(
            nisshi_sans_io::record::Record::builder()
                .value(serde_json::to_vec(&value).map(bytes::Bytes::from)?.into()),
        )
        .build()?;

    lake.store(topic, 0, offset, &batch, DescribeConfigsResult::default())
        .await
}

/// Returns the id of the current snapshot of the topic's table.
async fn current_snapshot(
    catalog: &dyn Catalog,
    namespace: &str,
    topic: &str,
) -> Result<Option<i64>> {
    catalog
        .load_table(&TableIdent::new(
            NamespaceIdent::new(namespace.to_owned()),
            topic.to_owned(),
        ))
        .await
        .map(|table| table.metadata().current_snapshot_id())
        .map_err(Into::into)
}

/// Stores a value of `first` and then one of `second` in the topic's table, and returns the
/// result of the second store, with whether it left the table's snapshot as the first store
/// made it.
async fn store_two_versions(
    first: (serde_json::Value, serde_json::Value),
    second: (serde_json::Value, serde_json::Value),
) -> Result<(Result<()>, bool)> {
    let catalog = memory_catalog().await?;
    let namespace = alphanumeric_string(5);
    let topic = alphanumeric_string(5);

    let (schema, value) = first;
    store_value(
        &lake_with(catalog.clone(), &namespace, &topic, schema).await?,
        &topic,
        0,
        value,
    )
    .await?;
    let snapshot = current_snapshot(catalog.as_ref(), &namespace, &topic).await?;

    let (schema, value) = second;
    let stored = store_value(
        &lake_with(catalog.clone(), &namespace, &topic, schema).await?,
        &topic,
        1,
        value,
    )
    .await;

    Ok((
        stored,
        snapshot == current_snapshot(catalog.as_ref(), &namespace, &topic).await?,
    ))
}

fn strings(names: &[&str]) -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "properties": names
            .iter()
            .map(|name| (name.to_string(), serde_json::json!({ "type": "string" })))
            .collect::<serde_json::Map<_, _>>()
    })
}

#[tokio::test]
async fn renamed_field_is_refused_and_leaves_the_table_unchanged() -> Result<()> {
    let _guard = init_tracing()?;

    let (stored, unchanged) = store_two_versions(
        (strings(&["city"]), serde_json::json!({ "city": "Ottawa" })),
        (
            strings(&["country"]),
            serde_json::json!({ "country": "Canada" }),
        ),
    )
    .await?;

    assert_matches!(
        stored,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "value.country"
                && table == "city: string"
                && batch == "country: string"
    );
    assert!(unchanged);

    Ok(())
}

#[tokio::test]
async fn field_at_another_position_is_refused() -> Result<()> {
    let _guard = init_tracing()?;

    // The schema orders properties by name, so `a` takes the position that `b` had.
    let (stored, unchanged) = store_two_versions(
        (
            strings(&["b", "c"]),
            serde_json::json!({ "b": "1", "c": "2" }),
        ),
        (
            strings(&["a", "b"]),
            serde_json::json!({ "a": "10", "b": "20" }),
        ),
    )
    .await?;

    assert_matches!(
        stored,
        Err(Error::ColumnTypeMismatch { column, .. }) if column == "value.a"
    );
    assert!(unchanged);

    Ok(())
}

#[tokio::test]
async fn renamed_nested_field_is_refused() -> Result<()> {
    let _guard = init_tracing()?;

    let address = |names: &[&str]| {
        serde_json::json!({
            "type": "object",
            "properties": { "address": strings(names) }
        })
    };

    let (stored, unchanged) = store_two_versions(
        (
            address(&["city"]),
            serde_json::json!({ "address": { "city": "Ottawa" } }),
        ),
        (
            address(&["town"]),
            serde_json::json!({ "address": { "town": "Perth" } }),
        ),
    )
    .await?;

    assert_matches!(
        stored,
        Err(Error::ColumnTypeMismatch { column, .. }) if column == "value.address.town"
    );
    assert!(unchanged);

    Ok(())
}

#[tokio::test]
async fn batch_of_the_same_fields_is_stored() -> Result<()> {
    let _guard = init_tracing()?;

    let (stored, unchanged) = store_two_versions(
        (strings(&["city"]), serde_json::json!({ "city": "Ottawa" })),
        (strings(&["city"]), serde_json::json!({ "city": "Perth" })),
    )
    .await?;

    stored?;
    assert!(!unchanged);

    Ok(())
}

#[tokio::test]
async fn table_replaced_after_a_mismatch_takes_the_next_batch() -> Result<()> {
    let _guard = init_tracing()?;

    let catalog = memory_catalog().await?;
    let namespace = alphanumeric_string(5);
    let topic = alphanumeric_string(5);

    store_value(
        &lake_with(catalog.clone(), &namespace, &topic, strings(&["city"])).await?,
        &topic,
        0,
        serde_json::json!({ "city": "Ottawa" }),
    )
    .await?;

    let lake = lake_with(catalog.clone(), &namespace, &topic, strings(&["country"])).await?;
    assert_matches!(
        store_value(&lake, &topic, 1, serde_json::json!({ "country": "Canada" })).await,
        Err(Error::ColumnTypeMismatch { .. })
    );

    // An operator replaces the table, and the same lake stores the next batch in the new one.
    catalog
        .drop_table(&TableIdent::new(
            NamespaceIdent::new(namespace.clone()),
            topic.clone(),
        ))
        .await?;
    store_value(&lake, &topic, 2, serde_json::json!({ "country": "Canada" })).await
}

/// An earlier version of the broker stored `meta.timestamp` as a string. A JSON Schema
/// topic's batch now holds a timestamp there, so the table refuses it.
#[tokio::test]
async fn table_with_a_string_timestamp_refuses_a_batch() -> Result<()> {
    let _guard = init_tracing()?;

    let catalog = memory_catalog().await?;
    let namespace = alphanumeric_string(5);
    let topic = alphanumeric_string(5);

    let lake = lake_with(
        catalog.clone(),
        &namespace,
        &topic,
        serde_json::json!({
            "type": "object",
            "properties": { "score": { "type": "integer" } }
        }),
    )
    .await?;

    let long = || Type::Primitive(PrimitiveType::Long);
    let legacy = Schema::builder()
        .with_fields(vec![
            NestedField::optional(
                1,
                "meta",
                Type::Struct(StructType::new(vec![
                    NestedField::optional(3, "day", long()).into(),
                    NestedField::optional(4, "month", long()).into(),
                    NestedField::optional(5, "partition", long()).into(),
                    NestedField::optional(6, "timestamp", Type::Primitive(PrimitiveType::String))
                        .into(),
                    NestedField::optional(7, "year", long()).into(),
                ])),
            )
            .into(),
            NestedField::optional(
                2,
                "value",
                Type::Struct(StructType::new(vec![
                    NestedField::optional(8, "score", long()).into(),
                ])),
            )
            .into(),
        ])
        .build()?;
    _ = lake.load_or_create_table(&topic, legacy).await?;

    assert_matches!(
        store_value(&lake, &topic, 0, serde_json::json!({ "score": 40 })).await,
        Err(Error::ColumnTypeMismatch { column, table, batch })
            if column == "meta.timestamp" && table == "string" && batch == "timestamptz"
    );
    assert_eq!(
        None,
        current_snapshot(catalog.as_ref(), &namespace, &topic).await?
    );

    Ok(())
}
