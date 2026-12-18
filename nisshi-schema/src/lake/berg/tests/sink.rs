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

//! The write of a topic that sinks to the lake, which refuses a batch that would lose a property.

use bytes::Bytes;
use nisshi_sans_io::{
    describe_configs_response::DescribeConfigsResourceResult, record::Record,
    topic_config::LAKE_SINK,
};
use object_store::{ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};
use serde_json::json;

use super::*;
use crate::Unstorable;

const TOPIC: &str = "abc";

/// Replaces the topic's JSON schema in `store` with one whose value declares `properties`.
async fn put_schema(store: &InMemory, properties: &[&str]) -> Result<()> {
    _ = store
        .put(
            &Path::from(format!("{TOPIC}.json")),
            serde_json::to_vec(&json!({
                "type": "object",
                "properties": {
                    "value": {
                        "type": "object",
                        "properties": properties
                            .iter()
                            .map(|name| (name.to_string(), json!({ "type": "string" })))
                            .collect::<serde_json::Map<_, _>>()
                    }
                }
            }))
            .map(Bytes::from)
            .map(PutPayload::from)?,
        )
        .await?;
    Ok(())
}

/// Returns a topic configuration with `nisshi.lake.sink` set to `sink`.
fn lake_sink(sink: bool) -> DescribeConfigsResult {
    DescribeConfigsResult::default().configs(Some(vec![
        DescribeConfigsResourceResult::default()
            .name(LAKE_SINK.into())
            .value(Some(sink.to_string())),
    ]))
}

#[tokio::test]
async fn sink_write_refuses_a_property_that_the_schema_no_longer_declares() -> Result<()> {
    let _guard = init_tracing()?;

    let schemas = Arc::new(InMemory::new());
    put_schema(&schemas, &["id", "note"]).await?;
    let record = Batch::builder()
        .base_timestamp(1_234_567_890 * 1_000)
        .record(Record::builder().value(Some(Bytes::from(serde_json::to_vec(
            &json!({ "id": "1", "note": "keep" }),
        )?))))
        .build()?;

    Registry::new(schemas.clone())
        .with_lake(LakeHouseType::Iceberg)
        .validate_for_lake(TOPIC, &record, true)
        .await?;

    // The schema loses `note` after the batch passed validation, while the batch waits to be
    // written. The lake reads the new schema through a registry of its own.
    put_schema(&schemas, &["id"]).await?;
    let catalog: Arc<dyn Catalog> = Arc::new(memory_catalog().await?);
    let namespace = alphanumeric_string(5);
    let lake = Iceberg {
        catalog: catalog.clone(),
        namespace: namespace.clone(),
        tables: Arc::default(),
        schema_registry: Registry::new(schemas),
    };
    let namespace = NamespaceIdent::new(namespace);

    assert_matches!(
        lake.store(TOPIC, 0, 0, &record, lake_sink(true)).await,
        Err(Error::UnstorableValue { column, reason: Unstorable::Undeclared })
            if column == "value"
    );
    assert!(!catalog.namespace_exists(&namespace).await?);

    // A topic that keeps its log stores the declared properties only.
    lake.store(TOPIC, 0, 0, &record, lake_sink(false)).await?;
    assert!(
        catalog
            .load_table(&TableIdent::new(namespace, TOPIC.to_owned()))
            .await?
            .metadata()
            .current_snapshot()
            .is_some()
    );

    Ok(())
}
