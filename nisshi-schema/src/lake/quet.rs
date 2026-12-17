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

use std::{env, marker::PhantomData, sync::Arc};

use async_trait::async_trait;
use bytes::Bytes;
use nisshi_sans_io::{describe_configs_response::DescribeConfigsResult, record::inflated::Batch};
use object_store::{
    DynObjectStore, PutMode, PutOptions, PutPayload,
    aws::{AmazonS3Builder, S3ConditionalPut},
    local::LocalFileSystem,
    path::Path,
};
use parquet::arrow::AsyncArrowWriter;
use tracing::debug;
use url::Url;

use crate::{
    Error, Registry, Result,
    lake::{LakeHouse, LakeHouseType},
};

use super::{House, is_sink};

#[derive(Clone, Debug, Default)]
pub struct Builder<L = PhantomData<Url>, R = PhantomData<Registry>> {
    location: L,
    schema_registry: R,
}

impl<L> Builder<L> {
    pub fn location(self, location: Url) -> Builder<Url> {
        Builder {
            location,
            schema_registry: self.schema_registry,
        }
    }

    pub fn schema_registry(self, schema_registry: Registry) -> Builder<L, Registry> {
        Builder {
            location: self.location,
            schema_registry,
        }
    }
}

impl Builder<Url, Registry> {
    pub fn build(self) -> Result<House> {
        Parquet::try_from(self).map(House::Parquet)
    }
}

#[derive(Clone, Debug)]
pub struct Parquet {
    object_store: Arc<DynObjectStore>,
    schema_registry: Registry,
}

#[async_trait]
impl LakeHouse for Parquet {
    async fn store(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        inflated: &Batch,
        config: DescribeConfigsResult,
    ) -> Result<()> {
        let record_batch = self
            .schema_registry
            .as_arrow_for_lake(
                topic,
                partition,
                inflated,
                LakeHouseType::Parquet,
                is_sink(&config),
            )
            .await?;

        let payload = {
            let mut buffer = Vec::new();
            let mut writer = AsyncArrowWriter::try_new(&mut buffer, record_batch.schema(), None)?;
            writer.write(&record_batch).await?;
            _ = writer.close().await?;
            PutPayload::from(Bytes::from(buffer))
        };

        let location = Path::from(format!("{topic}/{partition:0>10}/{offset:0>20}.parquet"));

        self.object_store
            .put_opts(
                &location,
                payload,
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .inspect(|put_result| debug!(?put_result))
            .and(Ok(()))
            .map_err(Into::into)
    }

    async fn maintain(&self) -> Result<()> {
        Ok(())
    }

    async fn lake_type(&self) -> Result<LakeHouseType> {
        Ok(LakeHouseType::Parquet)
    }
}

impl TryFrom<Builder<Url, Registry>> for Parquet {
    type Error = Error;

    fn try_from(value: Builder<Url, Registry>) -> Result<Self, Self::Error> {
        match value.location.scheme() {
            "s3" => {
                let bucket_name = value.location.host_str().unwrap_or("lake");

                AmazonS3Builder::from_env()
                    .with_bucket_name(bucket_name)
                    .with_conditional_put(S3ConditionalPut::ETagMatch)
                    .build()
                    .map(Arc::new)
                    .map(|object_store| Self {
                        object_store,
                        schema_registry: value.schema_registry,
                    })
                    .map_err(Into::into)
            }

            "file" => {
                let mut path = env::current_dir().inspect(|current_dir| debug!(?current_dir))?;

                if let Some(domain) = value.location.domain() {
                    path.push(domain);
                }

                if let Some(relative) = value.location.path().strip_prefix("/") {
                    path.push(relative);
                } else {
                    path.push(value.location.path());
                }

                debug!(?path);

                LocalFileSystem::new_with_prefix(path)
                    .map(Arc::new)
                    .map(|object_store| Self {
                        object_store,
                        schema_registry: value.schema_registry,
                    })
                    .map_err(Into::into)
            }

            _unsupported => Err(Error::UnsupportedLakeHouseUrl(crate::redact_url(
                &value.location,
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::assert_matches;

    use futures::TryStreamExt as _;
    use nisshi_sans_io::{
        describe_configs_response::DescribeConfigsResourceResult, record::Record,
        topic_config::LAKE_SINK,
    };
    use object_store::{ObjectStore as _, ObjectStoreExt as _, memory::InMemory};
    use serde_json::json;

    use super::*;
    use crate::Unstorable;

    const TOPIC: &str = "abc";

    /// Returns a store that holds the topic's JSON schema, whose value declares `properties`.
    async fn schema_store(properties: &[&str]) -> Result<Arc<InMemory>> {
        let store = Arc::new(InMemory::new());
        put_schema(&store, properties).await?;
        Ok(store)
    }

    /// Replaces the topic's JSON schema in `store` with one whose value declares `properties`.
    async fn put_schema(store: &InMemory, properties: &[&str]) -> Result<()> {
        let schema = json!({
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
        });

        store
            .put(
                &Path::from(format!("{TOPIC}.json")),
                PutPayload::from(Bytes::from(serde_json::to_vec(&schema)?)),
            )
            .await
            .and(Ok(()))
            .map_err(Into::into)
    }

    /// Returns a topic configuration with `nisshi.lake.sink` set to `sink`.
    fn lake_sink(sink: bool) -> DescribeConfigsResult {
        DescribeConfigsResult::default().configs(Some(vec![
            DescribeConfigsResourceResult::default()
                .name(LAKE_SINK.into())
                .value(Some(sink.to_string())),
        ]))
    }

    /// Returns a batch of one record whose value is `value`.
    fn batch(value: serde_json::Value) -> Result<Batch> {
        Batch::builder()
            .base_timestamp(1_234_567_890 * 1_000)
            .record(Record::builder().value(Some(Bytes::from(serde_json::to_vec(&value)?))))
            .build()
            .map_err(Into::into)
    }

    /// Returns whether the lake's store holds a Parquet file.
    async fn holds_a_file(lake: &InMemory) -> Result<bool> {
        lake.list(None)
            .try_next()
            .await
            .map(|file| file.is_some())
            .map_err(Into::into)
    }

    #[tokio::test]
    async fn sink_write_refuses_a_property_that_the_schema_no_longer_declares() -> Result<()> {
        let schemas = schema_store(&["id", "note"]).await?;
        let record = batch(json!({ "id": "1", "note": "keep" }))?;

        Registry::new(schemas.clone())
            .with_lake(LakeHouseType::Parquet)
            .validate_for_lake(TOPIC, &record, true)
            .await?;

        // The schema loses `note` after the batch passed validation, while the batch waits to be
        // written. The lake reads the new schema through a registry of its own.
        put_schema(&schemas, &["id"]).await?;
        let files = Arc::new(InMemory::new());
        let lake = Parquet {
            object_store: files.clone(),
            schema_registry: Registry::new(schemas),
        };

        assert_matches!(
            lake.store(TOPIC, 0, 0, &record, lake_sink(true)).await,
            Err(Error::UnstorableValue { column, reason: Unstorable::Undeclared })
                if column == "value"
        );
        assert!(!holds_a_file(&files).await?);

        // A topic that keeps its log stores the declared properties only.
        lake.store(TOPIC, 0, 0, &record, lake_sink(false)).await?;
        assert!(holds_a_file(&files).await?);

        Ok(())
    }
}
