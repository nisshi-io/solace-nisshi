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

//! Tests that store topics in a Delta lake house in a temporary directory.

use datafusion::prelude::SessionContext;
use deltalake::DeltaTableBuilder;
use nisshi_sans_io::{ConfigResource, ErrorCode, describe_configs_response::DescribeConfigsResult};
use nisshi_schema::{
    Result,
    lake::{House, LakeHouse as _},
};
use tempfile::tempdir;
use url::Url;

use crate::common::{ProducedVersion, json_schema::Stored};

pub mod common;

const DATABASE: &str = "pqr";
const PARTITION: i32 = 32123;
const FIRST_OFFSET: i64 = 543_212_345;

/// Stores the batches of each version in order in a new Delta table for the topic, through a lake
/// house for each version, and returns what the table holds.
async fn store_and_select(topic: &str, versions: Vec<ProducedVersion>) -> Result<Stored> {
    let directory = tempdir()?;
    let location = Url::parse(&format!("file://{}", directory.path().display()))?;

    let mut offset = FIRST_OFFSET;
    for version in versions {
        let lake_house = House::delta()
            .location(location.clone())
            .database(Some(DATABASE.into()))
            .schema_registry(version.registry)
            .build()?;

        for batch in &version.batches {
            lake_house
                .store(topic, PARTITION, offset, batch, empty_config(topic))
                .await?;
            offset += i64::try_from(batch.records.len())?;
        }
    }

    let table_url = Url::parse(&format!("{location}/{DATABASE}.{topic}"))?;
    let mut table = DeltaTableBuilder::from_url(table_url)?.build()?;
    table.load().await?;

    let value_type = table
        .snapshot()?
        .snapshot()
        .arrow_schema()
        .field_with_name("value")?
        .data_type()
        .to_owned();

    let ctx = SessionContext::new();
    _ = ctx.register_table("t", table.table_provider().await?)?;
    let rows = ctx
        .sql(common::json_schema::SELECT_VALUES)
        .await?
        .collect()
        .await?;

    Ok(Stored { value_type, rows })
}

fn empty_config(topic: &str) -> DescribeConfigsResult {
    DescribeConfigsResult::default()
        .error_code(ErrorCode::None.into())
        .error_message(None)
        .resource_type(ConfigResource::Topic.into())
        .resource_name(topic.into())
        .configs(Some(vec![]))
}

mod json_schema {
    use super::*;

    crate::json_schema_cases!(store_and_select);
}
