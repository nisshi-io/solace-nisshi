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

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use bytes::Bytes;
use serde_json::json;
use tokio::time::sleep;

use crate::{Actor, BarrierWait, Run};

/// A record that a `produce` step sends.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProducedRecord {
    pub key: Bytes,
    pub value: Bytes,
    pub headers: Vec<(String, Bytes)>,
}

/// Creates topics and sends records for the producers of a scenario.
#[async_trait]
pub trait Producer: Send + Sync {
    /// Creates the topic `topic` with `partitions` partitions.
    async fn create_topic(&self, topic: &str, partitions: i32) -> Result<()>;

    /// Sends `records` to partition `partition` of `topic` as one batch, and returns the offset
    /// of each record.
    async fn produce(
        &self,
        topic: &str,
        partition: i32,
        records: Vec<ProducedRecord>,
    ) -> Result<Vec<i64>>;
}

/// Runs the steps of the producer `actor`: `topic`, `produce`, `barrier` and `sleep`.
///
/// Each record has the key, value and header that the Java driver gives it, so that a record
/// reads the same in either driver's events. A `produce` step with a transaction outcome fails,
/// because [`Producer`] sends no transactions.
pub(crate) async fn run(run: Arc<Run>, actor: Actor, producer: Arc<dyn Producer>) -> Result<()> {
    let mut produced = BTreeMap::<String, u32>::new();

    for step in &actor.steps {
        let argument = |index: usize| {
            step.get(index)
                .map(String::as_str)
                .ok_or_else(|| anyhow!("{step:?} needs argument {index}"))
        };

        match argument(0)? {
            "topic" => {
                producer
                    .create_topic(&run.topic(argument(1)?), argument(2)?.parse()?)
                    .await?;
            }
            "produce" => {
                if let Some(outcome) = step.get(4) {
                    bail!(
                        "{}: this producer sends no transaction: {outcome}",
                        actor.name
                    );
                }
                let name = argument(1)?;
                let partition: i32 = argument(2)?.parse()?;
                let count: u32 = argument(3)?.parse()?;
                let sent = produced.entry(format!("{name}-{partition}")).or_default();

                let records = (*sent..*sent + count)
                    .map(|n| ProducedRecord {
                        key: Bytes::from(format!("k-{partition}-{n}")),
                        value: Bytes::from(format!("v-{name}-{partition}-{n}")),
                        headers: vec![("n".to_owned(), Bytes::from(n.to_string()))],
                    })
                    .collect();
                *sent += count;

                for offset in producer
                    .produce(&run.topic(name), partition, records)
                    .await?
                {
                    run.emit(
                        &actor.name,
                        "produced",
                        json!({
                            "partition": format!("{name}-{partition}"),
                            "offset": offset,
                            "transaction": null,
                        }),
                    );
                }
            }
            "barrier" => {
                let wait = BarrierWait::start(&run, &actor.name, argument(1)?)?;
                while let Some(seen) = wait.pending()? {
                    wait.changed(seen).await;
                }
            }
            "sleep" => sleep(Duration::from_millis(argument(1)?.parse()?)).await,
            unknown => bail!("unknown producer step {unknown} in {step:?}"),
        }
    }
    Ok(())
}
