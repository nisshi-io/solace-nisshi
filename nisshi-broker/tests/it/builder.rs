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

//! A program that embeds the broker builds it through the `Builder` with storage factories of its
//! own.

use std::{
    fmt::{self, Display, Formatter},
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use bytes::Bytes;
use nisshi_sans_io::{
    Ack, ApiKey as _, ErrorCode, ProduceRequest, ProduceResponse, record::inflated,
};
use nisshi_storage::{
    ArcDynStorage, StorageCapabilities, StorageFactory, StorageFactoryConfiguration,
};
use nisshi_storage_dynostore::MemoryEngineFactory;
use regex::Regex;
use tokio::{
    net::TcpStream,
    time::{Instant, timeout},
};

use crate::common::{
    alphanumeric_string, init_tracing,
    recording_factory::RecordingFactory,
    test_broker,
    wire::{create_topic, fetch, produce_body, round_trip, wait_until_listening},
};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

/// A storage factory whose scheme is a regular expression that does not compile.
#[derive(Debug)]
struct InvalidSchemeFactory;

impl Display for InvalidSchemeFactory {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("the test's engine with an invalid scheme")
    }
}

#[async_trait]
impl StorageFactory for InvalidSchemeFactory {
    #[expect(
        clippy::invalid_regex,
        reason = "the factory's scheme must fail to compile"
    )]
    fn scheme(&self) -> nisshi_storage::Result<Regex> {
        Regex::new("(").map_err(Into::into)
    }

    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities::default()
    }

    async fn build(
        &self,
        configuration: StorageFactoryConfiguration,
    ) -> nisshi_storage::Result<ArcDynStorage> {
        MemoryEngineFactory.build(configuration).await
    }
}

async fn produce(stream: &mut TcpStream, topic: &str, value: &'static [u8]) -> Result<()> {
    let frame = round_trip(
        stream,
        ProduceRequest::KEY,
        9,
        2,
        produce_body(topic, 0, value, i16::from(Ack::FullIsr))?,
    )
    .await?;

    let response = ProduceResponse::try_from(frame.body)?;
    let partitions = response
        .responses
        .unwrap_or_default()
        .into_iter()
        .flat_map(|topic| topic.partition_responses.unwrap_or_default())
        .collect::<Vec<_>>();

    assert_eq!(1, partitions.len());
    assert_eq!(
        ErrorCode::None,
        ErrorCode::try_from(partitions[0].error_code)?
    );

    Ok(())
}

/// Returns the values of the records that a Fetch from offset 0 of `topic` returns.
async fn fetch_values(stream: &mut TcpStream, topic: &str) -> Result<Vec<Option<Bytes>>> {
    let max_wait_ms = 500;
    let response = fetch(stream, 3, topic, 0, max_wait_ms).await?;
    let mut values = vec![];

    for partition in response
        .responses
        .unwrap_or_default()
        .into_iter()
        .flat_map(|topic| topic.partitions.unwrap_or_default())
    {
        assert_eq!(ErrorCode::None, ErrorCode::try_from(partition.error_code)?);

        for batch in partition
            .records
            .map(|frame| frame.batches)
            .unwrap_or_default()
        {
            values.extend(
                inflated::Batch::try_from(batch)?
                    .records
                    .into_iter()
                    .map(|record| record.value),
            );
        }
    }

    Ok(values)
}

#[tokio::test]
async fn a_broker_on_a_scheme_only_the_callers_factory_matches_serves_produce_and_fetch()
-> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let factory = RecordingFactory::new("embedded");
        let (builder, addr) =
            test_broker::builder(vec![Arc::new(factory.clone())], "embedded://").await?;
        let broker = builder.build().await?;

        let run = tokio::spawn(broker.run(Instant::now()));
        wait_until_listening(addr).await?;

        let mut stream = TcpStream::connect(addr).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut stream, &topic).await?;
        produce(&mut stream, &topic, b"embedded").await?;

        assert_eq!(
            vec![Some(Bytes::from_static(b"embedded"))],
            fetch_values(&mut stream, &topic).await?
        );
        assert_eq!(1, factory.engines_built());

        run.abort();

        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("timed out after {TEST_TIMEOUT:?}"))?
}

#[tokio::test]
async fn a_callers_factory_builds_the_engine_for_a_scheme_nisshi_also_matches() -> Result<()> {
    let _guard = init_tracing()?;

    let factory = RecordingFactory::new("null");
    let (builder, _) = test_broker::builder(vec![Arc::new(factory.clone())], "null://").await?;
    let _broker = builder.build().await?;

    assert_eq!(1, factory.engines_built());

    Ok(())
}

#[tokio::test]
async fn nisshis_factory_builds_the_engine_for_a_scheme_the_callers_factory_does_not_match()
-> Result<()> {
    let _guard = init_tracing()?;

    let factory = RecordingFactory::new("embedded");
    let (builder, _) = test_broker::builder(vec![Arc::new(factory.clone())], "null://").await?;
    let _broker = builder.build().await?;

    assert_eq!(0, factory.engines_built());

    Ok(())
}

#[tokio::test]
async fn the_callers_factory_added_first_builds_the_engine() -> Result<()> {
    let _guard = init_tracing()?;

    let first = RecordingFactory::new("embedded");
    let second = RecordingFactory::new("embedded");
    let (builder, _) = test_broker::builder(
        vec![Arc::new(first.clone()), Arc::new(second.clone())],
        "embedded://",
    )
    .await?;
    let _broker = builder.build().await?;

    assert_eq!((1, 0), (first.engines_built(), second.engines_built()));

    Ok(())
}

#[tokio::test]
async fn a_callers_factory_with_an_invalid_scheme_fails_the_build() -> Result<()> {
    let _guard = init_tracing()?;

    // Nisshi's null factory matches `null://` in every build, so a build that skipped the invalid
    // factory would succeed with Nisshi's factory.
    let (builder, _) =
        test_broker::builder(vec![Arc::new(InvalidSchemeFactory)], "null://").await?;
    let Err(err) = builder.build().await else {
        return Err(anyhow!(
            "the build succeeded with a factory whose scheme does not compile"
        ));
    };

    assert!(
        matches!(
            err,
            nisshi_broker::Error::Storage(nisshi_storage::Error::Regex(_))
        ),
        "{err:?}"
    );

    Ok(())
}
