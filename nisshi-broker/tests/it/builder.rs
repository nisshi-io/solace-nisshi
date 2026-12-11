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

//! A program that embeds the broker builds it through the `Builder`, with storage factories of its
//! own and with settings that the built broker uses.

use std::{
    fmt::{self, Display, Formatter},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use bytes::Bytes;
use nisshi_broker::{
    NODE_ID,
    broker::{Broker, builtin_storage_factories},
    coordinator::group::administrator::GroupCoordinatorConfig,
};
use nisshi_sans_io::{
    Ack, ApiKey as _, ErrorCode, JoinGroupRequest, JoinGroupResponse, ProduceRequest,
    ProduceResponse, join_group_request::JoinGroupRequestProtocol, record::inflated,
};
use nisshi_storage::{
    ArcDynStorage, ArcDynStorageFactory, DEFAULT_NUM_PARTITIONS, StorageCapabilities,
    StorageFactory, StorageFactoryConfiguration, TopicCreationConfig,
};
use nisshi_storage_dynostore::MemoryEngineFactory;
use regex::Regex;
use tokio::{
    net::TcpStream,
    time::{Instant, timeout},
};
use url::Url;
use uuid::Uuid;

use crate::common::{
    alphanumeric_string, init_tracing,
    recording_factory::RecordingFactory,
    test_broker,
    wire::{
        create_topic, fetch, free_port, produce_body, request_metadata,
        request_metadata_creating_topic, round_trip, wait_until_listening,
    },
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
async fn a_scheme_that_no_given_factory_matches_fails_the_build() -> Result<()> {
    let _guard = init_tracing()?;

    // Nisshi's null engine matches `null://`, so a build that added Nisshi's engines to the list
    // would succeed with it.
    let factory = RecordingFactory::new("embedded");
    let (builder, _) = test_broker::builder(vec![Arc::new(factory.clone())], "null://").await?;
    let Err(err) = builder.build().await else {
        return Err(anyhow!(
            "the build succeeded with a scheme that no given factory matches"
        ));
    };

    assert!(
        matches!(
            err,
            nisshi_broker::Error::Storage(nisshi_storage::Error::NoEngineForScheme { .. })
        ),
        "{err:?}"
    );
    assert_eq!(0, factory.engines_built());

    Ok(())
}

#[tokio::test]
async fn a_builder_without_a_factory_list_builds_with_nisshis_engines() -> Result<()> {
    let _guard = init_tracing()?;

    let addr = SocketAddr::from(([127, 0, 0, 1], free_port().await?));
    let listener = Url::parse(&format!("tcp://{addr}"))?;

    let _broker = Broker::builder()
        .node_id(NODE_ID)
        .cluster_id(format!("builder-{}", Uuid::now_v7()))
        .incarnation_id(Uuid::now_v7())
        .advertised_listener(listener.clone())
        .storage(Url::parse("null://")?)
        .listener(listener)
        .silent(true)
        .build()
        .await?;

    Ok(())
}

#[tokio::test]
async fn a_factory_listed_ahead_of_nisshis_builds_the_engine_for_a_scheme_both_match() -> Result<()>
{
    let _guard = init_tracing()?;

    let factory = RecordingFactory::new("null");
    let factories = [
        vec![Arc::new(factory.clone()) as ArcDynStorageFactory],
        builtin_storage_factories(),
    ]
    .concat();
    let (builder, _) = test_broker::builder(factories, "null://").await?;
    let _broker = builder.build().await?;

    assert_eq!(1, factory.engines_built());

    Ok(())
}

#[tokio::test]
async fn the_first_matching_factory_in_the_list_builds_the_engine() -> Result<()> {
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

    // The null factory after it matches `null://`, so a build that skipped the invalid factory
    // would succeed with the null factory.
    let factories: Vec<ArcDynStorageFactory> = vec![
        Arc::new(InvalidSchemeFactory),
        Arc::new(nisshi_storage_null::EngineFactory),
    ];
    let (builder, _) = test_broker::builder(factories, "null://").await?;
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

/// Creates the topic `topic` with a Metadata request, and fails unless the broker creates it.
async fn create_topic_through_metadata(stream: &mut TcpStream, topic: &str) -> Result<()> {
    let response = request_metadata_creating_topic(stream, topic).await?;
    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(topics[0].error_code)?);

    Ok(())
}

/// Returns the number of partitions of the topic `topic`, and fails unless the broker knows the
/// topic.
async fn topic_partition_count(stream: &mut TcpStream, topic: &str) -> Result<usize> {
    let response = request_metadata(stream, topic).await?;
    let mut topics = response.topics.unwrap_or_default();
    let topic = topics
        .pop()
        .ok_or_else(|| anyhow!("the metadata response has no topic"))?;
    assert_eq!(ErrorCode::None, ErrorCode::try_from(topic.error_code)?);

    Ok(topic.partitions.unwrap_or_default().len())
}

#[tokio::test]
async fn a_topic_that_metadata_creates_has_the_builders_number_of_partitions() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        // The test fails if the build drops the setting, because the number differs from the
        // default.
        let num_partitions = 3;
        assert_ne!(DEFAULT_NUM_PARTITIONS, num_partitions);

        let (builder, addr) =
            test_broker::builder(builtin_storage_factories(), "memory://").await?;
        let broker = builder
            .topic_creation(TopicCreationConfig {
                num_partitions,
                ..TopicCreationConfig::default()
            })
            .build()
            .await?;

        let run = tokio::spawn(broker.run(Instant::now()));
        wait_until_listening(addr).await?;

        let mut stream = TcpStream::connect(addr).await?;
        let topic = alphanumeric_string(15);
        create_topic_through_metadata(&mut stream, &topic).await?;

        assert_eq!(
            usize::try_from(num_partitions)?,
            topic_partition_count(&mut stream, &topic).await?
        );

        run.abort();

        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("timed out after {TEST_TIMEOUT:?}"))?
}

#[tokio::test]
async fn the_first_join_of_an_empty_group_waits_the_builders_initial_rebalance_delay() -> Result<()>
{
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        // The delay is longer than the default, so the test fails if the build drops the setting
        // and the join waits only the default. The test then needs no upper bound on the time,
        // which a slow runner could exceed.
        let initial_rebalance_delay = Duration::from_secs(4);
        assert!(
            initial_rebalance_delay > GroupCoordinatorConfig::default().initial_rebalance_delay
        );

        let (builder, addr) =
            test_broker::builder(builtin_storage_factories(), "memory://").await?;
        let broker = builder
            .group_coordinator(GroupCoordinatorConfig {
                initial_rebalance_delay,
                ..GroupCoordinatorConfig::default()
            })
            .build()
            .await?;

        let run = tokio::spawn(broker.run(Instant::now()));
        wait_until_listening(addr).await?;

        let mut stream = TcpStream::connect(addr).await?;
        let started = Instant::now();

        // Below v4, the coordinator adds a member that joins without an id on its first
        // JoinGroup, instead of answering `MEMBER_ID_REQUIRED`, so one request makes the join.
        let frame = round_trip(
            &mut stream,
            JoinGroupRequest::KEY,
            3,
            1,
            JoinGroupRequest::default()
                .group_id(alphanumeric_string(15))
                .session_timeout_ms(30_000)
                .rebalance_timeout_ms(Some(30_000))
                .protocol_type("consumer".into())
                .protocols(Some(vec![
                    JoinGroupRequestProtocol::default()
                        .name("range".into())
                        .metadata(Bytes::from_static(b"range-meta")),
                ]))
                .into(),
        )
        .await?;
        let elapsed = started.elapsed();

        assert_eq!(
            i16::from(ErrorCode::None),
            JoinGroupResponse::try_from(frame.body)?.error_code
        );

        assert!(
            elapsed >= initial_rebalance_delay,
            "the join took {elapsed:?}"
        );

        run.abort();

        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("timed out after {TEST_TIMEOUT:?}"))?
}
