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

//! `nisshi_client::Consumer` against the broker over TCP, on the memory engine: a group of
//! consumers that share a topic and commit, a manual assignment with seeks, pause and resume,
//! a close without a broker, refused logins, and polls from one caller at a time.
//!
//! The broker refuses a transactional producer, so this file does not test `read_committed`.

use std::{
    assert_matches,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use anyhow::{Result, anyhow, ensure};
use bytes::Bytes;
use nisshi_client::{
    Consumer,
    consumer::{ConsumerRecord, NoRebalanceListener, Partition, PollStep},
};
use nisshi_sans_io::{
    ApiKey as _, CreateTopicsRequest, CreateTopicsResponse, ErrorCode, ProduceRequest,
    ProduceResponse,
    create_topics_request::CreatableTopic,
    produce_request::{PartitionProduceData, TopicProduceData},
    record::{Record, deflated, inflated},
};
use tokio::{
    net::TcpStream,
    time::{Instant, timeout},
};

use crate::common::{
    alphanumeric_string, init_tracing,
    wire::{RunningBroker, free_port, round_trip, spawn_broker, spawn_broker_with_authentication},
};

pub(crate) const TEST_TIMEOUT: Duration = Duration::from_secs(90);
pub(crate) const POLL: Duration = Duration::from_millis(100);

/// The configuration of a consumer of `broker`, in `group` when it has one, that starts at the
/// first offset of a partition without a committed offset.
pub(crate) fn config(broker: &RunningBroker, group: Option<&str>) -> Vec<(String, String)> {
    let mut config = vec![
        ("bootstrap.servers".to_owned(), broker.addr.to_string()),
        ("auto.offset.reset".to_owned(), "earliest".to_owned()),
        ("session.timeout.ms".to_owned(), "10000".to_owned()),
        ("heartbeat.interval.ms".to_owned(), "500".to_owned()),
        ("max.poll.interval.ms".to_owned(), "30000".to_owned()),
        ("fetch.max.wait.ms".to_owned(), "100".to_owned()),
    ];

    if let Some(group) = group {
        config.push(("group.id".to_owned(), group.to_owned()));
        config.push(("enable.auto.commit".to_owned(), "false".to_owned()));
    }
    config
}

pub(crate) async fn create_topic(
    stream: &mut TcpStream,
    topic: &str,
    partitions: i32,
) -> Result<()> {
    let frame = round_trip(
        stream,
        CreateTopicsRequest::KEY,
        7,
        1,
        CreateTopicsRequest::default()
            .topics(Some(vec![
                CreatableTopic::default()
                    .name(topic.into())
                    .num_partitions(partitions)
                    .replication_factor(1)
                    .assignments(Some(Vec::new()))
                    .configs(Some(Vec::new())),
            ]))
            .timeout_ms(5_000)
            .validate_only(Some(false))
            .into(),
    )
    .await?;

    let response = CreateTopicsResponse::try_from(frame.body)?;
    let topics = response.topics.unwrap_or_default();
    ensure!(topics.len() == 1);
    ensure!(ErrorCode::None == ErrorCode::try_from(topics[0].error_code)?);
    Ok(())
}

pub(crate) fn batch(values: &[String]) -> Result<deflated::Batch> {
    let count = i32::try_from(values.len())?;
    let mut builder = inflated::Batch::builder().last_offset_delta(count - 1);
    for (delta, value) in (0..count).zip(values) {
        builder = builder.record(
            Record::builder()
                .offset_delta(delta)
                .value(Some(Bytes::copy_from_slice(value.as_bytes()))),
        );
    }

    builder
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(Into::into)
}

pub(crate) async fn produce(
    stream: &mut TcpStream,
    partition: &Partition,
    batch: deflated::Batch,
) -> Result<()> {
    let frame = round_trip(
        stream,
        ProduceRequest::KEY,
        9,
        2,
        ProduceRequest::default()
            .acks(-1)
            .timeout_ms(5_000)
            .topic_data(Some(vec![
                TopicProduceData::default()
                    .name(partition.topic.clone())
                    .partition_data(Some(vec![
                        PartitionProduceData::default()
                            .index(partition.index)
                            .records(Some(deflated::Frame {
                                batches: vec![batch],
                            })),
                    ])),
            ]))
            .into(),
    )
    .await?;

    let response = ProduceResponse::try_from(frame.body)?;
    let error_code = response
        .responses
        .unwrap_or_default()
        .first()
        .and_then(|topic| {
            topic
                .partition_responses
                .as_deref()?
                .first()
                .map(|p| p.error_code)
        })
        .ok_or_else(|| anyhow!("empty produce response"))?;
    ensure!(ErrorCode::None == ErrorCode::try_from(error_code)?);
    Ok(())
}

/// Produces `count` records to each of `partitions`, and returns their values, by partition.
pub(crate) async fn produce_to_each(
    broker: &RunningBroker,
    partitions: &[Partition],
    count: usize,
) -> Result<BTreeMap<Partition, Vec<String>>> {
    let mut stream = TcpStream::connect(broker.addr).await?;
    let mut produced = BTreeMap::new();

    for partition in partitions {
        let values = (0..count)
            .map(|_| alphanumeric_string(10))
            .collect::<Vec<_>>();
        produce(&mut stream, partition, batch(&values)?).await?;
        _ = produced.insert(partition.clone(), values);
    }
    Ok(produced)
}

pub(crate) fn value(record: &ConsumerRecord) -> String {
    record
        .value
        .as_deref()
        .map(|value| String::from_utf8_lossy(value).into_owned())
        .unwrap_or_default()
}

pub(crate) fn partition(record: &ConsumerRecord) -> Partition {
    Partition::new(record.topic.clone(), record.partition)
}

/// Polls `consumer` once, commits what it returned, and adds the values to `consumed`.
pub(crate) async fn poll_and_commit(
    consumer: &Consumer,
    consumed: &mut Vec<(Partition, String)>,
) -> Result<()> {
    let records = consumer.poll(POLL).await?;
    if !records.is_empty() {
        consumer.commit_sync(None, None).await?;
    }
    consumed.extend(
        records
            .iter()
            .map(|record| (partition(record), value(record))),
    );
    Ok(())
}

pub(crate) fn partitions(topic: &str, count: i32) -> Vec<Partition> {
    (0..count)
        .map(|index| Partition::new(topic, index))
        .collect()
}

/// The values of `produced`, with the partition of each.
pub(crate) fn flatten(
    produced: &BTreeMap<Partition, Vec<String>>,
) -> BTreeSet<(Partition, String)> {
    produced
        .iter()
        .flat_map(|(partition, values)| {
            values
                .iter()
                .map(move |value| (partition.clone(), value.clone()))
        })
        .collect()
}

/// Returns `consumed` as a set, and fails when it holds a record twice.
pub(crate) fn exactly_once(
    consumed: &[(Partition, String)],
) -> Result<BTreeSet<(Partition, String)>> {
    let unique = consumed.iter().cloned().collect::<BTreeSet<_>>();
    ensure!(
        unique.len() == consumed.len(),
        "a record was consumed twice: {consumed:?}"
    );
    Ok(unique)
}

#[tokio::test]
async fn group_consumes_each_record_once_and_resumes_from_commits_after_a_close() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        let group = alphanumeric_string(15);
        let all = partitions(&topic, 4);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 4).await?;

        let mut expected = flatten(&produce_to_each(&broker, &all, 5).await?);

        let first = Consumer::new(config(&broker, Some(&group)))?;
        first.subscribe([topic.clone()], NoRebalanceListener)?;
        let mut first_consumed = Vec::new();
        while first_consumed.len() < expected.len() {
            poll_and_commit(&first, &mut first_consumed).await?;
        }

        let second = Consumer::new(config(&broker, Some(&group)))?;
        second.subscribe([topic.clone()], NoRebalanceListener)?;
        let mut second_consumed = Vec::new();
        while first.assignment()?.len() != 2 || second.assignment()?.len() != 2 {
            poll_and_commit(&first, &mut first_consumed).await?;
            poll_and_commit(&second, &mut second_consumed).await?;
        }

        expected.extend(flatten(&produce_to_each(&broker, &all, 5).await?));
        while first_consumed.len() + second_consumed.len() < expected.len() {
            poll_and_commit(&first, &mut first_consumed).await?;
            poll_and_commit(&second, &mut second_consumed).await?;
        }

        // Each consumer read only the partitions that it owns after the rebalance.
        let second_assignment = second.assignment()?;
        ensure!(!second_consumed.is_empty());
        ensure!(
            second_consumed
                .iter()
                .all(|(partition, _)| second_assignment.contains(partition))
        );

        second.close(Duration::from_secs(5)).await?;

        expected.extend(flatten(&produce_to_each(&broker, &all, 5).await?));
        while first_consumed.len() + second_consumed.len() < expected.len()
            || first.assignment()?.len() != 4
        {
            poll_and_commit(&first, &mut first_consumed).await?;
        }

        // A few more polls find no record that the second consumer committed already.
        for _ in 0..5 {
            poll_and_commit(&first, &mut first_consumed).await?;
        }

        let mut consumed = exactly_once(&first_consumed)?;
        let second_unique = exactly_once(&second_consumed)?;
        ensure!(
            consumed.is_disjoint(&second_unique),
            "the first consumer read again what the second committed"
        );
        consumed.extend(second_unique);
        assert_eq!(expected, consumed);

        first.close(Duration::from_secs(5)).await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn manual_assignment_seeks_and_reports_positions() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 1).await?;
        let tp = Partition::new(topic.clone(), 0);
        let produced = produce_to_each(&broker, std::slice::from_ref(&tp), 10).await?;
        let values = produced.get(&tp).cloned().unwrap_or_default();

        let consumer = Consumer::new(config(&broker, None))?;
        consumer.assign([tp.clone()])?;
        assert_eq!(0, consumer.position(&tp, None).await?);

        let mut consumed = Vec::new();
        while consumed.len() < values.len() {
            consumed.extend(consumer.poll(POLL).await?);
        }
        assert_eq!(values, consumed.iter().map(value).collect::<Vec<_>>());
        assert_eq!(10, consumer.position(&tp, None).await?);

        consumer.seek(&tp, 5)?;
        assert_eq!(5, consumer.position(&tp, None).await?);
        let mut after_seek = Vec::new();
        while after_seek.len() < 5 {
            after_seek.extend(consumer.poll(POLL).await?);
        }
        assert_eq!(Some(5), after_seek.first().map(|record| record.offset));
        assert_eq!(
            &values[5..],
            after_seek.iter().map(value).collect::<Vec<_>>()
        );

        consumer.seek_to_beginning([tp.clone()])?;
        assert_eq!(0, consumer.position(&tp, None).await?);

        consumer.seek_to_end([])?;
        assert_eq!(10, consumer.position(&tp, None).await?);
        assert!(consumer.poll(POLL).await?.is_empty());

        consumer.close(Duration::from_secs(5)).await?;
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn paused_partition_returns_no_records_until_resumed() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 2).await?;
        let both = partitions(&topic, 2);
        let produced = produce_to_each(&broker, &both, 5).await?;

        let consumer = Consumer::new(config(&broker, None))?;
        consumer.assign(both.clone())?;
        consumer.pause([both[0].clone()])?;
        assert_eq!(BTreeSet::from([both[0].clone()]), consumer.paused()?);

        let mut consumed = Vec::new();
        while consumed.len() < 5 {
            consumed.extend(consumer.poll(POLL).await?);
        }
        for _ in 0..3 {
            consumed.extend(consumer.poll(POLL).await?);
        }
        assert!(consumed.iter().all(|record| record.partition == 1));
        assert_eq!(5, consumed.len());

        consumer.resume([both[0].clone()])?;
        assert!(consumer.paused()?.is_empty());

        let mut resumed = Vec::new();
        while resumed.len() < 5 {
            resumed.extend(consumer.poll(POLL).await?);
        }
        assert!(resumed.iter().all(|record| record.partition == 0));
        assert_eq!(
            produced.get(&both[0]).cloned().unwrap_or_default(),
            resumed.iter().map(value).collect::<Vec<_>>()
        );

        consumer.close(Duration::from_secs(5)).await?;
        Ok(())
    })
    .await?
}

/// The longest that a close may take beyond its timeout.
const CLOSE_MARGIN: Duration = Duration::from_secs(1);

#[tokio::test]
async fn close_returns_within_its_timeout_when_the_broker_is_gone() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 2).await?;

        let joined = Consumer::new(
            config(&broker, Some(&alphanumeric_string(15)))
                .into_iter()
                .chain([("enable.auto.commit".to_owned(), "true".to_owned())]),
        )?;
        joined.subscribe([topic.clone()], NoRebalanceListener)?;
        while joined.assignment()?.len() != 2 {
            _ = joined.poll(POLL).await?;
        }
        drop(broker);

        let close_timeout = Duration::from_secs(2);
        let started = Instant::now();
        joined.close(close_timeout).await?;
        assert!(
            started.elapsed() < close_timeout + CLOSE_MARGIN,
            "{:?}",
            started.elapsed()
        );

        // A port that nothing listens on: the consumer never reaches a broker.
        let unreachable = Consumer::new([
            (
                "bootstrap.servers",
                format!("127.0.0.1:{}", free_port().await?),
            ),
            ("group.id", alphanumeric_string(15)),
        ])?;
        unreachable.subscribe([topic], NoRebalanceListener)?;
        assert!(unreachable.poll(POLL).await?.is_empty());

        let started = Instant::now();
        unreachable.close(close_timeout).await?;
        assert!(
            started.elapsed() < close_timeout + CLOSE_MARGIN,
            "{:?}",
            started.elapsed()
        );
        Ok(())
    })
    .await?
}

/// A call after `close` fails, as Kafka's `IllegalStateException`, and a second close does
/// nothing.
#[tokio::test]
async fn calls_after_close_fail() -> Result<()> {
    let _guard = init_tracing()?;

    let broker = spawn_broker(None).await?;
    let consumer = Consumer::new(config(&broker, Some(&alphanumeric_string(15))))?;
    consumer.close(Duration::from_secs(1)).await?;
    consumer.close(Duration::from_secs(1)).await?;

    assert!(consumer.poll(POLL).await.is_err());
    assert!(consumer.assignment().is_err());
    assert!(consumer.commit_async(None).is_err());
    Ok(())
}

#[tokio::test]
async fn commit_async_resolves_once_the_offsets_are_committed() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 1).await?;
        let tp = Partition::new(topic.clone(), 0);
        _ = produce_to_each(&broker, std::slice::from_ref(&tp), 3).await?;

        let consumer = Consumer::new(config(&broker, Some(&alphanumeric_string(15))))?;
        consumer.assign([tp.clone()])?;
        let mut consumed = Vec::new();
        while consumed.len() < 3 {
            consumed.extend(consumer.poll(POLL).await?);
        }

        consumer.commit_async(None)?.await?;
        let committed = consumer.committed([tp.clone()], None).await?;
        assert_eq!(
            Some(3),
            committed
                .get(&tp)
                .and_then(|offset| offset.as_ref().map(|offset| offset.offset))
        );

        consumer.close(Duration::from_secs(5)).await?;
        Ok(())
    })
    .await?
}

/// A consumer refuses to wait for a synchronous commit that another consumer queued, and the
/// consumer that queued a commit still reports its outcome.
#[tokio::test]
async fn sync_commit_outcome_refuses_a_commit_that_another_consumer_queued() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let queued_by = Consumer::new(config(&broker, Some(&alphanumeric_string(15))))?;
        let other = Consumer::new(config(&broker, Some(&alphanumeric_string(15))))?;

        let commit = queued_by.queue_commit_sync(Some(BTreeMap::new()), None)?;
        assert_matches!(
            other.sync_commit_outcome(commit).await,
            Err(nisshi_client::Error::ForeignCommit)
        );

        let commit = queued_by.queue_commit_sync(Some(BTreeMap::new()), None)?;
        queued_by.sync_commit_outcome(commit).await?;

        queued_by.close(Duration::from_secs(5)).await?;
        other.close(Duration::from_secs(5)).await?;
        Ok(())
    })
    .await?
}

/// The broker has no SCRAM credentials, so it refuses every login.
#[tokio::test]
async fn refused_login_fails_poll_and_position() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker_with_authentication(None, true).await?;
        let tp = Partition::new(alphanumeric_string(15), 0);

        let consumer = Consumer::new(config(&broker, None).into_iter().chain(
            [
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "SCRAM-SHA-512"),
                (
                    "sasl.jaas.config",
                    "org.apache.kafka.common.security.scram.ScramLoginModule required \
                     username=\"alice\" password=\"wrong\";",
                ),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned())),
        ))?;
        consumer.assign([tp.clone()])?;

        let error = timeout(Duration::from_secs(10), async {
            loop {
                match consumer.poll(POLL).await {
                    Ok(records) => ensure!(records.is_empty()),
                    Err(error) => return Ok(error),
                }
            }
        })
        .await??;
        assert!(error.login_failure().is_some(), "{error:?}");
        assert_matches!(consumer.position(&tp, None).await, Err(error) if error.login_failure().is_some());
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn refused_tls_handshake_fails_poll() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        // The broker's listener does not use TLS.
        let broker = spawn_broker(None).await?;
        let consumer = Consumer::new(
            config(&broker, None)
                .into_iter()
                .chain([("security.protocol".to_owned(), "SSL".to_owned())]),
        )?;
        consumer.assign([Partition::new(alphanumeric_string(15), 0)])?;

        let error = timeout(Duration::from_secs(10), async {
            loop {
                match consumer.poll(POLL).await {
                    Ok(records) => ensure!(records.is_empty()),
                    Err(error) => return Ok(error),
                }
            }
        })
        .await??;
        assert!(error.tls_failure().is_some(), "{error:?}");
        Ok(())
    })
    .await?
}

/// One caller at a time polls, as Kafka's consumer throws `ConcurrentModificationException`
/// for a second thread.
#[tokio::test]
async fn second_concurrent_poll_fails() -> Result<()> {
    let _guard = init_tracing()?;

    let broker = spawn_broker(None).await?;
    let consumer = Consumer::new(config(&broker, None))?;
    consumer.assign([Partition::new(alphanumeric_string(15), 0)])?;

    let (first, second) = tokio::join!(
        consumer.poll(Duration::from_millis(500)),
        consumer.poll(Duration::from_millis(500))
    );
    assert!(first.is_ok(), "{first:?}");
    assert_matches!(second, Err(nisshi_client::Error::ConcurrentPoll));

    consumer.close(Duration::from_secs(1)).await?;
    Ok(())
}

/// A caller on a thread of its own polls with `try_poll` and `wait_blocking`, without a task.
#[tokio::test(flavor = "multi_thread")]
async fn thread_polls_with_steps() -> Result<()> {
    let _guard = init_tracing()?;

    timeout(TEST_TIMEOUT, async {
        let broker = spawn_broker(None).await?;
        let topic = alphanumeric_string(15);
        create_topic(&mut TcpStream::connect(broker.addr).await?, &topic, 1).await?;
        let tp = Partition::new(topic.clone(), 0);
        let produced = produce_to_each(&broker, std::slice::from_ref(&tp), 5).await?;

        let consumer = Arc::new(Consumer::new(config(&broker, None))?);
        consumer.assign([tp.clone()])?;

        let stepping = Arc::clone(&consumer);
        let consumed = tokio::task::spawn_blocking(move || -> Result<Vec<ConsumerRecord>> {
            // The runtime waits for a blocking task to return, so the loop keeps a deadline of
            // its own, rather than outlive the test's timeout.
            let deadline = std::time::Instant::now() + TEST_TIMEOUT;
            let mut consumed = Vec::new();
            while consumed.len() < 5 {
                if std::time::Instant::now() >= deadline {
                    return Err(anyhow!(
                        "consumed {} records before the deadline",
                        consumed.len()
                    ));
                }
                match stepping.try_poll()? {
                    PollStep::Records(records) => consumed.extend(records),
                    PollStep::Rebalance(rebalance) => {
                        _ = stepping.complete_rebalance(&rebalance)?
                    }
                    PollStep::WouldBlock(wait) => {
                        stepping.wait_blocking(&wait, Duration::from_millis(100));
                    }
                    step => return Err(anyhow!("unexpected step: {step:?}")),
                }
            }
            Ok(consumed)
        })
        .await??;

        assert_eq!(
            produced.get(&tp).cloned().unwrap_or_default(),
            consumed.iter().map(value).collect::<Vec<_>>()
        );
        consumer.close(Duration::from_secs(5)).await?;
        Ok(())
    })
    .await?
}
