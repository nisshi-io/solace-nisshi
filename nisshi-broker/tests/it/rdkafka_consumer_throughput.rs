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

//! The throughput of `nisshi_rdkafka`'s `BaseConsumer`, which returns one message per poll,
//! and of `nisshi_client::Consumer` as its reference, against the broker over TCP, on the
//! memory engine. The tests are ignored, because they measure rather than check: run them with
//! `cargo nextest run -p nisshi-broker --all-features --run-ignored only -j 1
//! -E 'test(/^rdkafka_consumer_throughput::/)' --no-capture`.

use std::time::{Duration, Instant};

use anyhow::{Result, ensure};
use nisshi_client::consumer::Partition;
use nisshi_rdkafka::{
    ClientConfig, Offset, TopicPartitionList,
    consumer::{BaseConsumer, Consumer as _},
};
use tokio::net::TcpStream;

use crate::{
    client_consumer::{batch, config, create_topic, produce},
    common::{
        alphanumeric_string, init_tracing,
        wire::{RunningBroker, spawn_broker},
    },
};

const RECORDS: usize = 1_000_000;
const RECORDS_PER_BATCH: usize = 1_000;

/// The longest that a read of every record may take.
const READ_TIMEOUT: Duration = Duration::from_secs(240);

/// Starts a broker with a topic of one partition that holds [`RECORDS`] records of 10 bytes.
async fn million_records() -> Result<(RunningBroker, Partition)> {
    let broker = spawn_broker(None).await?;
    let topic = alphanumeric_string(15);
    let mut stream = TcpStream::connect(broker.addr).await?;
    create_topic(&mut stream, &topic, 1).await?;
    let partition = Partition::new(topic, 0);

    let values = (0..RECORDS_PER_BATCH)
        .map(|index| format!("{index:010}"))
        .collect::<Vec<_>>();
    for _ in 0..RECORDS / RECORDS_PER_BATCH {
        produce(&mut stream, &partition, batch(&values)?).await?;
    }
    Ok((broker, partition))
}

fn report(consumer: &str, count: usize, elapsed: Duration) {
    println!(
        "{consumer}: read {count} records in {elapsed:?}, {:.0} records/s",
        count as f64 / elapsed.as_secs_f64()
    );
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark: it reports records per second, and checks only that every record arrives"]
async fn base_consumer_reads_a_million_small_records() -> Result<()> {
    let _guard = init_tracing()?;
    let (broker, partition) = million_records().await?;
    let config: ClientConfig = config(&broker, None).into_iter().collect();

    let (count, elapsed) = tokio::task::spawn_blocking(move || -> Result<(usize, Duration)> {
        let consumer: BaseConsumer = config.create()?;
        let mut assignment = TopicPartitionList::new();
        assignment.add_partition_offset(&partition.topic, partition.index, Offset::Beginning)?;
        consumer.assign(&assignment)?;

        let started = Instant::now();
        let mut consumed = 0;
        while consumed < RECORDS {
            ensure!(started.elapsed() < READ_TIMEOUT, "read {consumed}");
            if let Some(message) = consumer.poll(Duration::from_millis(100)) {
                _ = message?;
                consumed += 1;
            }
        }
        Ok((consumed, started.elapsed()))
    })
    .await??;

    report("BaseConsumer", count, elapsed);
    Ok(())
}

/// Reads every record with `nisshi_client::Consumer` and `max.poll.records`
/// `max_poll_records`, as the reference for the facade's cost.
async fn client_reads_a_million_records(max_poll_records: &str) -> Result<()> {
    let _guard = init_tracing()?;
    let (broker, partition) = million_records().await?;
    let consumer = nisshi_client::Consumer::new(
        config(&broker, None)
            .into_iter()
            .chain([("max.poll.records".to_owned(), max_poll_records.to_owned())]),
    )?;
    consumer.assign([partition])?;

    let started = Instant::now();
    let mut consumed = 0;
    while consumed < RECORDS {
        ensure!(started.elapsed() < READ_TIMEOUT, "read {consumed}");
        consumed += consumer.poll(Duration::from_millis(100)).await?.len();
    }

    report(
        &format!("nisshi_client::Consumer with max.poll.records={max_poll_records}"),
        consumed,
        started.elapsed(),
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark: it reports records per second, and checks only that every record arrives"]
async fn client_reads_a_million_records_500_per_poll() -> Result<()> {
    client_reads_a_million_records("500").await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a benchmark: it reports records per second, and checks only that every record arrives"]
async fn client_reads_a_million_records_1_per_poll() -> Result<()> {
    client_reads_a_million_records("1").await
}
