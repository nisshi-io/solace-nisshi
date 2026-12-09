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

use std::{result, time::Duration};

use clap::Parser;
use dotenv::dotenv;
use nisshi_client::{Consumer, consumer::NoRebalanceListener};
use tracing::info;
use tracing_subscriber::{
    EnvFilter, fmt::format::FmtSpan, layer::SubscriberExt, util::SubscriberInitExt,
};

type Result<T> = result::Result<T, anyhow::Error>;

fn parse_duration(s: &str) -> Result<Duration> {
    humantime::parse_duration(s).map_err(anyhow::Error::new)
}

#[derive(Clone, Debug, Parser)]
#[command(
    version,
    about = "Group Consumer",
    long_about = None,
)]
struct Arg {
    /// The brokers to bootstrap from, as host:port
    #[arg(long, default_value = "localhost:9092")]
    bootstrap_servers: String,

    /// The topics to subscribe to
    #[arg(long)]
    topics: Vec<String>,

    /// The group name
    #[arg(long, default_value = "test")]
    group: String,

    #[arg(long, default_value = "3s", value_parser = parse_duration)]
    heartbeat_interval: Duration,
}

#[tokio::main]
async fn main() -> Result<()> {
    _ = dotenv().ok();

    tracing_subscriber::registry()
        .with(EnvFilter::from_default_env())
        .with(
            tracing_subscriber::fmt::layer()
                .with_level(true)
                .with_line_number(true)
                .with_thread_ids(false)
                .with_span_events(FmtSpan::NONE),
        )
        .init();

    let arg = Arg::parse();

    let consumer = Consumer::new([
        ("bootstrap.servers", arg.bootstrap_servers),
        ("group.id", arg.group),
        ("client.id", env!("CARGO_PKG_NAME").into()),
        (
            "heartbeat.interval.ms",
            arg.heartbeat_interval.as_millis().to_string(),
        ),
    ])?;

    consumer.subscribe(arg.topics, NoRebalanceListener)?;

    loop {
        for record in consumer.poll(Duration::from_secs(1)).await? {
            info!(
                record.topic,
                record.partition,
                record.offset,
                key = ?record.key,
                value = ?record.value
            );
        }
    }
}
