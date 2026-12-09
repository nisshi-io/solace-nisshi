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

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

use nisshi_sans_io::{
    MetadataRequest,
    consumer::{
        classic::ConsumerConfig,
        member::Partition,
        request::{Destination, OutboundRequest},
    },
};
use tokio::{net::TcpListener, time::sleep};

use crate::{Consumer, Security};

fn settings() -> ConnectionSettings {
    ConnectionSettings {
        bootstrap: Vec::new(),
        client_id: "test".into(),
        security: Security::default(),
        max_response_bytes: 1024,
        setup_timeout: Duration::from_secs(1),
        setup_timeout_max: Duration::from_secs(1),
    }
}

fn connections(outcomes: mpsc::Sender<Outcome<RequestId>>) -> Connections {
    Connections {
        settings: settings(),
        outcomes,
        open: BTreeMap::new(),
    }
}

fn key(node_id: i32) -> ConnectionKey {
    ConnectionKey::Broker {
        node_id,
        host: "127.0.0.1".into(),
        port: 1,
    }
}

/// Adds a connection to `key` with `in_flight` requests, last used at `last_used`.
fn add(connections: &mut Connections, key: ConnectionKey, in_flight: usize, last_used: Instant) {
    let connection = NodeConnection::spawn(
        key.clone(),
        &connections.settings,
        connections.outcomes.clone(),
    );
    _ = connections.open.insert(
        key,
        Entry {
            connection,
            in_flight,
            last_used,
        },
    );
}

#[tokio::test]
async fn full_connections_close_the_least_recently_used_idle_one() {
    let (sender, _receiver) = mpsc::channel(1);
    let mut connections = connections(sender);
    let now = Instant::now();

    for node_id in 0..i32::try_from(MAX_CONNECTIONS).unwrap() {
        // Node 0 is busy, and node 1 is the idle connection that was used longest ago.
        let in_flight = usize::from(node_id == 0);
        let last_used = now + Duration::from_secs(u64::try_from(node_id).unwrap());
        add(&mut connections, key(node_id), in_flight, last_used);
    }

    assert!(connections.make_room());
    assert_eq!(MAX_CONNECTIONS - 1, connections.open.len());
    assert!(connections.open.contains_key(&key(0)));
    assert!(!connections.open.contains_key(&key(1)));
}

#[tokio::test]
async fn full_connections_that_are_all_busy_refuse_another() {
    let (sender, _receiver) = mpsc::channel(1);
    let mut connections = connections(sender);
    let now = Instant::now();

    for node_id in 0..i32::try_from(MAX_CONNECTIONS).unwrap() {
        add(&mut connections, key(node_id), 1, now);
    }

    assert!(!connections.make_room());
    assert_eq!(MAX_CONNECTIONS, connections.open.len());
}

/// A connection task stops when the driver no longer takes outcomes, and the driver then
/// forgets it, so that the next request opens a new connection.
#[tokio::test]
async fn stopped_connection_is_forgotten() {
    let (sender, receiver) = mpsc::channel(1);
    drop(receiver);
    let mut connections = connections(sender);
    let now = Instant::now();

    let mut consumer = ClassicConsumer::new(ConsumerConfig::new(None)).unwrap();
    consumer
        .assign([Partition::new("topic", 0)], now.into_std())
        .unwrap();
    let request = consumer.next_request(now.into_std()).unwrap();
    let request = OutboundRequest {
        destination: Destination::Broker {
            node_id: 1,
            host: "127.0.0.1".into(),
            port: 1,
        },
        body: MetadataRequest::default().into(),
        ..request
    };

    connections.dispatch(request, now).unwrap();
    let key = key(1);
    while !connections
        .open
        .get(&key)
        .is_none_or(|entry| entry.connection.is_finished())
    {
        sleep(Duration::from_millis(10)).await;
    }

    connections.reap();
    assert!(!connections.open.contains_key(&key));
}

/// The consumer backs off from a broker after each failed request, so a broker that closes
/// every connection sees a few attempts a second, not one for each step of the driver.
#[tokio::test]
async fn failed_requests_back_off() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&attempts);
    _ = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            _ = counted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });

    let consumer = Consumer::new([
        ("bootstrap.servers", address.to_string()),
        ("reconnect.backoff.ms", "50".into()),
        ("reconnect.backoff.max.ms", "1000".into()),
        ("retry.backoff.ms", "100".into()),
    ])
    .unwrap();
    consumer.assign([Partition::new("topic", 0)]).unwrap();

    sleep(Duration::from_secs(2)).await;
    let attempts = attempts.load(Ordering::SeqCst);
    assert!((1..=30).contains(&attempts), "{attempts} attempts in 2s");
}
