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
use std::assert_matches;

use nisshi_sans_io::{
    FetchRequest, MetadataRequest,
    consumer::{
        classic::ConsumerConfig,
        member::Partition,
        request::{Destination, OutboundRequest},
    },
};
use tokio::{net::TcpListener, time::sleep};

use crate::{
    Consumer, Security,
    consumer::{ConfigError, PollStep, RebalanceEvent},
};

mod held_revocation;

/// Returns a port that accepts connections and never answers, so that every request of the
/// driver to it waits for its timeout.
async fn silent_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    _ = tokio::spawn(async move {
        let mut accepted = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            accepted.push(stream);
        }
    });
    port
}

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
        is_abandoned: Arc::new(|_| false),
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
        Arc::clone(&connections.is_abandoned),
    );
    _ = connections.open.insert(
        key,
        Entry {
            connection,
            backlog: VecDeque::new(),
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
    let flushed = connections.flush(now);
    assert!(flushed.stopped.is_empty() && flushed.dropped.is_empty());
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
    let accepted = Arc::new(Mutex::new(Vec::new()));
    let counted = Arc::clone(&accepted);
    _ = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            counted.lock().unwrap().push(Instant::now());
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
    let accepted = accepted.lock().unwrap().clone();
    // The driver retries, and waits at least the retry backoff, less its jitter, in between.
    assert!(
        (2..=30).contains(&accepted.len()),
        "{} attempts in 2s",
        accepted.len()
    );
    let shortest = accepted
        .windows(2)
        .map(|pair| pair[1].duration_since(pair[0]))
        .min()
        .unwrap();
    assert!(
        shortest >= Duration::from_millis(40),
        "attempts {shortest:?} apart"
    );
}

/// A consumer can have more requests to send at one instant than a batch, such as a fetch to
/// each of many partition leaders. The driver takes a batch at a time, so that it serves
/// cancellation and outcomes in between, and takes the rest at its next step.
#[test]
fn driver_takes_at_most_a_batch_of_requests() {
    let now = std::time::Instant::now();
    let mut consumer = fetching_from_many_brokers(100, now);
    assert_eq!(MAX_BATCH, take_requests(&mut consumer, now).len());
    assert!(!take_requests(&mut consumer, now).is_empty());
}

/// A refusal concerns the application while the consumer still retries its connection, also
/// when requests on other connections succeed meanwhile, and ends once the refusal lifetime
/// passes without another refusal, when the consumer no longer sends to the connection, such
/// as a former partition leader.
#[tokio::test]
async fn refusal_lasts_while_the_consumer_retries_its_connection() {
    let lifetime = Duration::from_secs(10);
    let shared = Shared::new(
        ClassicConsumer::new(ConsumerConfig::new(None)).unwrap(),
        lifetime,
    );
    let refused_at = Instant::now();

    let refused = shared
        .update(|state| {
            state.record(
                &key(1),
                false,
                Some(Error::Tls("refused".into())),
                refused_at,
            );
            // A request on another connection succeeds.
            state.record(&key(2), true, None, refused_at + Duration::from_secs(1));
            state.retire_refusals(refused_at + Duration::from_secs(1));
            state.refusal().is_some()
        })
        .unwrap();
    assert!(refused);

    let remaining = shared
        .update(|state| {
            state.retire_refusals(refused_at + lifetime);
            state.refusals.len()
        })
        .unwrap();
    assert_eq!(0, remaining);
}

/// A driver that its runtime drops before it first runs marks itself stopped, so that no call
/// waits for it.
#[test]
fn driver_dropped_before_it_runs_marks_itself_stopped() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let consumer = runtime
        .block_on(async { Consumer::new([("bootstrap.servers", "127.0.0.1:1")]) })
        .unwrap();
    drop(runtime);

    assert!(consumer.shared.stopped.is_cancelled());
}

/// A combination of values that the sans-io consumer refuses is a configuration error.
#[tokio::test]
async fn auto_commit_without_a_group_is_a_configuration_error() {
    let refused = Consumer::new([
        ("bootstrap.servers", "127.0.0.1:1"),
        ("enable.auto.commit", "true"),
    ]);
    assert!(
        matches!(refused, Err(Error::Config(ConfigError::Invalid(_)))),
        "{refused:?}"
    );
}

/// A caller's iterator runs before the consumer is locked, so it may call the consumer.
#[tokio::test(flavor = "multi_thread")]
async fn caller_iterator_may_call_the_consumer() {
    let consumer = Arc::new(Consumer::new([("bootstrap.servers", "127.0.0.1:1")]).unwrap());
    let partition = Partition::new("topic", 0);
    consumer.assign([partition.clone()]).unwrap();

    let (sender, receiver) = std::sync::mpsc::channel();
    let calling = Arc::clone(&consumer);
    _ = std::thread::spawn(move || {
        let reading = Arc::clone(&calling);
        let partitions = [partition].into_iter().inspect(move |_| {
            _ = reading.paused();
        });
        _ = sender.send(calling.pause(partitions).map_err(|error| error.to_string()));
    });

    let paused = receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("pause deadlocked on the caller's iterator");
    assert_eq!(Ok(()), paused);
}

/// A completion names its event, so a second completion of an event that has ended does not
/// complete the next one, which no listener has heard of.
#[tokio::test]
async fn completion_of_an_ended_rebalance_event_changes_nothing() {
    let consumer = Consumer::new([("bootstrap.servers", "127.0.0.1:1")]).unwrap();
    let partitions = BTreeSet::from([Partition::new("topic", 0)]);
    consumer
        .shared
        .update(|state| {
            for (id, event) in [
                ConsumerEvent::PartitionsAssigned {
                    added: partitions.clone(),
                    assignment: partitions.clone(),
                },
                ConsumerEvent::PartitionsRevoked(partitions.clone()),
            ]
            .into_iter()
            .enumerate()
            {
                state.rebalance.push_back(Queued {
                    id: u64::try_from(id).unwrap(),
                    event,
                    listener: None,
                });
            }
        })
        .unwrap();

    let PollStep::Rebalance(first) = consumer.try_poll().unwrap() else {
        panic!("expected a rebalance");
    };
    let PollStep::Rebalance(again) = consumer.try_poll().unwrap() else {
        panic!("expected a rebalance");
    };
    assert!(consumer.complete_rebalance(&first).unwrap());
    assert!(!consumer.complete_rebalance(&again).unwrap());

    let PollStep::Rebalance(next) = consumer.try_poll().unwrap() else {
        panic!("expected a rebalance");
    };
    assert_eq!(&RebalanceEvent::Revoked(partitions), next.event());
}

/// With a request timeout and a retry backoff of zero, the driver still yields between its
/// batches, so that it stops when it is cancelled, also on a runtime of one thread.
#[test]
fn driver_with_zero_timeouts_stops_when_cancelled() {
    let (sender, receiver) = std::sync::mpsc::channel();
    _ = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let stopped = runtime.block_on(async {
            let mut config = ConsumerConfig::new(None);
            config.member.request_timeout = Duration::ZERO;
            config.member.retry_backoff = Duration::ZERO;
            config.member.retry_backoff_max = Duration::ZERO;
            let mut consumer = ClassicConsumer::new(config).unwrap();
            consumer
                .assign([Partition::new("topic", 0)], std::time::Instant::now())
                .unwrap();
            let shared = Arc::new(Shared::new(consumer, Duration::from_secs(1)));
            let cancel = CancellationToken::new();
            let driver = tokio::spawn(run(
                StoppedGuard(Arc::clone(&shared)),
                settings(),
                cancel.clone(),
            ));

            sleep(Duration::from_millis(50)).await;
            cancel.cancel();
            tokio::time::timeout(Duration::from_secs(5), driver).await
        });
        _ = sender.send(stopped.is_ok());
    });

    assert_eq!(
        Ok(true),
        receiver.recv_timeout(Duration::from_secs(10)),
        "the driver did not stop"
    );
}

/// A burst of requests to one connection, more than its queue holds, waits in the
/// connection's backlog rather than fail as a disconnection, which would make the consumer
/// forget its coordinator or back off from a broker.
#[tokio::test]
async fn burst_of_requests_waits_in_the_backlog() {
    let (sender, _receiver) = mpsc::channel(OUTCOME_CAPACITY);
    let mut connections = connections(sender);
    let now = Instant::now();

    // Forty consumers each ask a bootstrap broker for metadata, so forty requests go to one
    // connection, whose queue holds 32.
    for _ in 0..40 {
        let mut consumer = ClassicConsumer::new(ConsumerConfig::new(None)).unwrap();
        consumer
            .assign([Partition::new("topic", 0)], now.into_std())
            .unwrap();
        for request in take_requests(&mut consumer, now.into_std()) {
            assert!(connections.dispatch(request, now).is_ok());
        }
    }

    let flushed = connections.flush(now);
    assert!(flushed.stopped.is_empty() && flushed.dropped.is_empty());
    assert!(
        connections
            .open
            .values()
            .any(|entry| !entry.backlog.is_empty())
    );
}

/// Returns a consumer without a group that has `brokers` partitions, each led by a broker of
/// its own and positioned, so that it fetches from each broker at once.
fn fetching_from_many_brokers(brokers: i32, now: std::time::Instant) -> ClassicConsumer {
    use nisshi_sans_io::{
        MetadataResponse,
        metadata_response::{
            MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
        },
    };

    let mut consumer = ClassicConsumer::new(ConsumerConfig::new(None)).unwrap();
    let partitions = (0..brokers)
        .map(|index| Partition::new("topic", index))
        .collect::<Vec<_>>();
    consumer.assign(partitions.clone(), now).unwrap();

    let request = consumer.next_request(now).unwrap();
    let metadata = MetadataResponse::default()
        .brokers(Some(
            (0..brokers)
                .map(|node_id| {
                    MetadataResponseBroker::default()
                        .node_id(node_id)
                        .host("127.0.0.1".into())
                        .port(1)
                })
                .collect(),
        ))
        .topics(Some(vec![
            MetadataResponseTopic::default()
                .name(Some("topic".into()))
                .partitions(Some(
                    (0..brokers)
                        .map(|index| {
                            MetadataResponsePartition::default()
                                .partition_index(index)
                                .leader_id(index)
                        })
                        .collect(),
                )),
        ]));
    consumer.on_response(request.id, Ok(metadata.into()), now);
    for partition in &partitions {
        consumer.seek(partition, 0).unwrap();
    }
    consumer
}

/// A poll delivers a rebalance event, and polls the consumer, before it raises a refused
/// connection, so that it keeps the member in its group, as Kafka's poll heartbeats first.
#[tokio::test]
async fn rebalance_comes_before_a_refusal() {
    let consumer = Consumer::new([("bootstrap.servers", "127.0.0.1:1")]).unwrap();
    let partitions = BTreeSet::from([Partition::new("topic", 0)]);
    consumer
        .shared
        .update(|state| {
            state.record(
                &key(1),
                false,
                Some(Error::Tls("refused".into())),
                Instant::now(),
            );
            state.rebalance.push_back(Queued {
                id: 0,
                event: ConsumerEvent::PartitionsRevoked(partitions.clone()),
                listener: None,
            });
        })
        .unwrap();

    assert!(matches!(consumer.try_poll(), Ok(PollStep::Rebalance(_))));
}

/// Each consumer's rebalance events have ids of their own, so a handle from one consumer does
/// not complete the event of another.
#[tokio::test]
async fn rebalance_handle_of_another_consumer_changes_nothing() {
    let partitions = BTreeSet::from([Partition::new("topic", 0)]);
    let consumers = [
        Consumer::new([("bootstrap.servers", "127.0.0.1:1")]).unwrap(),
        Consumer::new([("bootstrap.servers", "127.0.0.1:1")]).unwrap(),
    ];
    for consumer in &consumers {
        consumer
            .shared
            .update(|state| {
                state.queue_rebalance(ConsumerEvent::PartitionsRevoked(partitions.clone()));
            })
            .unwrap();
    }

    let PollStep::Rebalance(first) = consumers[0].try_poll().unwrap() else {
        panic!("expected a rebalance");
    };
    assert!(!consumers[1].complete_rebalance(&first).unwrap());
    assert!(matches!(
        consumers[1].try_poll().unwrap(),
        PollStep::Rebalance(_)
    ));
    assert!(consumers[0].complete_rebalance(&first).unwrap());
}

/// Returns `count` requests of one consumer, with ids of their own, each to the bootstrap
/// brokers.
fn bootstrap_requests(count: i32, now: Instant) -> Vec<OutboundRequest> {
    let mut consumer = fetching_from_many_brokers(count, now.into_std());
    std::iter::from_fn(|| consumer.next_request(now.into_std()))
        .map(|request| OutboundRequest {
            destination: Destination::AnyBroker,
            ..request
        })
        .collect()
}

/// A request leaves a connection's backlog unsent once its deadline passes or the consumer
/// stops waiting for it, so that expired requests do not pile up while the connection is
/// busy, and a commit that the application has seen fail never reaches the broker.
#[tokio::test]
async fn backlog_drops_expired_and_abandoned_requests() {
    let (sender, _receiver) = mpsc::channel(OUTCOME_CAPACITY);
    let mut connections = connections(sender);
    let now = Instant::now();

    // The first 32 requests fill the connection's queue, so the rest wait in its backlog, and
    // the last 4 of those time out after a millisecond.
    let requests = bootstrap_requests(40, now);
    assert_eq!(40, requests.len());
    let waiting = requests[32..]
        .iter()
        .map(|request| request.id)
        .collect::<Vec<_>>();
    for (index, request) in requests.into_iter().enumerate() {
        let timeout = if index < 36 {
            Duration::from_secs(30)
        } else {
            Duration::from_millis(1)
        };
        connections
            .dispatch(OutboundRequest { timeout, ..request }, now)
            .unwrap();
    }
    let flushed = connections.flush(now);
    assert!(flushed.stopped.is_empty() && flushed.dropped.is_empty());

    // The consumer stops waiting for the first request of the backlog.
    let abandoned = waiting[0];
    connections.is_abandoned = Arc::new(move |id| *id == abandoned);
    let flushed = connections.flush(now + Duration::from_millis(10));
    assert_eq!(
        BTreeSet::from([waiting[0], waiting[4], waiting[5], waiting[6], waiting[7]]),
        flushed.dropped.into_iter().collect::<BTreeSet<_>>()
    );
    let entry = &connections.open[&ConnectionKey::Bootstrap];
    assert_eq!(3, entry.backlog.len());
    assert_eq!(35, entry.in_flight);
}

/// A connection's backlog holds at most [`MAX_BACKLOG`] requests, and refuses the next.
#[tokio::test]
async fn full_backlog_refuses_a_request() {
    let (sender, _receiver) = mpsc::channel(OUTCOME_CAPACITY);
    let mut connections = connections(sender);
    let now = Instant::now();

    let mut requests = bootstrap_requests(i32::try_from(MAX_BACKLOG).unwrap() + 1, now);
    let refused = requests.pop().unwrap();
    for request in requests {
        connections.dispatch(request, now).unwrap();
    }
    let id = refused.id;
    assert_eq!(Err(id), connections.dispatch(refused, now));
}

/// A commit or a lookup of committed offsets fails with a refusal of the coordinator or of
/// the bootstrap brokers, and not with one of another broker, such as a former partition
/// leader, which only a poll raises.
#[test]
fn group_calls_fail_only_with_failures_of_the_group() {
    let shared = Shared::new(
        ClassicConsumer::new(ConsumerConfig::new(None)).unwrap(),
        Duration::from_secs(10),
    );
    let now = Instant::now();
    let coordinator = ConnectionKey::Coordinator {
        node_id: 1,
        host: "127.0.0.1".into(),
        port: 1,
    };

    let (poll, group) = shared
        .update(|state| {
            state.record(&key(1), false, Some(Error::Tls("refused".into())), now);
            (state.refusal().is_some(), state.group_failure().is_some())
        })
        .unwrap();
    assert!(poll);
    assert!(!group);

    for group_key in [ConnectionKey::Bootstrap, coordinator] {
        let group = shared
            .update(|state| {
                state.record(&group_key, false, Some(Error::Tls("refused".into())), now);
                let group = state.group_failure().is_some();
                state.record(&group_key, true, None, now);
                group
            })
            .unwrap();
        assert!(group, "{group_key:?}");
    }
}

/// A bootstrap broker that supports no version of FindCoordinator fails the waiting commits
/// and lookups at once, as Kafka throws a non-retriable failure of the lookup to the caller,
/// until a request to the coordinator succeeds.
#[test]
fn unsupported_coordinator_lookup_fails_group_calls() {
    let shared = Shared::new(
        ClassicConsumer::new(ConsumerConfig::new(None)).unwrap(),
        Duration::from_secs(10),
    );
    let now = Instant::now();
    let unsupported = |api_key| Error::UnsupportedVersion {
        api_key,
        max_version: None,
    };

    let (group, deferred) = shared
        .update(|state| {
            state.record(
                &ConnectionKey::Bootstrap,
                false,
                Some(unsupported(FindCoordinatorRequest::KEY)),
                now,
            );
            (state.group_failure(), state.deferred.take())
        })
        .unwrap();
    assert_matches!(group, Some(Error::UnsupportedVersion { .. }));
    assert_matches!(deferred, Some(Error::UnsupportedVersion { .. }));

    let group = shared
        .update(|state| {
            state.record(
                &ConnectionKey::Coordinator {
                    node_id: 1,
                    host: "127.0.0.1".into(),
                    port: 1,
                },
                true,
                None,
                now,
            );
            state.group_failure()
        })
        .unwrap();
    assert_matches!(group, None);

    // A partition leader that supports no version of Fetch concerns only the poll.
    let group = shared
        .update(|state| {
            state.record(&key(1), false, Some(unsupported(FetchRequest::KEY)), now);
            state.group_failure()
        })
        .unwrap();
    assert_matches!(group, None);
}

/// With a request timeout of zero, a request still reaches the broker, because each request
/// has at least a millisecond, which the driver and the connection share with the consumer.
#[tokio::test]
async fn zero_request_timeout_still_reaches_the_broker() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&accepted);
    _ = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            _ = counted.fetch_add(1, Ordering::SeqCst);
            drop(stream);
        }
    });

    let consumer = Consumer::new([
        ("bootstrap.servers", address.to_string()),
        ("request.timeout.ms", "0".into()),
        ("retry.backoff.ms", "0".into()),
        ("retry.backoff.max.ms", "0".into()),
    ])
    .unwrap();
    consumer.assign([Partition::new("topic", 0)]).unwrap();

    sleep(Duration::from_millis(500)).await;
    assert!(accepted.load(Ordering::SeqCst) > 0);
}

/// A coordinator lookup that failed for want of a common version stops failing the commits
/// and lookups once the refusal lifetime passes without another such failure, such as after
/// the broker was upgraded.
#[test]
fn unsupported_coordinator_lookup_ends_after_the_refusal_lifetime() {
    let lifetime = Duration::from_secs(10);
    let shared = Shared::new(
        ClassicConsumer::new(ConsumerConfig::new(None)).unwrap(),
        lifetime,
    );

    let group = shared
        .update(|state| {
            state.record(
                &ConnectionKey::Bootstrap,
                false,
                Some(Error::UnsupportedVersion {
                    api_key: FindCoordinatorRequest::KEY,
                    max_version: None,
                }),
                Instant::now() - lifetime,
            );
            state.group_failure()
        })
        .unwrap();
    assert_matches!(group, None);
}

/// A poll against a silent broker waits for its timeout without waking the driver at each
/// wake of its own: the driver wakes the waiting calls only when its step changes what they
/// check.
#[tokio::test]
async fn idle_poll_does_not_wake_itself() {
    let port = silent_port().await;
    let consumer = Consumer::new([("bootstrap.servers", format!("127.0.0.1:{port}"))]).unwrap();
    consumer.assign([Partition::new("topic", 0)]).unwrap();
    // The driver sends the Metadata request that the broker never answers.
    sleep(Duration::from_millis(100)).await;

    let before = consumer.shared.changes.seen();
    assert!(
        consumer
            .poll(Duration::from_millis(50))
            .await
            .unwrap()
            .is_empty()
    );
    let wakes = consumer.shared.changes.seen().wrapping_sub(before);
    assert!(wakes < 10, "the poll woke {wakes} times");
}
