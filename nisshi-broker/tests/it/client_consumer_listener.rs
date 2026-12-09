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

//! The rebalance listener of `nisshi_client::Consumer`, against the broker over TCP, on the
//! memory engine: the order of its callbacks, what it can do with the consumer, and a poll
//! that the application drops while it runs.

use std::{
    assert_matches,
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use nisshi_client::{
    Consumer,
    consumer::{NoRebalanceListener, Partition, RebalanceEvent, RebalanceListener},
};
use tokio::{
    net::TcpStream,
    time::{Instant, sleep, timeout},
};

use crate::{
    client_consumer::{
        POLL, TEST_TIMEOUT, config, create_topic, flatten, partitions, produce_to_each,
    },
    common::{alphanumeric_string, init_tracing, wire::spawn_broker},
};

/// A listener that records each callback, and does what the test asks of it.
#[derive(Clone, Debug, Default)]
struct Recorder {
    events: Arc<Mutex<Vec<RebalanceEvent>>>,
    /// The outcome of each commit in `on_partitions_revoked`.
    commits: Arc<Mutex<Vec<Result<(), String>>>>,
    commit_on_revoke: bool,
    /// The offset that `on_partitions_assigned` seeks each partition to.
    seek_on_assign: Option<i64>,
    /// The calls of `on_partitions_revoked` with partitions that never return.
    hanging_revokes: Arc<AtomicUsize>,
}

impl Recorder {
    fn events(&self) -> Vec<RebalanceEvent> {
        self.events
            .lock()
            .expect("the test does not panic while it holds the lock")
            .clone()
    }

    fn commits(&self) -> Vec<Result<(), String>> {
        self.commits
            .lock()
            .expect("the test does not panic while it holds the lock")
            .clone()
    }

    fn record(&self, event: RebalanceEvent) {
        self.events
            .lock()
            .expect("the test does not panic while it holds the lock")
            .push(event);
    }
}

#[async_trait]
impl RebalanceListener for Recorder {
    async fn on_partitions_revoked(&self, consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        self.record(RebalanceEvent::Revoked(partitions.clone()));

        if partitions.is_empty() {
            return;
        }

        if self
            .hanging_revokes
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |hanging| {
                hanging.checked_sub(1)
            })
            .is_ok()
        {
            std::future::pending::<()>().await;
        }

        if self.commit_on_revoke {
            let outcome = consumer
                .commit_sync(None, None)
                .await
                .map_err(|error| error.to_string());
            self.commits
                .lock()
                .expect("the test does not panic while it holds the lock")
                .push(outcome);
        }
    }

    async fn on_partitions_assigned(&self, consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        self.record(RebalanceEvent::Assigned(partitions.clone()));

        if let Some(offset) = self.seek_on_assign {
            for partition in partitions {
                consumer
                    .seek(partition, offset)
                    .expect("the consumer owns the partitions that it receives");
            }
        }
    }

    async fn on_partitions_lost(&self, _consumer: &Consumer, partitions: &BTreeSet<Partition>) {
        self.record(RebalanceEvent::Lost(partitions.clone()));
    }
}

/// Polls `consumer` until `done` holds, and fails after the test's timeout.
async fn poll_until(consumer: &Consumer, done: impl Fn(&Consumer) -> bool) -> Result<()> {
    timeout(TEST_TIMEOUT, async {
        while !done(consumer) {
            _ = consumer.poll(POLL).await?;
        }
        Ok(())
    })
    .await?
}

fn owns(consumer: &Consumer, count: usize) -> bool {
    consumer
        .assignment()
        .is_ok_and(|assignment| assignment.len() == count)
}

/// A topic of four partitions, with five records in each, and a group to consume it.
struct Topic {
    broker: crate::common::wire::RunningBroker,
    name: String,
    group: String,
    all: BTreeSet<Partition>,
}

async fn topic() -> Result<Topic> {
    let broker = spawn_broker(None).await?;
    let name = alphanumeric_string(15);
    create_topic(&mut TcpStream::connect(broker.addr).await?, &name, 4).await?;
    let all = partitions(&name, 4);
    _ = flatten(&produce_to_each(&broker, &all, 5).await?);

    Ok(Topic {
        broker,
        group: alphanumeric_string(15),
        name,
        all: all.into_iter().collect(),
    })
}

impl Topic {
    fn consumer(&self, listener: impl RebalanceListener + 'static) -> Result<Consumer> {
        let consumer = Consumer::new(config(&self.broker, Some(&self.group)))?;
        consumer.subscribe([self.name.clone()], listener)?;
        Ok(consumer)
    }
}

/// Kafka's eager protocol, which the default assignors use, revokes every partition before the
/// member rejoins, and then assigns the new ones. The first join revokes nothing, and calls no
/// listener for it, as Kafka's [`onJoinPrepare`] skips a member without a generation.
///
/// [`onJoinPrepare`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L773-L783
#[tokio::test]
async fn listener_sees_revoke_then_assign_in_order_with_the_moved_partitions() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder::default();
    let first = topic.consumer(listener.clone())?;
    poll_until(&first, |consumer| owns(consumer, 4)).await?;

    let second = topic.consumer(NoRebalanceListener)?;
    timeout(TEST_TIMEOUT, async {
        while !owns(&first, 2) || !owns(&second, 2) {
            _ = first.poll(POLL).await?;
            _ = second.poll(POLL).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    assert_eq!(
        vec![
            RebalanceEvent::Assigned(topic.all.clone()),
            RebalanceEvent::Revoked(topic.all.clone()),
            RebalanceEvent::Assigned(first.assignment()?),
        ],
        listener.events()
    );

    second.close(Duration::from_secs(5)).await?;
    first.close(Duration::from_secs(5)).await?;
    Ok(())
}

#[tokio::test]
async fn seek_in_on_partitions_assigned_sets_the_first_fetched_offset() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let consumer = topic.consumer(Recorder {
        seek_on_assign: Some(3),
        ..Recorder::default()
    })?;

    let mut consumed = Vec::new();
    timeout(TEST_TIMEOUT, async {
        while consumed.len() < 8 {
            consumed.extend(consumer.poll(POLL).await?);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    for _ in 0..3 {
        consumed.extend(consumer.poll(POLL).await?);
    }

    let offsets = consumed
        .iter()
        .map(|record| (record.partition, record.offset))
        .collect::<BTreeSet<_>>();
    let expected = (0..4)
        .flat_map(|partition| [(partition, 3), (partition, 4)])
        .collect::<BTreeSet<_>>();
    assert_eq!(expected, offsets);
    assert_eq!(8, consumed.len());

    consumer.close(Duration::from_secs(5)).await?;
    Ok(())
}

/// The second consumer owns every partition well before the session timeout of the first,
/// so the first left the group.
#[tokio::test]
async fn unsubscribe_runs_revoke_listener_and_leaves_group() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder::default();
    let first = topic.consumer(listener.clone())?;
    let second = topic.consumer(NoRebalanceListener)?;
    timeout(TEST_TIMEOUT, async {
        while !owns(&first, 2) || !owns(&second, 2) {
            _ = first.poll(POLL).await?;
            _ = second.poll(POLL).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let owned = first.assignment()?;

    let unsubscribed_at = Instant::now();
    first.unsubscribe().await?;
    assert_eq!(
        Some(&RebalanceEvent::Revoked(owned)),
        listener.events().last()
    );
    assert!(first.assignment()?.is_empty());

    poll_until(&second, |consumer| owns(consumer, 4)).await?;
    assert!(
        unsubscribed_at.elapsed() < Duration::from_secs(5),
        "{:?}",
        unsubscribed_at.elapsed()
    );

    second.close(Duration::from_secs(5)).await?;
    first.close(Duration::from_secs(5)).await?;
    Ok(())
}

#[tokio::test]
async fn enforce_rebalance_reruns_listener() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder::default();
    let consumer = topic.consumer(listener.clone())?;
    poll_until(&consumer, |consumer| owns(consumer, 4)).await?;
    let before = listener.events().len();

    consumer.enforce_rebalance(Some("test".into()))?;
    let rebalanced = listener.clone();
    poll_until(&consumer, move |_| rebalanced.events().len() >= before + 2).await?;

    assert_eq!(
        vec![
            RebalanceEvent::Revoked(topic.all.clone()),
            RebalanceEvent::Assigned(topic.all.clone()),
        ],
        listener.events()[before..before + 2]
    );

    consumer.close(Duration::from_secs(5)).await?;
    Ok(())
}

#[tokio::test]
async fn listener_commits_synchronously_when_partitions_are_revoked() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder {
        commit_on_revoke: true,
        ..Recorder::default()
    };
    let first = topic.consumer(listener.clone())?;

    // The first consumer reads every record and commits nothing itself.
    let mut consumed = Vec::new();
    timeout(TEST_TIMEOUT, async {
        while consumed.len() < 20 {
            consumed.extend(first.poll(POLL).await?);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    let second = topic.consumer(NoRebalanceListener)?;
    let mut second_consumed = Vec::new();
    timeout(TEST_TIMEOUT, async {
        while !owns(&first, 2) || !owns(&second, 2) {
            _ = first.poll(POLL).await?;
            second_consumed.extend(second.poll(POLL).await?);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    for _ in 0..3 {
        second_consumed.extend(second.poll(POLL).await?);
    }

    assert_matches!(listener.commits().first(), Some(Ok(())));

    // The second consumer starts each of its partitions at the offset that the listener
    // committed, so it reads nothing.
    assert!(second_consumed.is_empty(), "{second_consumed:?}");

    second.close(Duration::from_secs(5)).await?;
    first.close(Duration::from_secs(5)).await?;
    Ok(())
}

/// Kafka's close calls the listener before it marks the consumer closed, so the listener's
/// commit succeeds.
#[tokio::test]
async fn listener_commits_while_the_consumer_closes() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder {
        commit_on_revoke: true,
        ..Recorder::default()
    };
    let consumer = topic.consumer(listener.clone())?;
    let mut consumed = Vec::new();
    timeout(TEST_TIMEOUT, async {
        while consumed.len() < 20 {
            consumed.extend(consumer.poll(POLL).await?);
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;

    consumer.close(Duration::from_secs(5)).await?;
    assert_eq!(vec![Ok(())], listener.commits());

    let other = Consumer::new(config(&topic.broker, Some(&topic.group)))?;
    let committed = other.committed(topic.all.clone(), None).await?;
    for partition in &topic.all {
        assert_eq!(
            Some(5),
            committed
                .get(partition)
                .and_then(|offset| offset.as_ref().map(|offset| offset.offset)),
            "{partition}"
        );
    }
    other.close(Duration::from_secs(5)).await?;
    Ok(())
}

/// The application drops the poll while the listener runs, as a `select!` or a timeout does.
/// The next poll runs the listener again, and the rebalance goes on: the second consumer owns
/// its partitions long before `max.poll.interval.ms`, the rebalance timeout.
#[tokio::test]
async fn poll_dropped_inside_revoke_listener_still_completes_the_rebalance() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder {
        hanging_revokes: Arc::new(AtomicUsize::new(1)),
        ..Recorder::default()
    };
    let first = topic.consumer(listener.clone())?;
    poll_until(&first, |consumer| owns(consumer, 4)).await?;

    let second = topic.consumer(NoRebalanceListener)?;
    let joined_at = Instant::now();
    timeout(Duration::from_secs(10), async {
        while !owns(&first, 2) || !owns(&second, 2) {
            // A poll that the listener holds ends here, and the next one starts over.
            _ = timeout(Duration::from_millis(300), first.poll(POLL)).await;
            _ = second.poll(POLL).await?;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await
    .map_err(|_| anyhow!("the rebalance did not end after {:?}", joined_at.elapsed()))??;

    let revocations = listener
        .events()
        .iter()
        .filter(|event| **event == RebalanceEvent::Revoked(topic.all.clone()))
        .count();
    assert_eq!(2, revocations);

    second.close(Duration::from_secs(5)).await?;
    first.close(Duration::from_secs(5)).await?;
    Ok(())
}

/// A consumer that does not poll within `max.poll.interval.ms` leaves the group, and its next
/// poll reports its partitions as lost.
#[tokio::test]
async fn partitions_are_lost_after_the_poll_interval_expires() -> Result<()> {
    let _guard = init_tracing()?;
    let topic = topic().await?;

    let listener = Recorder::default();
    let consumer = Consumer::new(
        config(&topic.broker, Some(&topic.group))
            .into_iter()
            .filter(|(key, _)| key != "max.poll.interval.ms")
            .chain([("max.poll.interval.ms".to_owned(), "1000".to_owned())]),
    )?;
    consumer.subscribe([topic.name.clone()], listener.clone())?;
    poll_until(&consumer, |consumer| owns(consumer, 4)).await?;

    sleep(Duration::from_secs(3)).await;
    let lost = listener.clone();
    poll_until(&consumer, move |_| {
        lost.events()
            .iter()
            .any(|event| matches!(event, RebalanceEvent::Lost(_)))
    })
    .await?;

    assert!(
        listener
            .events()
            .contains(&RebalanceEvent::Lost(topic.all.clone())),
        "{:?}",
        listener.events()
    );

    consumer.close(Duration::from_secs(5)).await?;
    Ok(())
}
