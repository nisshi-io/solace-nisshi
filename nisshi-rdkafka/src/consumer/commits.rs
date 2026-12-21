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

//! The commits whose callbacks have not run yet.

use std::{
    collections::{BTreeMap, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Mutex, MutexGuard, PoisonError},
};

use tokio::task::JoinHandle;
use tracing::error;

use super::gate::{Entry, Gate};
use crate::{
    client::{Client, ClientContext},
    error::{KafkaError, KafkaResult},
    topic_partition_list::TopicPartitionList,
};

/// The commits of a consumer, synchronous and asynchronous, in the order of the calls, until
/// their callbacks run.
///
/// Kafka's Java consumer runs the callback of an asynchronous commit inside a later call of
/// the application, in the order of the commits, and a synchronous commit first runs the
/// callbacks of the earlier ones ([`ConsumerCoordinator`]). rust-rdkafka also calls the
/// callback for a synchronous commit, so a synchronous commit takes its place in the same
/// queue, and its callback runs in that place. Running the callbacks here, on the threads of
/// the application, keeps them in order, and keeps a callback that blocks off the threads
/// that run the consumers' drivers.
///
/// [`ConsumerCoordinator`]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1101-L1127
#[derive(Debug, Default)]
pub(super) struct Commits {
    pending: Mutex<Queue>,
    /// Held while a thread runs callbacks, so that they run one at a time, in order.
    serving: Gate,
}

/// The commits whose callbacks have not run, how many commits the queue took, and the outcome
/// of each synchronous commit whose callback ran before its own call read it.
#[derive(Debug, Default)]
struct Queue {
    commits: VecDeque<Pending>,
    pushed: u64,
    synchronous_outcomes: BTreeMap<u64, KafkaResult<()>>,
}

/// A commit, and the offsets that its callback receives.
#[derive(Debug)]
struct Pending {
    /// The position of the commit among the commits of the consumer, from 1.
    number: u64,
    outcome: JoinHandle<KafkaResult<()>>,
    offsets: TopicPartitionList,
    /// Whether a synchronous commit waits for the outcome, which the queue then keeps for it.
    synchronous: bool,
}

/// Which callbacks [`Commits::serve`] runs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Serve {
    /// Runs the callbacks of the commits that ended, up to the first that has not, or the
    /// first synchronous commit, whose own call runs its callback. Inside a callback, and
    /// while another thread runs callbacks, it runs none.
    Ended,
    /// Waits for each commit up to the commit with this number, and runs its callback, also
    /// inside a callback.
    Through(u64),
}

impl Commits {
    /// Adds a commit whose task returns its outcome, behind the commits before it, and returns
    /// its number. The queue keeps the outcome of a `synchronous` commit for
    /// [`Commits::take_synchronous_outcome`].
    pub(super) fn push(
        &self,
        outcome: JoinHandle<KafkaResult<()>>,
        offsets: TopicPartitionList,
        synchronous: bool,
    ) -> u64 {
        let mut queue = self.queue();
        queue.pushed += 1;
        let number = queue.pushed;
        queue.commits.push_back(Pending {
            number,
            outcome,
            offsets,
            synchronous,
        });
        number
    }

    /// Returns the number of the last commit that the queue took.
    pub(super) fn last_number(&self) -> u64 {
        self.queue().pushed
    }

    /// Returns how many commits wait for their callbacks.
    pub(super) fn len(&self) -> usize {
        self.queue().commits.len()
    }

    /// Returns whether no commit waits for its callback.
    pub(super) fn is_empty(&self) -> bool {
        self.queue().commits.is_empty()
    }

    /// Returns whether the calling thread runs callbacks of this queue.
    pub(super) fn serving_here(&self) -> bool {
        self.serving.held_here()
    }

    /// Takes the outcome of the synchronous commit `number`, once its callback has run.
    pub(super) fn take_synchronous_outcome(&self, number: u64) -> Option<KafkaResult<()>> {
        self.queue().synchronous_outcomes.remove(&number)
    }

    /// Runs `callback` for the commits at the front, in their order, as `serve` says.
    ///
    /// With [`Serve::Through`], a callback may commit synchronously on the same thread: that
    /// call runs the callbacks behind this one up to its own, before this call goes on. A
    /// panic of `callback` is logged, not raised, because the call that serves it, such as a
    /// poll, did not make the commit.
    pub(super) fn serve<C: ClientContext>(
        &self,
        client: &Client<C>,
        serve: Serve,
        mut callback: impl FnMut(KafkaResult<()>, &TopicPartitionList),
    ) {
        // A callback that commits asynchronously, or polls, leaves the callbacks behind its
        // own to the call that runs it, so that a chain of such commits can't nest callbacks
        // until the stack overflows.
        let (_serving, last) = match serve {
            Serve::Ended => match self.serving.try_enter() {
                Some(entry @ Entry::Took(_)) => (entry, self.last_number()),
                Some(Entry::Again) | None => return,
            },
            Serve::Through(number) => (self.serving.enter(), number),
        };

        while let Some(Pending {
            number,
            outcome,
            offsets,
            synchronous,
        }) = self.next(serve, last)
        {
            let outcome = client
                .block_on(outcome)
                .and_then(|joined| joined.unwrap_or(Err(KafkaError::Canceled)));
            if synchronous {
                _ = self
                    .queue()
                    .synchronous_outcomes
                    .insert(number, outcome.clone());
            }
            if catch_unwind(AssertUnwindSafe(|| callback(outcome, &offsets))).is_err() {
                error!("commit_callback panicked");
            }
        }
    }

    /// Takes the commit at the front, up to the commit numbered `last`, when it ended or
    /// `serve` waits for it.
    fn next(&self, serve: Serve, last: u64) -> Option<Pending> {
        let mut queue = self.queue();
        let front = queue.commits.front()?;
        let ready = match serve {
            Serve::Ended => !front.synchronous && front.outcome.is_finished(),
            Serve::Through(_) => true,
        };
        if front.number <= last && ready {
            queue.commits.pop_front()
        } else {
            None
        }
    }

    /// Locks the queue, also after a panic of a holder: the queue stays valid whatever a
    /// panic interrupts.
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.pending.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, mpsc},
        thread,
        time::Duration,
    };

    use tokio::sync::oneshot;

    use super::*;
    use crate::consumer::DefaultConsumerContext;

    #[test]
    fn serving_through_a_commit_leaves_a_commit_made_during_the_call_to_a_later_call() {
        let client = Client::new(Arc::new(DefaultConsumerContext)).unwrap();
        let commits = Arc::new(Commits::default());
        _ = commits.push(
            client.spawn(async { Ok(()) }),
            TopicPartitionList::new(),
            false,
        );

        // The commit that the callback makes never ends while the test runs.
        let (_running, ended) = oneshot::channel::<()>();
        let (done, finished) = mpsc::channel();
        drop(thread::spawn(move || {
            let mut ended = Some(ended);
            let mut served = 0;
            let last = commits.last_number();
            commits.serve(&client, Serve::Through(last), |_, _| {
                served += 1;
                if let Some(ended) = ended.take() {
                    let outcome = client.spawn(async move {
                        _ = ended.await;
                        Ok(())
                    });
                    _ = commits.push(outcome, TopicPartitionList::new(), false);
                }
            });
            _ = done.send(served);
        }));

        assert_eq!(
            Ok(1),
            finished.recv_timeout(Duration::from_secs(5)),
            "the serve waited for a commit made after it started"
        );
    }
}
