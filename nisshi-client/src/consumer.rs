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

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use nisshi_sans_io::{
    ApiKey as _, Frame, FrameInput, Header, HeartbeatRequest, MetadataResponse,
    consumer::{GroupConsumer, MemberAssignment},
};
use nisshi_service::routable_max_version;
use rama::{Layer, Service, extensions::Extensions};
use tokio::time::sleep;
use tracing::debug;

#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConsumerGroupLayer {
    group_id: String,
    topics: Vec<String>,
    metadata: MetadataResponse,
    rebalance_timeout: Option<Duration>,
    session_timeout: Option<Duration>,
    heartbeat_interval: Option<Duration>,
}

impl ConsumerGroupLayer {
    pub fn new(
        group_id: impl Into<String>,
        topics: impl IntoIterator<Item = impl Into<String>>,
        metadata: MetadataResponse,
    ) -> Self {
        Self {
            group_id: group_id.into(),
            topics: topics.into_iter().map(Into::into).collect(),
            metadata,
            rebalance_timeout: None,
            session_timeout: None,
            heartbeat_interval: None,
        }
    }

    /// Sets the rebalance timeout that each JoinGroup carries: how long the coordinator waits
    /// for every member to rejoin. `None` sends 60 s.
    ///
    /// When the layer sends through this crate's connection pool, the client stops waiting for a
    /// JoinGroup answer after the longer of the request timeout and
    /// [`max_request_wait`][`crate::Builder::max_request_wait`] plus a margin. A longer
    /// rebalance timeout lets the coordinator hold a JoinGroup after the client stops waiting.
    pub fn rebalance_timeout(self, rebalance_timeout: Option<Duration>) -> Self {
        Self {
            rebalance_timeout,
            ..self
        }
    }

    /// Sets the session timeout that each JoinGroup carries: how long the coordinator keeps the
    /// member without a Heartbeat. `None` sends 10 s.
    pub fn session_timeout(self, session_timeout: Option<Duration>) -> Self {
        Self {
            session_timeout,
            ..self
        }
    }

    /// Sets how long the service waits after each SyncGroup or Heartbeat reply before it sends
    /// the next Heartbeat. `None` waits a third of the session timeout, in whole milliseconds.
    ///
    /// Kafka's Java consumer waits `heartbeat.interval.ms`, 3 s by default, whatever its
    /// session timeout. Set 3 s here to heartbeat at that pace. The Java consumer also rejects
    /// an interval that is not below the session timeout. This layer accepts it, and the
    /// coordinator then removes the member when its session expires.
    pub fn heartbeat_interval(self, heartbeat_interval: Option<Duration>) -> Self {
        Self {
            heartbeat_interval,
            ..self
        }
    }
}

impl<S> Layer<S> for ConsumerGroupLayer {
    type Service = ConsumerGroupService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        let consumer = GroupConsumer::builder(self.group_id.clone())
            .topics(self.topics.clone())
            .metadata(self.metadata.clone())
            .rebalance_timeout(self.rebalance_timeout)
            .session_timeout(self.session_timeout)
            .on_assignment(Some(Arc::new(
                |group: String, assignment: MemberAssignment| debug!(group, %assignment),
            )))
            .build();

        let heartbeat_interval = self
            .heartbeat_interval
            .unwrap_or_else(|| third_in_whole_millis(consumer.session_timeout()));

        let consumer = Arc::new(Mutex::new(consumer));

        Self::Service {
            inner,
            consumer,
            heartbeat_interval,
            extensions: Extensions::default(),
        }
    }
}

/// Returns a third of `session_timeout`, rounded down to a whole millisecond, as Kafka counts
/// its heartbeat interval.
fn third_in_whole_millis(session_timeout: Duration) -> Duration {
    Duration::from_millis(u64::try_from(session_timeout.as_millis() / 3).unwrap_or(u64::MAX))
}

#[derive(Clone)]
pub struct ConsumerGroupService<S> {
    inner: S,
    consumer: Arc<Mutex<GroupConsumer>>,
    heartbeat_interval: Duration,
    extensions: Extensions,
}

impl<S> fmt::Debug for ConsumerGroupService<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(ConsumerGroupService)).finish()
    }
}

impl<S> Service<()> for ConsumerGroupService<S>
where
    S: Service<FrameInput, Output = Frame>,
    S::Error:
        From<nisshi_sans_io::Error> + for<'a> From<PoisonError<MutexGuard<'a, GroupConsumer>>>,
{
    type Output = ();

    type Error = S::Error;

    async fn serve(&self, _: ()) -> Result<Self::Output, Self::Error> {
        let mut input = None;

        loop {
            debug!(?input);

            let body =
                self.consumer
                    .lock()
                    .map_err(Self::Error::from)
                    .and_then(|mut consumer| {
                        consumer
                            .next_action(input)
                            .inspect(|next_action| debug!(?next_action))
                            .map_err(Into::into)
                    })?;

            // Only a Heartbeat waits. A rejoin after a Heartbeat error goes at once, as the Java
            // consumer's does, because the group's rebalance is already waiting for it.
            let api_key = body.api_key();
            if api_key == HeartbeatRequest::KEY {
                sleep(self.heartbeat_interval).await;
            }

            let next_action = FrameInput {
                frame: Frame {
                    size: 0,
                    header: Header::Request {
                        api_key,
                        api_version: routable_max_version(api_key).unwrap_or_default(),
                        correlation_id: 0,
                        client_id: Some(env!("CARGO_PKG_NAME").into()),
                    },
                    body,
                },
                extensions: self.extensions.clone(),
            };

            input = self
                .inner
                .serve(next_action)
                .await
                .map(|frame| frame.body)
                .inspect(|input| debug!(input.api_name = input.api_name()))
                .map(Some)?;
        }
    }
}
