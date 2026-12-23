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

#[allow(deprecated)]
use nisshi_sans_io::{
    ApiKey as _, Frame, FrameInput, Header, HeartbeatRequest, MetadataResponse,
    consumer::{GroupConsumer, MemberAssignment},
};
use nisshi_service::routable_max_version;
use rama::{Layer, Service, extensions::Extensions};
use tokio::time::sleep;
use tracing::debug;

/// Configures a consumer group and its heartbeats.
///
/// The service needs a Tokio runtime with time enabled, even with a custom inner service.
/// Without a timer, the first heartbeat wait panics.
///
/// The service rejects either JoinGroup timeout before sending a request if the number of
/// whole milliseconds exceeds [`i32::MAX`].
#[derive(Clone, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[deprecated(
    note = "use `nisshi_sans_io::consumer::member::ClassicGroupMember`, which behaves as Kafka's consumer"
)]
pub struct ConsumerGroupLayer {
    group_id: String,
    topics: Vec<String>,
    metadata: MetadataResponse,
    rebalance_timeout: Option<Duration>,
    session_timeout: Option<Duration>,
    heartbeat_interval: Option<Duration>,
}

#[allow(deprecated)]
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

    /// Sets the rebalance timeout this member requests in JoinGroup. `None` sends 60 s.
    ///
    /// With the defaults, the connection pool waits 65 s for a JoinGroup reply. See
    /// [`crate::Builder::request_timeout`] for how the pool caps the wait. The coordinator
    /// can still be waiting for members to rejoin when the pool times out.
    pub fn rebalance_timeout(self, rebalance_timeout: Option<Duration>) -> Self {
        Self {
            rebalance_timeout,
            ..self
        }
    }

    /// Sets the session timeout this member requests in JoinGroup. `None` sends 10 s.
    ///
    /// Nisshi stores this timeout when `JoinGroup` adds or updates the member. Older brokers
    /// and members without a stored timeout still use the group timeout. In either case,
    /// keep the [heartbeat interval][Self::heartbeat_interval] below the group timeout
    /// even if this member requests a longer session.
    pub fn session_timeout(self, session_timeout: Option<Duration>) -> Self {
        Self {
            session_timeout,
            ..self
        }
    }

    /// Sets the heartbeat interval. The service waits this long after a successful SyncGroup
    /// or Heartbeat reply before sending the next Heartbeat. `None` waits a third of the
    /// requested session timeout, rounded down to whole milliseconds.
    ///
    /// [Kafka's Java consumer] starts the interval when it sends a Heartbeat. This service
    /// waits for the reply before starting the interval to avoid sending heartbeats back to
    /// back after a slow reply. A 1 s reply and a 3 s interval put sends 4 s apart.
    ///
    /// Before joining, the service rejects an interval at or above the requested session
    /// timeout in whole milliseconds. Leave time for the reply within the session and for
    /// both a Heartbeat and a JoinGroup within the group's rebalance timeout.
    ///
    /// [Kafka's Java consumer]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Heartbeat.java#L79-L107
    pub fn heartbeat_interval(self, heartbeat_interval: Option<Duration>) -> Self {
        Self {
            heartbeat_interval,
            ..self
        }
    }
}

#[allow(deprecated)]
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
#[deprecated(
    note = "use `nisshi_sans_io::consumer::member::ClassicGroupMember`, which behaves as Kafka's consumer"
)]
#[allow(deprecated)]
pub struct ConsumerGroupService<S> {
    inner: S,
    consumer: Arc<Mutex<GroupConsumer>>,
    heartbeat_interval: Duration,
    extensions: Extensions,
}

#[allow(deprecated)]
impl<S> fmt::Debug for ConsumerGroupService<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(ConsumerGroupService)).finish()
    }
}

#[allow(deprecated)]
impl<S> Service<()> for ConsumerGroupService<S>
where
    S: Service<FrameInput, Output = Frame>,
    S::Error:
        From<nisshi_sans_io::Error> + for<'a> From<PoisonError<MutexGuard<'a, GroupConsumer>>>,
{
    type Output = ();

    type Error = S::Error;

    async fn serve(&self, _: ()) -> Result<Self::Output, Self::Error> {
        if self.heartbeat_interval.as_millis()
            >= self.consumer.lock()?.session_timeout().as_millis()
        {
            return Err(nisshi_sans_io::Error::Message(
                "heartbeat interval must be shorter than the session timeout".into(),
            )
            .into());
        }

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

            // After REBALANCE_IN_PROGRESS, delaying JoinGroup would use up time the
            // member has left to rejoin.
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
