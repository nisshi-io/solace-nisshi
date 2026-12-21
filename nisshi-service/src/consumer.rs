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
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

#[allow(deprecated)]
use nisshi_sans_io::{
    Body, ErrorCode, Frame, FrameInput, Header, MetadataResponse,
    consumer::{DynConsumerAssignment, GroupConsumer, MemberAssignment},
};
use rama::{Layer, Service, extensions::Extensions};
use tokio::time::sleep;
use tracing::debug;

#[derive(Clone, Default)]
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
    on_assignment: Option<Arc<DynConsumerAssignment>>,
}

#[allow(deprecated)]
impl fmt::Debug for ConsumerGroupLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(ConsumerGroupLayer))
            .field("group_id", &self.group_id)
            .field("topics", &self.topics)
            .field("metadata", &self.metadata)
            .field("rebalance_timeout", &self.rebalance_timeout)
            .field("session_timeout", &self.session_timeout)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .finish_non_exhaustive()
    }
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
            rebalance_timeout: Default::default(),
            session_timeout: Default::default(),
            heartbeat_interval: Default::default(),
            on_assignment: Default::default(),
        }
    }

    pub fn rebalance_timeout(self, rebalance_timeout: Option<Duration>) -> Self {
        Self {
            rebalance_timeout,
            ..self
        }
    }

    pub fn session_timeout(self, session_timeout: Option<Duration>) -> Self {
        Self {
            session_timeout,
            ..self
        }
    }

    /// Sets the wait after a successful Heartbeat reply. `None` uses a third of the session
    /// timeout. The service returns errors immediately so the member can rejoin in time.
    ///
    /// As in [Kafka], the interval must be shorter than the session timeout in milliseconds.
    /// The service rejects an invalid interval before it sends JoinGroup.
    ///
    /// [Kafka]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Heartbeat.java#L45-L48
    pub fn heartbeat_interval(self, heartbeat_interval: Option<Duration>) -> Self {
        Self {
            heartbeat_interval,
            ..self
        }
    }

    pub fn on_assignment(
        self,
        on_assignment: impl Fn(String, MemberAssignment) + 'static + Send + Sync,
    ) -> Self {
        Self {
            on_assignment: Some(Arc::new(on_assignment)),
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
            .on_assignment(self.on_assignment.clone())
            .build();
        let heartbeat_interval = self
            .heartbeat_interval
            .unwrap_or_else(|| consumer.session_timeout() / 3);

        Self::Service {
            inner,
            consumer: Arc::new(Mutex::new(consumer)),
            heartbeat_interval,
            heartbeats: Default::default(),
            extensions: Extensions::default(),
        }
    }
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
    heartbeats: Arc<Mutex<Option<usize>>>,
    extensions: Extensions,
}

#[allow(deprecated)]
impl<S> ConsumerGroupService<S> {
    pub fn is_leader(&self) -> Result<bool, crate::Error> {
        self.consumer
            .lock()
            .map(|consumer| consumer.is_leader())
            .map_err(Into::into)
    }

    pub fn stable_heartbeat_count(&self) -> Result<Option<usize>, crate::Error> {
        self.heartbeats
            .lock()
            .map(|heartbeats| heartbeats.as_ref().cloned())
            .map_err(Into::into)
    }

    pub fn member_assignment(&self) -> Result<Option<MemberAssignment>, crate::Error> {
        self.consumer
            .lock()
            .map(|consumer| consumer.member_assignment().cloned())
            .map_err(Into::into)
    }

    pub fn rebalance_timeout(&self) -> Result<Duration, crate::Error> {
        self.consumer
            .lock()
            .map(|consumer| consumer.rebalance_timeout())
            .map_err(Into::into)
    }

    pub fn session_timeout(&self) -> Result<Duration, crate::Error> {
        self.consumer
            .lock()
            .map(|consumer| consumer.session_timeout())
            .map_err(Into::into)
    }

    pub fn errors(self) -> Result<BTreeMap<ErrorCode, u64>, crate::Error> {
        self.consumer
            .lock()
            .map_err(Into::into)
            .and_then(|consumer| consumer.errors().map_err(Into::into))
    }
}

#[allow(deprecated)]
impl<S> fmt::Debug for ConsumerGroupService<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(ConsumerGroupService)).finish()
    }
}

#[allow(deprecated)]
impl<S> Service<Option<Body>> for ConsumerGroupService<S>
where
    S: Service<FrameInput, Output = Frame>,
    S::Error: From<nisshi_sans_io::Error>
        + for<'a> From<PoisonError<MutexGuard<'a, GroupConsumer>>>
        + for<'a> From<PoisonError<MutexGuard<'a, Option<usize>>>>,
{
    type Output = Body;

    type Error = S::Error;

    async fn serve(&self, input: Option<Body>) -> Result<Self::Output, Self::Error> {
        let frame = self
            .consumer
            .lock()
            .map_err(Self::Error::from)
            .and_then(|mut consumer| {
                if self.heartbeat_interval.as_millis() >= consumer.session_timeout().as_millis() {
                    return Err(nisshi_sans_io::Error::Message(
                        "heartbeat interval must be shorter than the session timeout".into(),
                    )
                    .into());
                }

                consumer
                    .next_action(input)
                    .inspect(|next_action| debug!(?next_action))
                    .map_err(Into::into)
            })
            .map(|body| {
                let api_key = body.api_key();
                let api_version = crate::routable_max_version(api_key).unwrap_or_default();

                Frame {
                    size: 0,
                    header: Header::Request {
                        api_key,
                        api_version,
                        correlation_id: 0,
                        client_id: Some(env!("CARGO_PKG_NAME").into()),
                    },
                    body,
                }
            })?;

        let output = self
            .inner
            .serve(FrameInput {
                frame,
                extensions: self.extensions.clone(),
            })
            .await
            .map(|frame| frame.body)
            .inspect(|input| debug!(input.api_name = input.api_name()))?;

        if let Body::HeartbeatResponse(heartbeat) = &output
            && heartbeat.error_code == i16::from(ErrorCode::None)
        {
            self.heartbeats
                .lock()
                .map(|mut heartbeats| *heartbeats.get_or_insert_default() += 1)?;

            // [Kafka] starts its timer on send. This service waits after the reply so a
            // slow reply cannot cut the wait short. The first heartbeat goes out at once.
            //
            // [Kafka]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Heartbeat.java#L79-L83
            sleep(self.heartbeat_interval).await;
        } else {
            _ = self
                .heartbeats
                .lock()
                .map(|mut heartbeats| heartbeats.take())?;
        }

        Ok(output)
    }
}
