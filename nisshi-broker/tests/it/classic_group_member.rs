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

//! Members of a classic consumer group that a test drives over TCP against the broker: they
//! share the partitions of a topic, and one takes every partition when the other closes.

use std::{assert_matches, collections::BTreeSet, time::Duration};

use anyhow::{Result, anyhow, bail};
use nisshi_sans_io::{
    ApiKey as _, Body, CreateTopicsRequest, CreateTopicsResponse, ErrorCode,
    consumer::member::{
        ClassicGroupMember, Destination, MemberConfig, MemberEvent, MemberState, OutboundRequest,
        Partition, RequestFailure, RequestId,
    },
    create_topics_request::CreatableTopic,
};
use nisshi_service::routable_max_version;
use tokio::{
    net::TcpStream,
    sync::mpsc::{self, UnboundedReceiver, UnboundedSender},
    time::{Instant, timeout, timeout_at},
};

use crate::common::{
    alphanumeric_string, init_tracing,
    wire::{RunningBroker, round_trip, spawn_broker},
};

const PARTITIONS: i32 = 4;
const TEST_TIMEOUT: Duration = Duration::from_secs(60);

/// The longest time that the remaining member may take to own every partition after the other
/// one closes. It is well under the session timeout, so the test fails when the closed member
/// does not leave, and the coordinator waits for its session to expire instead.
const TAKEOVER_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest time that the driver waits before it polls the members again.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// The outcome of a request of the member at `member`, in the order of the driver's members.
struct Outcome {
    member: usize,
    id: RequestId,
    response: Result<Body, RequestFailure>,
}

/// A minimal driver of members: it polls them, sends each of their requests on a connection
/// of its own, and returns each outcome.
struct Driver {
    broker: RunningBroker,
    members: Vec<ClassicGroupMember>,
    events: Vec<Vec<MemberEvent>>,
    sender: UnboundedSender<Outcome>,
    receiver: UnboundedReceiver<Outcome>,
    correlation_id: i32,
}

impl Driver {
    fn new(broker: RunningBroker) -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            broker,
            members: Vec::new(),
            events: Vec::new(),
            sender,
            receiver,
            correlation_id: 0,
        }
    }

    fn add(&mut self, member: ClassicGroupMember) -> usize {
        self.members.push(member);
        self.events.push(Vec::new());
        self.members.len() - 1
    }

    fn send(&mut self, member: usize, request: OutboundRequest) {
        self.correlation_id += 1;
        let correlation_id = self.correlation_id;
        let address = match &request.destination {
            Destination::AnyBroker => self.broker.addr.to_string(),
            Destination::Coordinator(coordinator) => {
                format!("{}:{}", coordinator.host, coordinator.port)
            }
            destination => panic!("unexpected destination: {destination:?}"),
        };
        let sender = self.sender.clone();

        _ = tokio::spawn(async move {
            let response = exchange(address, request.body, correlation_id, request.timeout).await;
            _ = sender.send(Outcome {
                member,
                id: request.id,
                response,
            });
        });
    }

    /// Drives the members until `done` holds for them.
    async fn run_until(&mut self, done: impl Fn(&[ClassicGroupMember]) -> bool) -> Result<()> {
        timeout(TEST_TIMEOUT, async {
            loop {
                let now = Instant::now();

                for index in 0..self.members.len() {
                    self.members[index].poll(now.into_std());
                    while let Some(request) = self.members[index].next_request(now.into_std()) {
                        self.send(index, request);
                    }
                    while let Some(event) = self.members[index].next_event() {
                        match &event {
                            MemberEvent::Fatal(error) => bail!("member {index} stopped: {error}"),
                            // This application has nothing to commit, so it completes each
                            // revocation at once.
                            MemberEvent::PartitionsRevoked(_) | MemberEvent::PartitionsLost(_) => {
                                self.members[index].revocation_complete();
                            }
                            _ => {}
                        }
                        self.events[index].push(event);
                    }
                }

                if done(&self.members) {
                    return Ok(());
                }

                let wake = self
                    .members
                    .iter()
                    .filter_map(ClassicGroupMember::next_deadline)
                    .map(Instant::from_std)
                    .chain([now + POLL_INTERVAL])
                    .min()
                    .unwrap_or(now + POLL_INTERVAL);

                if let Ok(outcome) = timeout_at(wake, self.receiver.recv()).await {
                    let outcome = outcome.ok_or_else(|| anyhow!("the outcome channel closed"))?;
                    self.members[outcome.member].on_response(
                        outcome.id,
                        outcome.response,
                        Instant::now().into_std(),
                    );
                }
            }
        })
        .await?
    }
}

/// Sends `body` to `address` on a new connection, and returns the response's body.
async fn exchange(
    address: String,
    body: Body,
    correlation_id: i32,
    limit: Duration,
) -> Result<Body, RequestFailure> {
    let api_key = body.api_key();
    let Some(api_version) = routable_max_version(api_key) else {
        tracing::warn!(api_key, "the broker routes no version of the API");
        return Err(RequestFailure::Disconnected);
    };

    let response = timeout(limit, async {
        let mut stream = TcpStream::connect(&address).await?;
        round_trip(&mut stream, api_key, api_version, correlation_id, body).await
    })
    .await;

    // The member sees a failed exchange as a disconnection, so the test logs what failed, which
    // a codec error would otherwise hide behind a timeout of the test.
    match response {
        Ok(Ok(frame)) => Ok(frame.body),
        Ok(Err(error)) => {
            tracing::warn!(
                api_key,
                api_version,
                address,
                %error,
                "the exchange failed, which the member sees as a disconnection"
            );
            Err(RequestFailure::Disconnected)
        }
        Err(_) => Err(RequestFailure::TimedOut),
    }
}

async fn create_topic(broker: &RunningBroker, name: &str) -> Result<()> {
    let mut stream = TcpStream::connect(broker.addr).await?;
    let frame = round_trip(
        &mut stream,
        CreateTopicsRequest::KEY,
        7,
        1,
        CreateTopicsRequest::default()
            .topics(Some(vec![
                CreatableTopic::default()
                    .name(name.into())
                    .num_partitions(PARTITIONS)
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
    assert_eq!(1, topics.len());
    assert_eq!(ErrorCode::None, ErrorCode::try_from(topics[0].error_code)?);
    Ok(())
}

fn member(group_id: &str, topic: &str) -> Result<ClassicGroupMember> {
    let mut member = ClassicGroupMember::new(MemberConfig {
        session_timeout: Duration::from_secs(10),
        heartbeat_interval: Duration::from_millis(500),
        max_poll_interval: Duration::from_secs(30),
        ..MemberConfig::new(group_id)
    })?;
    member.subscribe([topic.to_owned()], Instant::now().into_std())?;
    Ok(member)
}

fn is_stable_with(member: &ClassicGroupMember, count: usize) -> bool {
    member.state() == MemberState::Stable && member.assignment().len() == count
}

#[tokio::test]
async fn members_share_the_partitions_and_take_over_when_one_leaves() -> Result<()> {
    let _guard = init_tracing()?;

    let broker = spawn_broker(None).await?;
    let topic = alphanumeric_string(15);
    let group_id = alphanumeric_string(15);
    create_topic(&broker, &topic).await?;

    let mut driver = Driver::new(broker);
    let first = driver.add(member(&group_id, &topic)?);
    driver
        .run_until(|members| is_stable_with(&members[first], 4))
        .await?;

    let second = driver.add(member(&group_id, &topic)?);
    driver
        .run_until(|members| {
            is_stable_with(&members[first], 2)
                && is_stable_with(&members[second], 2)
                && members[first].generation().generation_id
                    == members[second].generation().generation_id
        })
        .await?;

    let all = (0..PARTITIONS)
        .map(|index| Partition::new(topic.clone(), index))
        .collect::<BTreeSet<_>>();
    assert!(
        driver.members[first]
            .assignment()
            .is_disjoint(driver.members[second].assignment())
    );
    assert_eq!(
        all,
        driver.members[first]
            .assignment()
            .union(driver.members[second].assignment())
            .cloned()
            .collect()
    );
    assert_ne!(
        driver.members[first].generation().member_id,
        driver.members[second].generation().member_id
    );

    let closed_at = Instant::now();
    driver.members[first].close(closed_at.into_std());
    driver
        .run_until(|members| is_stable_with(&members[second], 4))
        .await?;
    assert!(
        closed_at.elapsed() < TAKEOVER_TIMEOUT,
        "{:?}",
        closed_at.elapsed()
    );

    assert_eq!(&all, driver.members[second].assignment());
    assert_matches!(
        driver.events[first].last(),
        Some(MemberEvent::PartitionsRevoked(revoked)) if revoked.len() == 2
    );
    assert!(
        driver.members[first]
            .next_request(std::time::Instant::now())
            .is_none()
    );
    Ok(())
}
