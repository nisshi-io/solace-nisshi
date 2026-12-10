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

//! A program that embeds the broker builds it through the `Builder` with a group coordinator of
//! its own.

use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use nisshi_broker::{
    Error,
    broker::{Broker, builtin_storage_factories},
    coordinator::group::{Coordinator, OffsetCommit},
    service::extend_routes::ExtendRoutes,
};
use nisshi_sans_io::{
    ApiKey as _, Body, ErrorCode, HeartbeatRequest, HeartbeatResponse,
    join_group_request::JoinGroupRequestProtocol,
    leave_group_request::MemberIdentity,
    offset_fetch_request::{OffsetFetchRequestGroup, OffsetFetchRequestTopic},
    sync_group_request::SyncGroupRequestAssignment,
};
use nisshi_storage::ArcDynStorage;
use tokio::{
    net::TcpStream,
    task::JoinHandle,
    time::{Instant, timeout},
};

use crate::common::{
    alphanumeric_string, init_tracing,
    test_broker::{self, TestBroker},
    wire::{round_trip, wait_until_listening},
};

const TEST_TIMEOUT: Duration = Duration::from_secs(30);

/// The error code that [`TestCoordinator`] answers every Heartbeat with. A `Controller` answers a
/// Heartbeat for a group that it does not know with another code.
const TEST_HEARTBEAT_ERROR: ErrorCode = ErrorCode::RebalanceInProgress;

/// A group coordinator that answers each Heartbeat with [`TEST_HEARTBEAT_ERROR`], records the group
/// of each, and refuses every other request.
#[derive(Clone, Debug, Default)]
struct TestCoordinator {
    heartbeat_groups: Arc<Mutex<Vec<String>>>,
    route_extensions_seen: Arc<AtomicUsize>,
}

impl TestCoordinator {
    fn heartbeat_groups(&self) -> Vec<String> {
        self.heartbeat_groups
            .lock()
            .map(|groups| groups.clone())
            .unwrap_or_default()
    }
}

fn not_in_this_test() -> Error {
    Error::Custom("the test coordinator answers only Heartbeat".into())
}

#[async_trait]
impl Coordinator for TestCoordinator {
    async fn join(
        &self,
        _api_version: i16,
        _client_id: Option<&str>,
        _client_host: Option<&str>,
        _group_id: &str,
        _session_timeout_ms: i32,
        _rebalance_timeout_ms: Option<i32>,
        _member_id: &str,
        _group_instance_id: Option<&str>,
        _protocol_type: &str,
        _protocols: Option<&[JoinGroupRequestProtocol]>,
        _reason: Option<&str>,
    ) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn sync(
        &self,
        _group_id: &str,
        _generation_id: i32,
        _member_id: &str,
        _group_instance_id: Option<&str>,
        _protocol_type: Option<&str>,
        _protocol_name: Option<&str>,
        _assignments: Option<&[SyncGroupRequestAssignment]>,
    ) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn heartbeat(
        &self,
        group_id: &str,
        _generation_id: i32,
        _member_id: &str,
        _group_instance_id: Option<&str>,
    ) -> nisshi_broker::Result<Body> {
        self.heartbeat_groups
            .lock()
            .map_err(|_| Error::Poison)?
            .push(group_id.to_owned());

        Ok(HeartbeatResponse::default()
            .throttle_time_ms(Some(0))
            .error_code(TEST_HEARTBEAT_ERROR.into())
            .into())
    }

    async fn leave(
        &self,
        _group_id: &str,
        _member_id: Option<&str>,
        _members: Option<&[MemberIdentity]>,
    ) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn offset_commit(&self, _detail: OffsetCommit<'_>) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn txn_offset_commit_fence(
        &self,
        _group_id: &str,
        _generation_id: i32,
        _member_id: &str,
        _group_instance_id: Option<&str>,
    ) -> nisshi_broker::Result<Option<ErrorCode>> {
        Err(not_in_this_test())
    }

    async fn offset_fetch(
        &self,
        _group_id: Option<&str>,
        _topics: Option<&[OffsetFetchRequestTopic]>,
        _groups: Option<&[OffsetFetchRequestGroup]>,
        _require_stable: Option<bool>,
    ) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn delete_groups(&self, _group_ids: &[String]) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn list_groups(&self, _states_filter: Option<&[String]>) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }

    async fn describe_groups(
        &self,
        _group_ids: Option<&[String]>,
        _include_authorized_operations: bool,
    ) -> nisshi_broker::Result<Body> {
        Err(not_in_this_test())
    }
}

/// A broker that the test runs, and the address that it listens on.
struct RunningBroker {
    addr: SocketAddr,
    run: JoinHandle<nisshi_broker::Result<ErrorCode>>,
}

impl Drop for RunningBroker {
    fn drop(&mut self) {
        self.run.abort();
    }
}

async fn run<G>(broker: Broker<G, ArcDynStorage>, addr: SocketAddr) -> Result<RunningBroker>
where
    G: Coordinator,
{
    let run = tokio::spawn(broker.run(Instant::now()));
    wait_until_listening(addr).await?;
    Ok(RunningBroker { addr, run })
}

/// Sends a v4 Heartbeat for `group_id` and returns the error code of the answer.
async fn heartbeat_error(addr: SocketAddr, group_id: &str) -> Result<ErrorCode> {
    let mut stream = TcpStream::connect(addr).await?;

    let frame = round_trip(
        &mut stream,
        HeartbeatRequest::KEY,
        4,
        1,
        HeartbeatRequest::default()
            .group_id(group_id.into())
            .generation_id(1)
            .member_id(alphanumeric_string(15))
            .group_instance_id(None)
            .into(),
    )
    .await?;

    ErrorCode::try_from(HeartbeatResponse::try_from(frame.body)?.error_code).map_err(Into::into)
}

async fn within_timeout<F>(test: F) -> Result<()>
where
    F: Future<Output = Result<()>>,
{
    timeout(TEST_TIMEOUT, test)
        .await
        .map_err(|_| anyhow!("timed out after {TEST_TIMEOUT:?}"))?
}

#[tokio::test]
async fn a_broker_built_with_a_coordinator_answers_through_it() -> Result<()> {
    let _guard = init_tracing()?;

    within_timeout(async {
        let coordinator = TestCoordinator::default();
        let coordinators_made = Arc::new(AtomicUsize::new(0));

        let start = Broker::builder_with_coordinator({
            let coordinator = coordinator.clone();
            let coordinators_made = Arc::clone(&coordinators_made);
            move |_storage| {
                _ = coordinators_made.fetch_add(1, Ordering::SeqCst);
                coordinator.clone()
            }
        });
        let (builder, addr) =
            test_broker::builder_from(start, builtin_storage_factories(), "null://").await?;
        let broker = run(builder.build().await?, addr).await?;

        let group_id = alphanumeric_string(15);
        assert_eq!(
            TEST_HEARTBEAT_ERROR,
            heartbeat_error(broker.addr, &group_id).await?
        );
        assert_eq!(vec![group_id], coordinator.heartbeat_groups());
        assert_eq!(1, coordinators_made.load(Ordering::SeqCst));

        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_broker_built_without_a_coordinator_answers_through_the_controller() -> Result<()> {
    let _guard = init_tracing()?;

    within_timeout(async {
        let (builder, addr): (_, SocketAddr) =
            test_broker::builder(builtin_storage_factories(), "null://").await?;
        let broker: TestBroker = builder.build().await?;
        let broker = run(broker, addr).await?;

        assert_eq!(
            ErrorCode::UnknownMemberId,
            heartbeat_error(broker.addr, &alphanumeric_string(15)).await?
        );

        Ok(())
    })
    .await
}

#[tokio::test]
async fn extend_routes_receives_the_callers_coordinator() -> Result<()> {
    let _guard = init_tracing()?;

    within_timeout(async {
        let coordinator = TestCoordinator::default();

        let start = Broker::builder_with_coordinator({
            let coordinator = coordinator.clone();
            move |_storage| coordinator.clone()
        })
        .extend_routes(ExtendRoutes::new(
            |routes, coordinator: &TestCoordinator, _storage| {
                _ = coordinator
                    .route_extensions_seen
                    .fetch_add(1, Ordering::SeqCst);
                Ok(routes)
            },
        ));
        let (builder, addr) =
            test_broker::builder_from(start, builtin_storage_factories(), "null://").await?;
        let broker = run(builder.build().await?, addr).await?;

        _ = heartbeat_error(broker.addr, &alphanumeric_string(15)).await?;

        assert!(coordinator.route_extensions_seen.load(Ordering::SeqCst) > 0);

        Ok(())
    })
    .await
}
