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

//! The bounds of the session timeout that a `JoinGroup` may ask for, and the events that the
//! coordinator logs when a join sets the timeout or a session expires.

use std::assert_matches;

use nisshi_storage::{
    ArcDynStorage, Request, RequestChannelService, RequestStorageService, Response,
};
use pretty_assertions::assert_eq;
use rama::Service as _;
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context, layer::SubscriberExt as _};

use super::{
    join_group::{CLIENT_HOST, CLIENT_ID, GROUP},
    *,
};

const INSTANCE_ID: &str = "instance";

#[test]
fn default_bounds_are_kafkas_6_seconds_to_30_minutes_both_included() {
    let config = GroupCoordinatorConfig::default();

    for refused in [i32::MIN, -1, 0, 1, 5_999, 1_800_001, i32::MAX] {
        assert_eq!(
            Err(ErrorCode::InvalidSessionTimeout),
            SessionTimeout::new(refused, &config),
            "{refused}"
        );
    }

    for accepted in [6_000, 45_000, 1_800_000] {
        let timeout = SessionTimeout::new(accepted, &config).expect("valid session timeout");
        assert_eq!(accepted, timeout.as_millis());
        assert_eq!(Duration::from_millis(accepted as u64), timeout.duration());
    }
}

#[tokio::test]
async fn join_accepts_the_configured_bounds_and_refuses_values_outside_them() -> Result<()> {
    let config = GroupCoordinatorConfig {
        initial_rebalance_delay: Duration::ZERO,
        min_session_timeout: Duration::from_millis(100),
        max_session_timeout: Duration::from_secs(1),
        ..GroupCoordinatorConfig::default()
    };

    for (session_timeout_ms, expected) in [
        (99, ErrorCode::InvalidSessionTimeout),
        (100, ErrorCode::None),
        (1_000, ErrorCode::None),
        (1_001, ErrorCode::InvalidSessionTimeout),
    ] {
        let controller = Controller::new(join_group::null_storage().await?, config);
        let response = join_group::join(&controller, session_timeout_ms, "").await?;
        assert_eq!(
            i16::from(expected),
            response.error_code,
            "{session_timeout_ms}"
        );
    }
    Ok(())
}

#[test]
fn a_session_timeout_at_or_below_zero_is_refused_with_a_minimum_of_zero() {
    let config = GroupCoordinatorConfig {
        min_session_timeout: Duration::ZERO,
        ..GroupCoordinatorConfig::default()
    };

    assert!(!config.accepts_session_timeout(-1));
    assert!(!config.accepts_session_timeout(0));
    assert!(config.accepts_session_timeout(1));
}

#[derive(Clone, Debug)]
struct SessionTimeoutEvent {
    level: Level,
    fields: BTreeMap<String, String>,
}

#[derive(Clone, Default)]
struct SessionTimeoutEvents(Arc<Mutex<Vec<SessionTimeoutEvent>>>);

impl SessionTimeoutEvents {
    fn capture(&self) -> DefaultGuard {
        tracing::subscriber::set_default(tracing_subscriber::registry().with(self.clone()))
    }

    fn recorded(&self) -> Vec<SessionTimeoutEvent> {
        self.0.lock().expect("the lock is not poisoned").clone()
    }

    #[track_caller]
    fn assert_only_timeout_set(&self, member_id: &str, session_timeout_ms: i32) {
        let recorded = self
            .recorded()
            .into_iter()
            .filter(|event| event.fields["message"] == GROUP_SESSION_TIMEOUT_SET)
            .collect::<Vec<_>>();
        assert_eq!(1, recorded.len(), "{recorded:?}");
        let event = &recorded[0];
        assert_eq!(Level::INFO, event.level);
        assert_eq!(GROUP, event.fields["group_id"]);
        assert_eq!(member_id, event.fields["member_id"]);
        assert_eq!(
            session_timeout_ms.to_string(),
            event.fields["session_timeout_ms"]
        );
    }
}

/// Records each field of an event, a string without the quotes of its `Debug` form.
struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        _ = self.0.insert(field.name().into(), value.into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        _ = self.0.insert(field.name().into(), format!("{value:?}"));
    }
}

impl<S: Subscriber> Layer<S> for SessionTimeoutEvents {
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);

        if fields.0.get("message").map(String::as_str) == Some(GROUP_SESSION_TIMEOUT_SET)
            || fields.0.contains_key("session_timeout")
        {
            self.0
                .lock()
                .expect("the lock is not poisoned")
                .push(SessionTimeoutEvent {
                    level: *event.metadata().level(),
                    fields: fields.0,
                });
        }
    }
}

#[tokio::test(start_paused = true)]
async fn only_the_stored_batch_logs_each_removal_with_its_own_clocks() -> Result<()> {
    let storage = storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;
    let mut detail = GroupDetail::from(&group::formed("leader", &[("leader", 0), ("missing", 0)]));
    detail
        .members
        .get_mut("leader")
        .expect("member")
        .session_timeout_ms = Some(8_000);
    detail
        .members
        .get_mut("missing")
        .expect("member")
        .last_contact = None;
    _ = storage
        .update_group(GROUP, detail, None)
        .await
        .expect("create group");
    let (original, version) = controller.stored_group(GROUP).await?;
    tokio::time::advance(Duration::from_secs(11)).await;

    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    _ = controller.list_groups(None).await?;
    assert!(session_expiry::describe(&controller).await?.is_empty());
    let (settled, expired) = controller.settled(original, GROUP, group::at(60_000))?;
    assert!(settled.member_ids().is_empty());
    assert!(events.recorded().is_empty());

    assert!(
        controller
            .store_group(GROUP, &settled, version, "test", expired)
            .await?
    );
    let recorded = events.recorded();
    assert_eq!(2, recorded.len(), "{recorded:?}");
    for (member, reason, elapsed, age, timeout) in [
        ("leader", "session_timeout", "Some(11s)", "Some(60s)", "8s"),
        ("missing", "missing_contact", "None", "None", "10s"),
    ] {
        let event = recorded
            .iter()
            .find(|event| event.fields["member_id"] == member)
            .expect("removal");
        assert_eq!("removed member on session expiry", event.fields["message"]);
        assert_eq!(Level::INFO, event.level);
        assert_eq!(GROUP, event.fields["group_id"]);
        assert_eq!("1", event.fields["generation_id"]);
        assert_eq!(reason, event.fields["reason"]);
        assert_eq!(elapsed, event.fields["elapsed_since_first_read"]);
        assert_eq!(age, event.fields["wall_clock_contact_age"]);
        assert_eq!(timeout, event.fields["session_timeout"]);
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn heartbeat_logs_only_the_two_removals_and_keeps_the_member_waiting_in_join() -> Result<()> {
    let storage = storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;
    let group = group::forming(
        "joined",
        &[("absent-a", 0), ("joined", 0), ("absent-b", 0)],
        group::join_phase(SystemTime::now() + Duration::from_secs(60), &["joined"]),
        None,
    );
    _ = storage
        .update_group(GROUP, GroupDetail::from(&group), None)
        .await
        .expect("create group");

    // The first read starts all three sessions. Only the join deadline uses wall time.
    _ = controller.stored_group(GROUP).await?;
    tokio::time::advance(Duration::from_secs(11)).await;

    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    _ = controller.heartbeat(GROUP, 1, "absent-a", None).await?;

    let (stored, _) = storage
        .group_with_version(GROUP)
        .await?
        .expect("stored group");
    assert_eq!(
        vec!["joined"],
        stored
            .members
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>()
    );
    let recorded = events.recorded();
    let mut removed = recorded
        .iter()
        .filter(|event| event.fields["message"] == "removed member on session expiry")
        .map(|event| event.fields["member_id"].as_str())
        .collect::<Vec<_>>();
    removed.sort_unstable();
    assert_eq!(vec!["absent-a", "absent-b"], removed);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_stale_heartbeat_logs_no_removal_when_another_broker_renewed_the_session() -> Result<()> {
    let storage = storage("cluster", 111).await?;
    let controller = Controller::with_storage(storage.clone())?;
    let original = group::formed("leader", &[("leader", 0)]);
    let version = storage
        .update_group(GROUP, GroupDetail::from(&original), None)
        .await
        .expect("create group");
    _ = controller.stored_group(GROUP).await?;
    tokio::time::advance(Duration::from_secs(11)).await;
    let renewed = group::formed("leader", &[("leader", 9_000)]);
    _ = storage
        .update_group(GROUP, GroupDetail::from(&renewed), Some(version))
        .await
        .expect("renew session");

    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    let response = controller.heartbeat(GROUP, 1, "leader", None).await?;
    assert_matches!(response, Body::HeartbeatResponse(response) if response.error_code == 0);
    assert!(events.recorded().is_empty());
    Ok(())
}

#[tokio::test]
async fn a_join_outside_the_bounds_is_refused_and_keeps_no_group() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();

    let controller = join_group::controller_without_delay().await?;

    for session_timeout_ms in [1, 5_999, 1_800_001] {
        let response = join_group::join(&controller, session_timeout_ms, "member-1").await?;

        assert_eq!(
            i16::from(ErrorCode::InvalidSessionTimeout),
            response.error_code,
            "{session_timeout_ms}"
        );
        assert_eq!("member-1", response.member_id);
        assert_eq!(-1, response.generation_id);
        assert_eq!(Some(0), response.members.map(|members| members.len()));
    }

    assert_eq!(0, controller.wrappers.lock().expect("a lock").len());
    assert!(events.recorded().is_empty());
    Ok(())
}

#[tokio::test]
async fn the_join_that_forms_a_group_logs_the_session_timeout_and_its_member() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();

    let controller = join_group::controller_without_delay().await?;

    let first = join_group::join_member(&controller, 5, 6_000, "", Some(INSTANCE_ID)).await?;
    assert_eq!(i16::from(ErrorCode::None), first.error_code);

    let again =
        join_group::join_member(&controller, 5, 45_000, &first.member_id, Some(INSTANCE_ID))
            .await?;
    assert_eq!(i16::from(ErrorCode::None), again.error_code);

    events.assert_only_timeout_set(&first.member_id, 6_000);
    let fields = &events.recorded()[0].fields;
    assert_eq!(CLIENT_ID, fields["client_id"]);
    assert_eq!(CLIENT_HOST, fields["client_host"]);
    assert_eq!(INSTANCE_ID, fields["group_instance_id"]);
    Ok(())
}

#[tokio::test]
async fn version_four_logs_the_timeout_only_when_the_pending_member_joins() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    let controller = join_group::controller_without_delay().await?;

    let pending = join_group::join_member(&controller, 4, 6_000, "", None).await?;
    assert_eq!(i16::from(ErrorCode::MemberIdRequired), pending.error_code);
    assert!(events.recorded().is_empty());

    let joined = join_group::join_member(&controller, 4, 45_000, &pending.member_id, None).await?;
    assert_eq!(i16::from(ErrorCode::None), joined.error_code);
    events.assert_only_timeout_set(&pending.member_id, 45_000);
    Ok(())
}

#[tokio::test]
async fn a_held_join_logs_the_timeout_before_the_group_finishes_forming() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    let controller = Controller::with_storage(join_group::null_storage().await?)?;
    let held = join_group::join(&controller, 6_000, "");
    tokio::pin!(held);
    assert!(futures::poll!(&mut held).is_pending());

    let (detail, _) = controller
        .storage
        .group_with_version(GROUP)
        .await?
        .expect("stored group");
    let member_id = detail.members.keys().next().expect("joining member");
    events.assert_only_timeout_set(member_id, 6_000);
    let response = held.await?;
    assert_eq!(i16::from(ErrorCode::None), response.error_code);
    events.assert_only_timeout_set(&response.member_id, 6_000);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_join_that_expires_the_last_member_logs_the_new_timeout() -> Result<()> {
    let controller = join_group::controller_without_delay().await?;
    let first = join_group::join(&controller, 6_000, "").await?;
    assert_eq!(i16::from(ErrorCode::None), first.error_code);

    // The group still has a protocol in storage. The next join removes the expired member.
    tokio::time::advance(Duration::from_millis(6_001)).await;

    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    let joined = join_group::join(&controller, 45_000, "").await?;
    assert_eq!(i16::from(ErrorCode::None), joined.error_code);
    events.assert_only_timeout_set(&joined.member_id, 45_000);
    Ok(())
}

#[tokio::test]
async fn only_the_broker_that_wins_the_first_store_logs_the_session_timeout() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard = events.capture();
    let winner = join_group::controller_without_delay().await?;
    let storage = RequestStorageService::new(winner.storage.clone());
    let (sender, mut requests) = nisshi_storage::bounded_channel(1);
    let channel: ArcDynStorage = Arc::new(RequestChannelService::new(sender));
    let loser = Controller::new(channel, winner.config);

    // Both brokers see the same static member. On retry it can replace its earlier
    // instance without waiting for another member to rejoin.
    let losing_join =
        async move { join_group::join_member(&loser, 5, 45_000, "", Some(INSTANCE_ID)).await };
    let serve_requests = async {
        let mut winning_member = None;
        while let Some(request) = requests.recv().await {
            _ = request.started.send(());
            if winning_member.is_none() && matches!(request.request, Request::UpdateGroup { .. }) {
                // The other broker forms the group after the first read and before the write.
                let joined =
                    join_group::join_member(&winner, 5, 6_000, "", Some(INSTANCE_ID)).await?;
                assert_eq!(i16::from(ErrorCode::None), joined.error_code);
                winning_member = Some(joined.member_id);

                let response = storage.serve(request.request).await?;
                assert_matches!(
                    response,
                    Response::UpdateGroup(Err(UpdateError::Outdated { .. }))
                );
                request.response.send(Ok(response)).expect("stale write");
            } else {
                request
                    .response
                    .send(storage.serve(request.request).await)
                    .expect("storage response");
            }
        }
        Ok::<_, Error>(winning_member.expect("first conditional write"))
    };

    let (retried, winning_member) = tokio::try_join!(losing_join, serve_requests)?;
    assert_eq!(i16::from(ErrorCode::None), retried.error_code);
    events.assert_only_timeout_set(&winning_member, 6_000);
    let (detail, _) = winner
        .storage
        .group_with_version(GROUP)
        .await?
        .expect("stored group");
    assert_eq!(6_000, detail.session_timeout_ms);
    Ok(())
}
