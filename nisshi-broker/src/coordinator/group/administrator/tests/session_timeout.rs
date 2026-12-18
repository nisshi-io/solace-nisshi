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

//! The bounds of the session timeout that a `JoinGroup` may ask for, and the event that the
//! coordinator logs when a join sets the session timeout of a group.

use std::sync::{Arc, Mutex};

use nisshi_storage::ArcDynStorage;
use pretty_assertions::assert_eq;
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{Layer, layer::Context, layer::SubscriberExt as _};

use super::*;
use crate::coordinator::group::administrator::rebalance_tests::null_storage;

const CLIENT_ID: &str = "client";
const GROUP: &str = "group";

#[test]
fn default_bounds_are_kafkas_6_seconds_to_30_minutes_both_included() {
    let config = GroupCoordinatorConfig::default();

    for refused in [i32::MIN, -1, 0, 1, 5_999, 1_800_001, i32::MAX] {
        assert!(!config.accepts_session_timeout(refused), "{refused}");
    }

    for accepted in [6_000, 45_000, 1_800_000] {
        assert!(config.accepts_session_timeout(accepted), "{accepted}");
    }
}

#[test]
fn configured_bounds_replace_the_defaults() {
    let config = GroupCoordinatorConfig {
        min_session_timeout: Duration::from_millis(100),
        max_session_timeout: Duration::from_secs(1),
        ..GroupCoordinatorConfig::default()
    };

    assert!(!config.accepts_session_timeout(99));
    assert!(config.accepts_session_timeout(100));
    assert!(config.accepts_session_timeout(1_000));
    assert!(!config.accepts_session_timeout(1_001));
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

/// The fields of each event that has the message [`GROUP_SESSION_TIMEOUT_SET`].
#[derive(Clone, Default)]
struct SessionTimeoutEvents(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl SessionTimeoutEvents {
    fn recorded(&self) -> Vec<BTreeMap<String, String>> {
        self.0.lock().expect("the lock is not poisoned").clone()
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

        if fields.0.get("message").map(String::as_str) == Some(GROUP_SESSION_TIMEOUT_SET) {
            self.0
                .lock()
                .expect("the lock is not poisoned")
                .push(fields.0);
        }
    }
}

/// Returns a controller that ends the first join phase at once.
async fn controller() -> Result<Controller<ArcDynStorage>> {
    Ok(Controller::new(
        null_storage().await?,
        GroupCoordinatorConfig {
            initial_rebalance_delay: Duration::ZERO,
            ..GroupCoordinatorConfig::default()
        },
    ))
}

/// Sends a `JoinGroup` v3 for [`GROUP`], which adds a member without `MEMBER_ID_REQUIRED`.
async fn join(
    controller: &Controller<ArcDynStorage>,
    session_timeout_ms: i32,
    member_id: &str,
) -> Result<JoinGroupResponse> {
    let body = controller
        .join(
            3,
            Some(CLIENT_ID),
            Some("/192.0.2.7"),
            GROUP,
            session_timeout_ms,
            Some(300_000),
            member_id,
            None,
            "consumer",
            Some(&[JoinGroupRequestProtocol::default()
                .name("range".into())
                .metadata(Bytes::new())]),
            None,
        )
        .await?;

    Ok(JoinGroupResponse::try_from(body)?)
}

#[tokio::test]
async fn a_join_outside_the_bounds_is_refused_and_keeps_no_group() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(events.clone()));

    let controller = controller().await?;

    for session_timeout_ms in [1, 5_999, 1_800_001] {
        let response = join(&controller, session_timeout_ms, "member-1").await?;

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
    assert_eq!(Vec::<BTreeMap<String, String>>::new(), events.recorded());
    Ok(())
}

#[tokio::test]
async fn the_join_that_forms_a_group_logs_the_session_timeout_and_its_member() -> Result<()> {
    let events = SessionTimeoutEvents::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(events.clone()));

    let controller = controller().await?;

    let first = join(&controller, 6_000, "").await?;
    assert_eq!(i16::from(ErrorCode::None), first.error_code);

    // The member joins again with a longer timeout. The group keeps the first member's timeout,
    // so the coordinator logs nothing more.
    let again = join(&controller, 45_000, &first.member_id).await?;
    assert_eq!(i16::from(ErrorCode::None), again.error_code);

    let recorded = events.recorded();
    assert_eq!(1, recorded.len(), "{recorded:?}");

    let event = &recorded[0];
    assert_eq!(Some(GROUP), event.get("group_id").map(String::as_str));
    assert_eq!(
        Some("6000"),
        event.get("session_timeout_ms").map(String::as_str)
    );
    assert_eq!(
        Some(first.member_id.as_str()),
        event.get("member_id").map(String::as_str)
    );
    assert_eq!(
        Some("Some(\"client\")"),
        event.get("client_id").map(String::as_str)
    );
    Ok(())
}
