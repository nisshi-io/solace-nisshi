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

//! Every call that the replay makes into the group state machine.
//!
//! The replay calls the state machine only through this file, so that a move of the state
//! machine, or a change to its steps, changes this file and not the replay. A step runs as
//! `Controller` runs it: the group settles at `now` first, then takes the request.

use std::time::SystemTime;

use futures::FutureExt as _;
use nisshi_broker::coordinator::group::{
    OffsetCommit,
    administrator::{
        Group as _, GroupCoordinatorConfig, Inner, JoinRequest, Reply, SyncRequest, Wrapper,
    },
};
use nisshi_sans_io::{Body, ErrorCode, leave_group_request::MemberIdentity};

/// Returns a group that storage does not hold yet, as `Controller` starts one.
pub(crate) fn empty_group() -> Wrapper {
    Wrapper::Forming(Inner::new())
}

/// Makes every change that the passing of time causes by `now`, session expiry included.
///
/// This is the session-expiry seam. Here `Wrapper::settle` expires sessions as well as the
/// rebalance deadlines. Where the session judge runs elsewhere, this function calls that
/// production code, never a copy of its rule, so that the session probe tests what a broker runs.
pub(crate) fn settle_with_sessions(group: Wrapper, group_id: &str, now: SystemTime) -> Wrapper {
    group.settle(group_id, now)
}

/// Returns the earliest time at which [`settle_with_sessions`] would change `group`.
pub(crate) fn next_change(group: &Wrapper) -> Option<SystemTime> {
    group.next_deadline()
}

pub(crate) fn join(
    group: Wrapper,
    group_id: &str,
    now: SystemTime,
    request: &JoinRequest<'_>,
    config: GroupCoordinatorConfig,
) -> (Wrapper, Reply) {
    ready(settle_with_sessions(group, group_id, now).join(
        now,
        request,
        config.initial_rebalance_delay,
    ))
}

pub(crate) fn sync(
    group: Wrapper,
    group_id: &str,
    now: SystemTime,
    request: &SyncRequest<'_>,
) -> (Wrapper, Reply) {
    ready(settle_with_sessions(group, group_id, now).sync(now, request))
}

pub(crate) fn heartbeat(
    group: Wrapper,
    group_id: &str,
    now: SystemTime,
    generation_id: i32,
    member_id: &str,
    group_instance_id: Option<&str>,
) -> (Wrapper, Body) {
    ready(settle_with_sessions(group, group_id, now).heartbeat(
        now,
        group_id,
        generation_id,
        member_id,
        group_instance_id,
    ))
}

pub(crate) fn leave(
    group: Wrapper,
    group_id: &str,
    now: SystemTime,
    member_id: Option<&str>,
    members: Option<&[MemberIdentity]>,
) -> (Wrapper, Body) {
    ready(settle_with_sessions(group, group_id, now).leave(now, group_id, member_id, members))
}

pub(crate) fn commit(
    group: Wrapper,
    now: SystemTime,
    detail: &OffsetCommit<'_>,
) -> (Wrapper, Option<ErrorCode>) {
    settle_with_sessions(group, detail.group_id, now).check_offset_commit(now, detail)
}

/// Returns the output of a step. The steps are `async`, but none of them awaits, so each is
/// ready when first polled.
fn ready<T>(step: impl Future<Output = T>) -> T {
    step.now_or_never()
        .expect("a step of the group state machine never waits")
}
