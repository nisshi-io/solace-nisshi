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

//! Replays a scenario's recorded coordinator requests against the group state machine on a
//! chosen clock, with no broker, no storage and no waiting.
//!
//! The real-time run cannot test a deadline closely: `Controller` reads the system clock and
//! sleeps until a deadline. The replay runs the same state machine on a clock that only moves to
//! the times that the recording names. It checks that each answer matches the real-time run's,
//! and its probes check each deadline to the millisecond. The faithful replay only checks that it
//! answers a held request no later than the real run did, so a deadline that moves earlier shows
//! only in a probe.

mod clock;
mod engine;
mod probes;
mod request;
mod steps;

use std::{collections::BTreeSet, fs, path::Path};

use anyhow::{Context as _, Result, bail};
use nisshi_broker::coordinator::group::administrator::GroupCoordinatorConfig;

use self::{
    engine::{Call, Replay},
    probes::Probe,
};
use super::recording::Recording;

/// The probes that each scenario test with group traffic must run, by the end of the test's
/// name. A scenario that no longer reaches a stable group of two members, or loses its static
/// member, then fails here instead of losing its probes.
const COVERAGE: &[(&str, &[Probe])] = &[
    ("::auto_commit", INITIAL_DELAY),
    ("::commit_restart", INITIAL_DELAY),
    ("::cooperative_join", DYNAMIC),
    ("::eager_takeover", DYNAMIC),
    ("::max_poll_exceeded", INITIAL_DELAY),
    ("::offset_reset", INITIAL_DELAY),
    ("::static_restart", STATIC),
    ("::subscription_change", INITIAL_DELAY),
    ("::heartbeats_through_a_storage_outage", DYNAMIC),
    ("::heartbeats_answered_load_in_progress", DYNAMIC),
    ("::silent_member_is_removed_at_its_session_timeout", DYNAMIC),
];

const DYNAMIC: &[Probe] = &[
    Probe::Session,
    Probe::Join,
    Probe::Sync,
    Probe::InitialDelay,
];

/// The probes of a scenario whose group is never stable with two members or more.
const INITIAL_DELAY: &[Probe] = &[Probe::InitialDelay];

const STATIC: &[Probe] = &[
    Probe::Session,
    Probe::StaticSession,
    Probe::Join,
    Probe::StaticJoin,
    Probe::Sync,
    Probe::InitialDelay,
];

/// Replays each group of `recording` against the state machine with `config`, runs the probes
/// that [`COVERAGE`] lists for `test`, and writes what the replay did to `log`.
///
/// A recording without a JoinGroup passes only if the scenario requires no probes.
///
/// The replay assumes that the scenario ran on `Controller`, the only coordinator that the
/// scenarios run on. A scenario run on another coordinator needs a way to skip this check.
pub(crate) fn check(
    recording: &Recording,
    config: GroupCoordinatorConfig,
    test: &str,
    log: &Path,
) -> Result<()> {
    let _span = tracing::info_span!(target: "consumer_replay", "replay", test).entered();
    let mut notes = Vec::new();
    let checked = check_groups(recording, config, test, &mut notes);
    if let Err(error) = &checked {
        notes.push(format!("failed: {error:#}"));
    }
    if let Err(error) = fs::write(log, notes.join("\n") + "\n") {
        let failure = format!("writing the replay log for {test} at {log:?} failed: {error}");
        return match checked {
            Err(mismatch) => Err(mismatch.context(failure)),
            Ok(()) => Err(error).context(failure),
        };
    }
    checked.with_context(|| format!("the replay of {test}; its log is {log:?}"))
}

fn check_groups(
    recording: &Recording,
    config: GroupCoordinatorConfig,
    test: &str,
    notes: &mut Vec<String>,
) -> Result<()> {
    let calls = engine::calls(recording)?;
    let groups = calls
        .iter()
        .filter(|call| matches!(call.request, request::Request::Join(_)))
        .map(|call| call.request.group_id().to_owned())
        .collect::<BTreeSet<_>>();
    let required = COVERAGE.iter().find(|(name, _)| test.ends_with(name));
    if groups.is_empty() {
        notes.push("no group traffic: nothing to replay".to_owned());
        if required.is_none() {
            return Ok(());
        }
    }

    let mut ran = BTreeSet::new();
    for group_id in groups {
        let calls = calls
            .iter()
            .filter(|call| call.request.group_id() == group_id)
            .cloned()
            .collect::<Vec<Call>>();
        let mut replay = Replay::new(&group_id, config);
        let replayed = replay.run(&calls);
        notes.extend(replay.notes().iter().cloned());
        replayed.with_context(|| format!("replaying group {group_id}"))?;
        notes.push(format!(
            "group {group_id}: {} requests replayed",
            calls.len()
        ));
        let probed = probes::run(&group_id, config, &calls)
            .with_context(|| format!("probing group {group_id}"))?;
        notes.push(format!("group {group_id}: probes {probed:?} passed"));
        ran.extend(probed);
    }

    let Some((_, required)) = required else {
        bail!("{test} sends group requests, but COVERAGE lists no probes for it");
    };
    let missing = required
        .iter()
        .filter(|probe| !ran.contains(probe))
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        bail!("{test} did not run the probes {missing:?}, which COVERAGE lists for it");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;

    #[test]
    fn a_recording_without_group_traffic_still_needs_its_required_probes() -> Result<()> {
        let mut file = tempfile::NamedTempFile::new()?;
        writeln!(
            file,
            r#"{{"format":1,"recording":"r","proxy_version":"0"}}"#
        )?;
        writeln!(
            file,
            r#"{{"connection":1,"direction":"request","time_us":1,"api_key":18,"api_version":3,"correlation_id":1,"client_id":"c","body":{{"ApiVersionsRequest":{{}}}}}}"#
        )?;
        let log = tempfile::NamedTempFile::new()?;
        let recording = Recording::read(file.path())?;
        let config = GroupCoordinatorConfig::default();
        check(&recording, config, "test::assign_seek_pause", log.path())?;
        assert_eq!(
            "no group traffic: nothing to replay\n",
            fs::read_to_string(log.path())?
        );
        let missing = check(&recording, config, "test::auto_commit", log.path()).unwrap_err();
        assert!(format!("{missing:#}").contains("InitialDelay"));
        Ok(())
    }

    #[test]
    fn a_log_write_error_preserves_the_replay_failure() -> Result<()> {
        let file = tempfile::NamedTempFile::new()?;
        let directory = tempfile::tempdir()?;
        let error = check(
            &Recording::read(file.path())?,
            GroupCoordinatorConfig::default(),
            "test::auto_commit",
            directory.path(),
        )
        .unwrap_err();
        let message = format!("{error:#}");
        assert!(message.contains("writing the replay log"), "{message}");
        assert!(message.contains("InitialDelay"), "{message}");
        Ok(())
    }
}
