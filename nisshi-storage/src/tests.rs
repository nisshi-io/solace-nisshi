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

use super::*;
use std::{assert_matches, fs::File, sync::Arc, thread};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::EnvFilter;

mod offset_commit_in_generation;

/// A stage covers the records before `next` when its high watermark reaches `next`, and, for
/// a `ReadCommitted` read, its last stable offset does too.
#[test]
fn offset_stage_covers_records_by_isolation() {
    let stage = OffsetStage {
        last_stable: 5,
        high_watermark: 10,
        log_start: 0,
    };

    assert!(stage.covers(10, IsolationLevel::ReadUncommitted));
    assert!(!stage.covers(11, IsolationLevel::ReadUncommitted));
    assert!(stage.covers(5, IsolationLevel::ReadCommitted));
    assert!(!stage.covers(6, IsolationLevel::ReadCommitted));
}

/// A negative `CommitTimestamp`, such as the default of -1 that an `OffsetCommit` v1 sends,
/// is no timestamp, as an `OffsetCommit` v2 or later has none. A timestamp of 0 or more is
/// kept.
#[test]
fn offset_commit_without_a_timestamp() -> Result<()> {
    for commit_timestamp in [-1, i64::MIN] {
        let offset = OffsetCommitRequest::try_from(
            &OffsetCommitRequestPartition::default()
                .committed_offset(42)
                .commit_timestamp(Some(commit_timestamp)),
        )?;

        assert_eq!(None, offset.timestamp, "{commit_timestamp}");
        assert_eq!(42, offset.offset);
    }

    let offset = OffsetCommitRequest::try_from(
        &OffsetCommitRequestPartition::default().commit_timestamp(Some(1_000)),
    )?;
    assert_eq!(
        Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
        offset.timestamp
    );

    Ok(())
}

/// Raising the high watermark leaves the last stable offset and the log start as they are.
#[test]
fn offset_stage_raises_only_its_high_watermark() {
    let stage = OffsetStage {
        last_stable: 5,
        high_watermark: 10,
        log_start: 2,
    };

    assert_eq!(
        OffsetStage {
            last_stable: 5,
            high_watermark: 12,
            log_start: 2,
        },
        stage.with_high_watermark_at_least(12)
    );
    assert_eq!(stage, stage.with_high_watermark_at_least(8));
}

#[test]
fn authentication_unsupported_message_names_the_engines_that_can() {
    assert_eq!(
        "the in-memory (memory://) storage engine can't store SCRAM users, which \
        --authentication needs: use SQLite (sqlite://) or PostgreSQL (postgres://), or start \
        without --authentication, which lets any client connect without logging in",
        authentication_unsupported_message(
            "in-memory (memory://)",
            &["SQLite (sqlite://)", "PostgreSQL (postgres://)"]
        )
    );

    assert_eq!(
        "the S3 (s3://) storage engine can't store SCRAM users, which --authentication needs: \
        use A, B or C, or start without --authentication, which lets any client connect \
        without logging in",
        authentication_unsupported_message("S3 (s3://)", &["A", "B", "C"])
    );
}

#[test]
fn authentication_unsupported_message_without_an_engine_that_can() {
    assert_eq!(
        "the in-memory (memory://) storage engine can't store SCRAM users, which \
        --authentication needs, and this build has no storage engine that can: rebuild with \
        the libsql or postgres feature, or start without --authentication, which lets any \
        client connect without logging in",
        authentication_unsupported_message("in-memory (memory://)", &[] as &[&str])
    );
}

#[test]
fn topition_from_str() -> Result<()> {
    let topition = Topition::from_str("qwerty-2147483647")?;
    assert_eq!("qwerty", topition.topic());
    assert_eq!(i32::MAX, topition.partition());
    Ok(())
}

#[test]
fn topic_with_dashes_in_name() -> Result<()> {
    let topition = Topition::from_str("test-topic-0000000-eFC79C8-2147483647")?;
    assert_eq!("test-topic-0000000-eFC79C8", topition.topic());
    assert_eq!(i32::MAX, topition.partition());
    Ok(())
}

#[test]
fn scram_credential_debug_hides_keys() {
    let credential = ScramCredential {
        salt: Bytes::from_static(b"salt-marker"),
        iterations: 4096,
        stored_key: Bytes::from_static(b"stored-key-secret"),
        server_key: Bytes::from_static(b"server-key-secret"),
    };

    let debug = format!("{credential:?}");

    assert!(!debug.contains("secret"), "{debug}");
    assert!(debug.contains("stored_key: [hidden]"), "{debug}");
    assert!(debug.contains("server_key: [hidden]"), "{debug}");
    assert!(debug.contains("salt-marker"), "{debug}");
    assert!(debug.contains("iterations: 4096"), "{debug}");
}

/// Every engine except SlateDB stores a group as JSON. After an upgrade, the broker reads
/// groups that an earlier version stored, whose members do not have a `client_id` or
/// `client_host` field. If the broker fails to decode such a group, `DescribeGroups` answers
/// `UNKNOWN_SERVER_ERROR` for it. Decoding must give such a member an empty client id and
/// host.
#[test]
fn member_stored_without_client_id_and_host_reads_with_empty_ones() -> serde_json::Result<()> {
    let mut stored = serde_json::to_value(detail_with_one_member(
        GroupState::default(),
        GroupRebalance::default(),
    ))?;
    let member = stored["members"]["member"]
        .as_object_mut()
        .expect("a stored member is a JSON object");
    assert!(member.remove("client_id").is_some());
    assert!(member.remove("client_host").is_some());

    let detail = serde_json::from_value::<GroupDetail>(stored)?;

    let member = &detail.members["member"];
    assert_eq!(
        ("", ""),
        (member.client_id.as_str(), member.client_host.as_str())
    );
    Ok(())
}

/// A member that an earlier version stored has no `session_timeout_ms` field. It must decode
/// with none, so that the coordinator times it on the group's session timeout.
#[test]
fn member_stored_without_a_session_timeout_reads_without_one() -> serde_json::Result<()> {
    let mut detail = detail_with_one_member(GroupState::default(), GroupRebalance::default());
    if let Some(member) = detail.members.get_mut("member") {
        member.session_timeout_ms = Some(10_000);
    }

    let mut stored = serde_json::to_value(detail)?;
    let member = stored["members"]["member"]
        .as_object_mut()
        .expect("a stored member is a JSON object");
    assert!(member.remove("session_timeout_ms").is_some());

    let detail = serde_json::from_value::<GroupDetail>(stored)?;

    assert_eq!(None, detail.members["member"].session_timeout_ms);
    Ok(())
}

/// Returns a detail with one member, in the given group state and rebalance.
fn detail_with_one_member(state: GroupState, rebalance: GroupRebalance) -> GroupDetail {
    GroupDetail {
        members: [(
            "member".into(),
            GroupMember {
                join_response: JoinGroupResponseMember::default().member_id("member".into()),
                last_contact: None,
                ..GroupMember::default()
            },
        )]
        .into(),
        state,
        rebalance: Box::new(rebalance),
        ..GroupDetail::default()
    }
}

/// Returns a forming group state with the `consumer` protocol type and `range` protocol.
fn forming_group_state(leader: Option<&str>) -> GroupState {
    GroupState::Forming {
        protocol_type: Some("consumer".into()),
        protocol_name: Some("range".into()),
        leader: leader.map(Into::into),
    }
}

#[test]
fn group_state_is_the_kafka_classic_group_state() {
    let join_phase = JoinPhase {
        deadline: SystemTime::now(),
        joined: BTreeSet::new(),
        initial_delay: None,
    };

    let formed = GroupState::Formed {
        protocol_type: "consumer".into(),
        protocol_name: "range".into(),
        leader: "member".into(),
        assignments: BTreeMap::new(),
    };

    let in_join_phase = GroupRebalance {
        join_phase: Some(join_phase),
        ..GroupRebalance::default()
    };

    let pending_sync = GroupRebalance {
        pending_sync: Some(PendingSync {
            deadline: SystemTime::now(),
            members: ["member".into()].into(),
        }),
        ..GroupRebalance::default()
    };

    let without_members_in_join_phase = GroupDetail {
        state: forming_group_state(None),
        rebalance: Box::new(in_join_phase.clone()),
        ..GroupDetail::default()
    };

    assert_eq!(
        [
            ConsumerGroupState::Empty,
            ConsumerGroupState::PreparingRebalance,
            ConsumerGroupState::PreparingRebalance,
            ConsumerGroupState::CompletingRebalance,
            ConsumerGroupState::PreparingRebalance,
            ConsumerGroupState::Stable,
        ],
        [
            GroupDetail::default(),
            without_members_in_join_phase,
            detail_with_one_member(forming_group_state(None), in_join_phase),
            detail_with_one_member(forming_group_state(Some("member")), pending_sync),
            detail_with_one_member(
                forming_group_state(Some("member")),
                GroupRebalance::default()
            ),
            detail_with_one_member(formed, GroupRebalance::default()),
        ]
        .each_ref()
        .map(ConsumerGroupState::from)
    );
}

#[test]
fn states_filter_ignores_case_and_surrounding_white_space() {
    assert!(ConsumerGroupState::Stable.matches(Some(&[" stable ".into()])));
}

#[test]
fn states_filter_leaves_out_other_states() {
    assert!(!ConsumerGroupState::Empty.matches(Some(&["Stable".into()])));
}

#[test]
fn states_filter_of_unknown_names_matches_no_state() {
    assert!(!ConsumerGroupState::Empty.matches(Some(&["NoSuchState".into()])));
}

#[test]
fn missing_or_empty_states_filter_matches_every_state() {
    assert_eq!(
        (true, true),
        (
            ConsumerGroupState::Empty.matches(None),
            ConsumerGroupState::Empty.matches(Some(&[]))
        )
    );
}

#[test]
fn storage_error_with_a_code_keeps_that_code() {
    assert_eq!(
        ErrorCode::UnknownServerError,
        Error::Api(ErrorCode::UnknownServerError).error_code(ErrorCode::CoordinatorNotAvailable)
    );
}

#[test]
fn transient_storage_error_answers_the_retriable_code() {
    let error = Error::Io(Arc::new(io::Error::other("connection reset")));

    assert!(error.is_transient());
    assert_eq!(
        ErrorCode::CoordinatorNotAvailable,
        error.error_code(ErrorCode::CoordinatorNotAvailable)
    );
}

#[test]
fn permanent_storage_error_answers_unknown_server_error() {
    for error in [
        Error::Message("connection refused".into()),
        Error::Poison,
        Error::Decode(Bytes::new()),
    ] {
        assert!(!error.is_transient(), "{error:?}");
        assert_eq!(
            ErrorCode::UnknownServerError,
            error.error_code(ErrorCode::CoordinatorNotAvailable),
            "{error:?}"
        );
    }
}

#[tokio::test]
async fn error_from_a_closed_semaphore_or_channel_or_a_cancelled_task_is_transient() {
    let semaphore = tokio::sync::Semaphore::new(0);
    semaphore.close();
    let acquire = semaphore.acquire().await.expect_err("closed semaphore");

    let cancelled = tokio::spawn(std::future::pending::<()>());
    cancelled.abort();
    let cancelled = cancelled.await.expect_err("aborted task");

    for error in [
        Error::from(acquire),
        Error::UnableToSend,
        Error::OneshotRecv,
        Error::Join(Arc::new(cancelled)),
    ] {
        assert!(error.is_transient(), "{error:?}");
    }
}

#[tokio::test]
async fn error_from_a_panicked_task_is_permanent() {
    let panicked = tokio::spawn(async { panic!("injected panic") })
        .await
        .expect_err("panicked task");

    assert!(!Error::Join(Arc::new(panicked)).is_transient());
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_sqlstate_is_transient_unless_its_class_names_a_request_the_server_never_accepts() {
    use tokio_postgres::error::SqlState;

    // A failover and a busy server produce these states, and they clear on their own.
    for sqlstate in [
        SqlState::CONNECTION_FAILURE,
        SqlState::T_R_SERIALIZATION_FAILURE,
        SqlState::READ_ONLY_SQL_TRANSACTION,
        SqlState::LOCK_NOT_AVAILABLE,
        SqlState::ADMIN_SHUTDOWN,
    ] {
        assert!(is_transient_sqlstate(&sqlstate), "{sqlstate:?}");
    }

    for sqlstate in [
        SqlState::INVALID_TEXT_REPRESENTATION,
        SqlState::UNIQUE_VIOLATION,
        SqlState::SYNTAX_ERROR,
        SqlState::INTERNAL_ERROR,
        SqlState::PROGRAM_LIMIT_EXCEEDED,
        SqlState::FEATURE_NOT_SUPPORTED,
        SqlState::CARDINALITY_VIOLATION,
        SqlState::INVALID_CATALOG_NAME,
        SqlState::INVALID_SCHEMA_NAME,
        SqlState::IN_FAILED_SQL_TRANSACTION,
    ] {
        assert!(!is_transient_sqlstate(&sqlstate), "{sqlstate:?}");
    }
}

#[cfg(feature = "dynostore")]
#[test]
fn object_store_error_is_transient_unless_a_retry_cannot_fix_it() {
    let generic = object_store::Error::Generic {
        store: "S3",
        source: "timed out".into(),
    };

    let not_found = object_store::Error::NotFound {
        path: "a".into(),
        source: "missing".into(),
    };

    assert!(Error::from(generic).is_transient());
    assert!(!Error::from(not_found).is_transient());
}

#[test]
fn group_that_storage_could_not_read_is_listed_as_unknown() {
    let listed = ListedGroup::from(&NamedGroupDetail::error_code(
        "group".into(),
        ErrorCode::UnknownServerError,
    ));

    assert_eq!(Some("Unknown".into()), listed.group_state);
}

#[test]
fn redact_url_strips_password_only() -> Result<()> {
    let url = Url::parse("postgres://user:secret@host/db")?;
    let redacted = redact_url(&url);

    assert_eq!(None, redacted.password());
    assert_eq!("user", redacted.username());
    assert_eq!(Some("host"), redacted.host_str());
    assert_eq!("/db", redacted.path());
    assert!(!redacted.as_str().contains("secret"));

    // the original is untouched: it's the value still used to connect
    assert_eq!(Some("secret"), url.password());

    Ok(())
}

#[test]
fn redact_url_leaves_passwordless_url_unchanged() -> Result<()> {
    let url = Url::parse("memory://nisshi/")?;
    assert_eq!(url, redact_url(&url));
    Ok(())
}

#[test]
fn delete_records_cutoff_minus_one_means_high_watermark() {
    let stage = OffsetStage {
        last_stable: 100,
        high_watermark: 100,
        log_start: 10,
    };

    assert_eq!(Ok(100), delete_records_cutoff(-1, &stage));
}

#[test]
fn delete_records_cutoff_rejects_other_negative_offsets() {
    let stage = OffsetStage {
        last_stable: 100,
        high_watermark: 100,
        log_start: 10,
    };

    assert_eq!(
        Err(ErrorCode::OffsetOutOfRange),
        delete_records_cutoff(-2, &stage)
    );

    assert_eq!(
        Err(ErrorCode::OffsetOutOfRange),
        delete_records_cutoff(i64::MIN, &stage)
    );
}

#[test]
fn delete_records_cutoff_rejects_offset_above_high_watermark() {
    let stage = OffsetStage {
        last_stable: 100,
        high_watermark: 100,
        log_start: 10,
    };

    assert_eq!(
        Err(ErrorCode::OffsetOutOfRange),
        delete_records_cutoff(101, &stage)
    );
}

#[test]
fn delete_records_cutoff_at_or_below_log_start_is_a_noop() {
    let stage = OffsetStage {
        last_stable: 100,
        high_watermark: 100,
        log_start: 10,
    };

    // Exactly at the current log start: unchanged.
    assert_eq!(Ok(10), delete_records_cutoff(10, &stage));

    // Below the current log start: the log start never moves backward.
    assert_eq!(Ok(10), delete_records_cutoff(0, &stage));
}

#[test]
fn delete_records_cutoff_within_range_uses_requested_offset() {
    let stage = OffsetStage {
        last_stable: 100,
        high_watermark: 100,
        log_start: 10,
    };

    assert_eq!(Ok(50), delete_records_cutoff(50, &stage));
}

#[test]
fn delete_records_cutoff_allows_explicit_high_watermark() {
    let stage = OffsetStage {
        last_stable: 100,
        high_watermark: 100,
        log_start: 10,
    };

    assert_eq!(Ok(100), delete_records_cutoff(100, &stage));
}

#[test]
fn delete_records_cutoff_on_empty_partition() {
    // A brand new partition: high_watermark == log_start == 0.
    let stage = OffsetStage {
        last_stable: 0,
        high_watermark: 0,
        log_start: 0,
    };

    assert_eq!(Ok(0), delete_records_cutoff(-1, &stage));
    assert_eq!(Ok(0), delete_records_cutoff(0, &stage));
    assert_eq!(
        Err(ErrorCode::OffsetOutOfRange),
        delete_records_cutoff(1, &stage)
    );
}

fn log_file_path() -> Result<String> {
    thread::current()
        .name()
        .ok_or(Error::Message(String::from("unnamed thread")))
        .map(|name| format!("../logs/{}/{name}.log", env!("CARGO_PKG_NAME")))
}

fn init_tracing() -> Result<DefaultGuard> {
    Ok(tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_level(true)
            .with_line_number(true)
            .with_thread_names(false)
            .with_env_filter(
                EnvFilter::from_default_env()
                    .add_directive(format!("{}=debug", env!("CARGO_CRATE_NAME")).parse()?),
            )
            .with_writer(
                log_file_path()
                    .and_then(|path| File::create(path).map_err(Into::into))
                    .map(Arc::new)?,
            )
            .finish(),
    ))
}

#[test]
fn builder_storage_does_not_log_password() -> Result<()> {
    let _guard = init_tracing()?;

    // Exercises `Builder::storage`, which used to `debug!(%storage)`
    // the raw URL (nisshi-storage/src/lib.rs).
    _ = StorageContainer::builder().storage(Url::parse("postgres://user:secret@host/db")?);

    let log = std::fs::read_to_string(log_file_path()?)?;
    assert!(!log.contains("secret"));
    assert!(log.contains("user@host"));

    Ok(())
}

#[tokio::test]
async fn feature_not_enabled_error_does_not_leak_password() -> Result<()> {
    // No factories are registered on a bare `StorageContainer::builder()`
    // (those come from the storage backend crates, e.g.
    // `nisshi-storage-sql`), so this always falls into the
    // `Error::NoEngineForScheme` branch regardless of scheme, which used
    // to embed the raw, unredacted URL in its `message` field.
    let err = StorageContainer::builder()
        .node_id(1)
        .cluster_id("test")
        .advertised_listener(Url::parse("tcp://localhost:9092")?)
        .storage(Url::parse("postgres://user:secret@host/db")?)
        .build()
        .await
        .unwrap_err();

    let message = err.to_string();
    assert!(!message.contains("secret"));
    assert!(message.contains("user@host"));

    Ok(())
}

/// An engine that keeps no credentials, and panics if the builder asks it to build.
#[derive(Debug)]
struct PanicsOnBuild;

impl Display for PanicsOnBuild {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("stub (stub://)")
    }
}

#[async_trait]
impl StorageFactory for PanicsOnBuild {
    fn scheme(&self) -> Result<Regex> {
        Regex::new("stub").map_err(Into::into)
    }

    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities::default()
    }

    async fn build(&self, _: StorageFactoryConfiguration) -> Result<ArcDynStorage> {
        panic!("the engine was built before the capability check");
    }
}

/// The check that refuses an engine without user credentials runs before the factory
/// connects, so a refused engine is never built: a check moved after `build` panics here
/// on every machine, with or without a reachable storage service.
#[tokio::test]
async fn credentials_check_runs_before_the_engine_is_built() -> Result<()> {
    let mut builder = StorageContainer::builder();
    builder.with_factory(Arc::new(PanicsOnBuild));

    let refused = builder
        .node_id(1)
        .cluster_id("test")
        .advertised_listener(Url::parse("tcp://localhost:9092")?)
        .storage(Url::parse("stub://bucket")?)
        .user_credentials_required(true)
        .silent(true)
        .build()
        .await;

    assert_matches!(
        &refused,
        Err(Error::AuthenticationUnsupported { engine, supported })
            if engine == "stub (stub://)" && supported.is_empty(),
        "{refused:?}"
    );

    Ok(())
}

/// An engine that keeps credentials, for `scheme`, and panics if the builder asks it to
/// build.
#[derive(Debug)]
struct KeepsCredentials {
    scheme: &'static str,
}

impl Display for KeepsCredentials {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "keeps credentials ({}://)", self.scheme)
    }
}

#[async_trait]
impl StorageFactory for KeepsCredentials {
    fn scheme(&self) -> Result<Regex> {
        Regex::new(&format!("^{}$", self.scheme)).map_err(Into::into)
    }

    fn capabilities(&self) -> StorageCapabilities {
        StorageCapabilities {
            user_credentials: true,
        }
    }

    async fn build(&self, _: StorageFactoryConfiguration) -> Result<ArcDynStorage> {
        panic!("the engine was built before the capability check");
    }
}

/// The refusal names only the engines that another URL would reach. The credential-keeping
/// engine for `stub://` comes after the engine that the URL picks, so a `stub://` URL never
/// reaches it, and naming it would send the operator back to the URL that failed.
#[tokio::test]
async fn credentials_refusal_leaves_out_an_engine_that_the_failed_url_cannot_reach() -> Result<()> {
    let mut builder = StorageContainer::builder();
    builder.with_factory(Arc::new(PanicsOnBuild));
    builder.with_factory(Arc::new(KeepsCredentials { scheme: "stub" }));
    builder.with_factory(Arc::new(KeepsCredentials { scheme: "other" }));

    let refused = builder
        .node_id(1)
        .cluster_id("test")
        .advertised_listener(Url::parse("tcp://localhost:9092")?)
        .storage(Url::parse("stub://bucket")?)
        .user_credentials_required(true)
        .silent(true)
        .build()
        .await;

    assert_matches!(
        &refused,
        Err(Error::AuthenticationUnsupported { supported, .. })
            if supported == &["keeps credentials (other://)"],
        "{refused:?}"
    );

    Ok(())
}

#[test]
fn reject_unrecognized_options_accepts_listed_keys() -> Result<()> {
    reject_unrecognized_options(&Url::parse("sqlite://nisshi.db")?, &[])?;
    reject_unrecognized_options(
        &Url::parse("sqlite://nisshi.db?vacuum_into=/tmp/x&mode=memory")?,
        &["vacuum_into", "mode"],
    )
}

#[test]
fn reject_unrecognized_options_names_unknown_key_and_scheme() -> Result<()> {
    let error = reject_unrecognized_options(
        &Url::parse("sqlite://nisshi.db?vacuum_onto=/tmp/x")?,
        &["vacuum_into"],
    )
    .unwrap_err();

    assert!(
        matches!(
            &error,
            Error::UnrecognizedStorageOption { scheme, option }
                if scheme == "sqlite" && option == "vacuum_onto"
        ),
        "{error:?}"
    );

    Ok(())
}

fn parse_mode(storage: &str) -> Result<Option<String>> {
    parse_storage_option(&Url::parse(storage)?, "mode", "fast or slow", |value| {
        ["fast", "slow"].contains(&value).then(|| value.to_owned())
    })
}

#[test]
fn parse_storage_option_without_the_option_returns_none() -> Result<()> {
    assert_eq!(None, parse_mode("sqlite://nisshi.db")?);
    assert_eq!(None, parse_mode("sqlite://nisshi.db?other=fast")?);
    Ok(())
}

#[test]
fn parse_storage_option_returns_the_parsed_value() -> Result<()> {
    assert_eq!(
        Some("fast".to_owned()),
        parse_mode("sqlite://nisshi.db?mode=fast")?
    );
    Ok(())
}

#[test]
fn parse_storage_option_uses_the_last_occurrence() -> Result<()> {
    assert_eq!(
        Some("slow".to_owned()),
        parse_mode("sqlite://nisshi.db?mode=fast&mode=slow")?
    );
    Ok(())
}

#[test]
fn parse_storage_option_names_the_scheme_option_value_and_hint() {
    assert_matches!(
        parse_mode("sqlite://nisshi.db?mode=Fast"),
        Err(Error::InvalidStorageOptionValue { scheme, option, value, expected })
            if scheme == "sqlite"
                && option == "mode"
                && value == "Fast"
                && expected == "fast or slow"
    );
}

/// A value that doesn't parse is an error wherever it is, even when another
/// occurrence of the option parses.
#[test]
fn parse_storage_option_rejects_any_occurrence_that_does_not_parse() {
    for storage in [
        "sqlite://nisshi.db?mode=Fast&mode=slow",
        "sqlite://nisshi.db?mode=slow&mode=Fast",
    ] {
        assert_matches!(
            parse_mode(storage),
            Err(Error::InvalidStorageOptionValue { value, .. }) if value == "Fast",
            "{storage}"
        );
    }
}
