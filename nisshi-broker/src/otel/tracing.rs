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

use crate::{Result, TracingFormat};
use opentelemetry_sdk::trace::SdkTracerProvider;
use tracing::{Level, Subscriber};
use tracing_subscriber::{
    EnvFilter, Layer,
    filter::{FilterExt, LevelFilter, filter_fn},
    fmt::{format::FmtSpan, writer::BoxMakeWriter},
    layer::{Filter, SubscriberExt},
    util::SubscriberInitExt,
};

#[derive(Debug)]
pub(super) struct Guard {
    tracer: Option<SdkTracerProvider>,
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(tracer) = self.tracer.as_ref()
            && let Err(err) = tracer.shutdown()
        {
            eprintln!("{err:?}")
        }
    }
}

/// The log filter, built from the `RUST_LOG` environment variable.
fn log_filter<S: Subscriber>() -> Result<impl Filter<S> + use<S>> {
    log_filter_from(std::env::var("RUST_LOG").ok().as_deref())
}

/// The log filter for a `RUST_LOG` value, `None` when it is unset.
///
/// The level is `warn` when `rust_log` is unset or empty, so warnings such
/// as deprecation notices show on a default run; any directives in `rust_log`
/// replace that default. Malformed directives are ignored, as they always
/// have been.
///
/// `reqsign_core` events above `info` are dropped whatever `rust_log` says.
/// reqsign-core 3.3.2 logs each credential provider it tries at `debug`, and
/// reqsign-aws-core 3.2.0's `StaticCredentialProvider` derives `Debug` over
/// `secret_access_key` and `session_token` without redaction, so
/// `RUST_LOG=debug` (routine when troubleshooting, and what CI's test job
/// uses) would print AWS secrets in cleartext through this subscriber's `log`
/// compatibility layer. The cap is a second filter beside the `EnvFilter`
/// instead of a directive in it, because a directive sets a level, and would
/// raise `reqsign_core` to `info` under `warn,nisshi_broker=debug` or
/// `error,foo=debug`.
fn log_filter_from<S: Subscriber>(rust_log: Option<&str>) -> Result<impl Filter<S> + use<S>> {
    let env = EnvFilter::builder()
        .with_default_directive(LevelFilter::WARN.into())
        .parse_lossy(rust_log.unwrap_or_default());

    // A `filter_fn` has no max level hint, and `And` takes the lesser of its
    // two hints, so without one here the combined filter reports none. `init`
    // passes that hint to `LogTracer` as the `log` crate's max level, and
    // `log` records would then all reach the `EnvFilter`. TRACE tells `And`
    // that this filter limits nothing by level, so the `EnvFilter`'s hint wins.
    let reqsign_core_cap = filter_fn(|metadata| {
        !(is_reqsign_core(metadata.target()) && *metadata.level() > Level::INFO)
    })
    .with_max_level_hint(LevelFilter::TRACE);

    Ok(env.and(reqsign_core_cap))
}

/// Whether `target` is the `reqsign_core` crate or one of its modules.
fn is_reqsign_core(target: &str) -> bool {
    target == "reqsign_core" || target.starts_with("reqsign_core::")
}

/// Where the log lines go: stdout, or stderr for a client tool whose stdout carries its result.
fn log_writer(to_stderr: bool) -> BoxMakeWriter {
    if to_stderr {
        BoxMakeWriter::new(std::io::stderr)
    } else {
        BoxMakeWriter::new(std::io::stdout)
    }
}

pub(super) fn init_tracing_subscriber(
    tracing_format: TracingFormat,
    to_stderr: bool,
) -> Result<Guard> {
    // let provider = init_tracer_provider()?;

    // let tracer = provider.tracer(format!("{}-otel-subscriber", env!("CARGO_PKG_NAME")));

    match tracing_format {
        TracingFormat::Text => tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(log_writer(to_stderr))
                    .with_level(true)
                    .with_line_number(true)
                    .with_thread_ids(false)
                    .with_span_events(FmtSpan::FULL)
                    .with_filter(log_filter()?),
            )
            // .with(OpenTelemetryLayer::new(tracer))
            .init(),

        TracingFormat::Json => tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .with_writer(log_writer(to_stderr))
                    .json()
                    .with_filter(log_filter()?),
            )
            // .with(OpenTelemetryLayer::new(tracer))
            .init(),
    }

    Ok(Guard { tracer: None })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tracing::{
        Metadata,
        callsite::{DefaultCallsite, Identifier},
        field::FieldSet,
        metadata::Kind,
    };

    /// A `'static` event metadata with the given target and level, built as the `event!`
    /// macros build theirs. Nothing registers its callsite, so no process-wide state changes.
    macro_rules! metadata {
        ($target:expr, $level:expr) => {{
            static META: Metadata<'static> = Metadata::new(
                "test",
                $target,
                $level,
                None,
                None,
                None,
                FieldSet::new(&[], Identifier(&CALLSITE)),
                Kind::EVENT,
            );
            static CALLSITE: DefaultCallsite = DefaultCallsite::new(&META);
            &META
        }};
    }

    const HERE: &str = module_path!();

    /// Whether a subscriber filtered by `rust_log` enables `meta`, without reading or changing
    /// the process environment.
    ///
    /// This asks `Subscriber::register_callsite` and not `enabled!`. `enabled!` caches an
    /// interest on its callsite, shared by every thread, and combines the interest of every
    /// live dispatcher in the process. A test that holds another dispatcher, in this module or
    /// not, then turns a `false` into a `true`. The `EnvFilter` here has no span directive and
    /// `filter_fn` reads only metadata, so the answer is always or never, never sometimes.
    fn enables(rust_log: Option<&str>, meta: &'static Metadata<'static>) -> Result<bool> {
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_writer(std::io::sink)
                .with_filter(log_filter_from(rust_log)?),
        );
        let interest = Subscriber::register_callsite(&subscriber, meta);
        assert!(!interest.is_sometimes(), "{rust_log:?} {meta:?}");
        Ok(interest.is_always())
    }

    #[test]
    fn unset_rust_log_enables_warn_but_not_info() -> Result<()> {
        assert!(enables(None, metadata!(HERE, Level::WARN))?);
        assert!(!enables(None, metadata!(HERE, Level::INFO))?);
        Ok(())
    }

    #[test]
    fn empty_rust_log_enables_warn_but_not_info() -> Result<()> {
        assert!(enables(Some(""), metadata!(HERE, Level::WARN))?);
        assert!(!enables(Some(""), metadata!(HERE, Level::INFO))?);
        Ok(())
    }

    #[test]
    fn explicit_rust_log_replaces_the_default() -> Result<()> {
        assert!(enables(Some("debug"), metadata!(HERE, Level::DEBUG))?);

        assert!(enables(Some("error"), metadata!(HERE, Level::ERROR))?);
        assert!(!enables(Some("error"), metadata!(HERE, Level::WARN))?);
        Ok(())
    }

    #[test]
    fn malformed_rust_log_is_ignored() -> Result<()> {
        assert!(enables(Some("=nonsense=["), metadata!(HERE, Level::WARN))?);
        assert!(!enables(Some("=nonsense=["), metadata!(HERE, Level::INFO))?);
        Ok(())
    }

    #[test]
    fn reqsign_core_stays_capped_at_info_under_debug() -> Result<()> {
        let debug = Some("debug");
        assert!(enables(debug, metadata!("reqsign_core", Level::INFO))?);
        assert!(!enables(debug, metadata!("reqsign_core", Level::DEBUG))?);
        assert!(enables(debug, metadata!("other_crate", Level::DEBUG))?);
        Ok(())
    }

    #[test]
    fn reqsign_core_is_capped_at_info_under_mixed_filters() -> Result<()> {
        for rust_log in [
            "warn,nisshi_broker=debug",
            "error,foo=debug",
            "info,reqsign_core=debug",
            "warn,reqsign_core=trace",
            "trace",
        ] {
            let debug = enables(Some(rust_log), metadata!("reqsign_core", Level::DEBUG))?;
            assert!(!debug, "{rust_log}");
        }
        Ok(())
    }

    #[test]
    fn reqsign_core_keeps_the_level_the_filter_gives_it() -> Result<()> {
        let rust_log = Some("warn,nisshi_broker=debug");
        assert!(enables(rust_log, metadata!("reqsign_core", Level::WARN))?);
        assert!(!enables(rust_log, metadata!("reqsign_core", Level::INFO))?);
        assert!(!enables(
            rust_log,
            metadata!("reqsign_core::sign", Level::DEBUG)
        )?);
        assert!(!enables(
            rust_log,
            metadata!("reqsign_core_other", Level::INFO)
        )?);
        assert!(enables(rust_log, metadata!("nisshi_broker", Level::DEBUG))?);
        Ok(())
    }

    #[test]
    fn reqsign_core_is_not_raised_to_info_by_a_quiet_filter() -> Result<()> {
        for rust_log in [None, Some(""), Some("warn"), Some("error")] {
            let info = enables(rust_log, metadata!("reqsign_core", Level::INFO))?;
            assert!(!info, "{rust_log:?}");
        }
        Ok(())
    }

    #[test]
    fn max_level_hint_follows_the_env_filter() -> Result<()> {
        for (rust_log, expected) in [
            (None, LevelFilter::WARN),
            (Some("debug"), LevelFilter::DEBUG),
            (Some("warn,nisshi_broker=debug"), LevelFilter::DEBUG),
        ] {
            let subscriber = tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .with_writer(std::io::sink)
                    .with_filter(log_filter_from(rust_log)?),
            );
            assert_eq!(
                Subscriber::max_level_hint(&subscriber),
                Some(expected),
                "{rust_log:?}"
            );
        }
        Ok(())
    }
}
