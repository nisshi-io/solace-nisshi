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

//! The metric name that opentelemetry-prometheus renders for an instrument.
//!
//! opentelemetry-prometheus 0.33.1 computes the name in private code, so this module copies its
//! rules from [`lib.rs`] and [`utils.rs`]. The copy must match the exporter's naming. If it does
//! not, the allow-list drops the listed instrument from the scrape and the renderer warns that
//! the family matches no instrument. The integration test
//! `each_unit_and_kind_renders_under_its_listed_name` fails when a version bump changes the
//! naming. The copy assumes the exporter's default naming settings (no namespace, unit suffixes,
//! counter suffixes), so a reader option that changes one of them must also change this module.
//!
//! [`lib.rs`]: https://github.com/open-telemetry/opentelemetry-rust/blob/opentelemetry-prometheus-0.33.1/opentelemetry-prometheus/src/lib.rs
//! [`utils.rs`]: https://github.com/open-telemetry/opentelemetry-rust/blob/opentelemetry-prometheus-0.33.1/opentelemetry-prometheus/src/utils.rs

use opentelemetry_sdk::metrics::InstrumentKind;

/// Units that render only their per-unit part: `s/h` renders as `per_hour`.
const UNITS_WITHOUT_PER_FORM: [&str; 8] = ["1", "d", "h", "min", "s", "ms", "us", "ns"];

/// Returns the name of the metric family that the exporter renders for an instrument with this
/// name, unit and kind.
pub(super) fn rendered_name(name: &str, unit: &str, kind: InstrumentKind) -> String {
    let mut rendered = sanitized(name);

    if let Some(suffix) = unit_suffix(unit) {
        rendered.push('_');
        rendered.push_str(&suffix);
    }

    // The exporter renders a monotonic sum as a counter and appends `_total`, also to a name
    // that already ends in it. Without a view that changes the aggregation, only these kinds
    // aggregate to a monotonic sum.
    if matches!(
        kind,
        InstrumentKind::Counter | InstrumentKind::ObservableCounter
    ) {
        rendered.push_str("_total");
    }

    rendered
}

/// Replaces each character that a Prometheus name cannot hold with `_`, and prefixes `_` to a
/// name that starts with a digit. The exporter keeps the characters before the first one it
/// replaces, also a non-ASCII letter, as this does.
fn sanitized(name: &str) -> String {
    let Some((first_invalid, first)) = name.char_indices().find(|(index, character)| {
        (*index == 0 && character.is_ascii_digit())
            || (!character.is_alphanumeric() && *character != '_' && *character != ':')
    }) else {
        return name.to_owned();
    };

    let prefix = if first_invalid == 0 && first.is_ascii_digit() {
        "_"
    } else {
        ""
    };
    let (valid, rest) = name.split_at(first_invalid);

    prefix
        .chars()
        .chain(valid.chars())
        .chain(rest.chars().map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' || character == ':' {
                character
            } else {
                '_'
            }
        }))
        .collect()
}

/// Returns the suffix that the exporter appends for a unit, or `None` for no unit, an
/// annotation such as `{request}`, or a unit it does not know.
fn unit_suffix(unit: &str) -> Option<String> {
    if unit.is_empty() {
        return None;
    }

    if let Some(suffix) = unit_name(unit) {
        return Some(suffix.to_owned());
    }

    let (first, second) = unit.split_once('/')?;
    let per = per_unit_name(second)?;

    match unit_name(first) {
        Some(first_name) if !UNITS_WITHOUT_PER_FORM.contains(&first) => {
            Some(format!("{first_name}_per_{per}"))
        }
        _ => Some(format!("per_{per}")),
    }
}

fn unit_name(unit: &str) -> Option<&'static str> {
    Some(match unit {
        "d" => "days",
        "h" => "hours",
        "min" => "minutes",
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        "By" | "B" => "bytes",
        "KiBy" => "kibibytes",
        "MiBy" => "mebibytes",
        "GiBy" => "gibibytes",
        "TiBy" => "tibibytes",
        "KBy" | "KB" => "kilobytes",
        "MBy" | "MB" => "megabytes",
        "GBy" | "GB" => "gigabytes",
        "TBy" | "TB" => "terabytes",
        "m" => "meters",
        "V" => "volts",
        "A" => "amperes",
        "J" => "joules",
        "W" => "watts",
        "g" => "grams",
        "Cel" => "celsius",
        "Hz" => "hertz",
        "1" => "ratio",
        "%" => "percent",
        _ => return None,
    })
}

fn per_unit_name(unit: &str) -> Option<&'static str> {
    Some(match unit {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        "mo" => "month",
        "y" => "year",
        _ => return None,
    })
}
