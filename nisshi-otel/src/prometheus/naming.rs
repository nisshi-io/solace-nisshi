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

//! The names that the Prometheus exporter renders: an instrument's metric name, a resource
//! attribute's label name, and `target_info`.
//!
//! The exporter, opentelemetry-prometheus 0.33.1, computes these names in private code, so this
//! module copies its rules from [`lib.rs`] and [`utils.rs`]. The copy must match the exporter.
//! With an instrument allow-list, the reader drops a family it cannot match to any
//! instrument and logs an error. A changed name could match a different instrument and
//! escape that check. The workspace pins the exporter so each upgrade can be checked
//! against the tests that render units and instrument kinds through the exporter.
//!
//! The copy assumes the exporter's default naming settings (no namespace, unit suffixes,
//! counter suffixes), so a reader option that changes one of them must also change this module.
//! It also assumes that no view renames a stream, because the allow-list reads the
//! instrument's name and the exporter reads the stream's.
//!
//! [`lib.rs`]: https://github.com/open-telemetry/opentelemetry-rust/blob/opentelemetry-prometheus-0.33.1/opentelemetry-prometheus/src/lib.rs
//! [`utils.rs`]: https://github.com/open-telemetry/opentelemetry-rust/blob/opentelemetry-prometheus-0.33.1/opentelemetry-prometheus/src/utils.rs

use opentelemetry_sdk::metrics::InstrumentKind;

/// The name of the family that describes the target.
pub(super) const TARGET_INFO_NAME: &str = "target_info";

/// The help text of the family that describes the target.
pub(super) const TARGET_INFO_HELP: &str = "Target metadata";

/// Units that the exporter drops before `/`: `s/h` renders as `per_hour`.
const UNITS_DROPPED_BEFORE_PER: [&str; 8] = ["1", "d", "h", "min", "s", "ms", "us", "ns"];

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

/// Returns the label name that the exporter gives a resource attribute key: each character
/// other than an ASCII letter, digit or `:` becomes `_`.
pub(super) fn label_name(key: &str) -> String {
    key.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == ':' {
                character
            } else {
                '_'
            }
        })
        .collect()
}

/// Returns `name` with `_` in place of each character that a Prometheus name cannot hold, from
/// the first such character on, and with `_` before a leading digit. The characters before the
/// first replaced one stay, a non-ASCII letter among them, as the exporter keeps them.
fn sanitized(name: &str) -> String {
    let Some((first_invalid, first_invalid_character)) =
        name.char_indices().find(|(index, character)| {
            (*index == 0 && character.is_ascii_digit())
                || (!character.is_alphanumeric() && *character != '_' && *character != ':')
        })
    else {
        return name.to_owned();
    };

    let prefix = if first_invalid == 0 && first_invalid_character.is_ascii_digit() {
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

    let (numerator, denominator) = unit.split_once('/')?;
    let per_name = per_unit_name(denominator)?;

    match unit_name(numerator) {
        Some(numerator_name) if !UNITS_DROPPED_BEFORE_PER.contains(&numerator) => {
            Some(format!("{numerator_name}_per_{per_name}"))
        }
        _ => Some(format!("per_{per_name}")),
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
