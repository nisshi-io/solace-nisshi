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

//! Limits what the scrape carries to what the reader's allow-lists name.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Mutex, OnceLock},
};

use opentelemetry::Key;
use opentelemetry_sdk::{Resource, metrics::Instrument};
use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};
use tracing::warn;

use super::naming;

#[cfg(test)]
mod tests;

/// The name and help text of the family that describes the target. They must match
/// opentelemetry-prometheus's own, because the filter replaces that family.
const TARGET_INFO_NAME: &str = "target_info";
const TARGET_INFO_HELP: &str = "Target metadata";

/// Removes from the gathered families what the reader's allow-lists leave out.
#[derive(Debug, Default)]
pub(super) struct ScrapeFilter {
    instruments: Option<InstrumentAllowList>,
    /// The `target_info` that the scrape carries instead of upstream's, when a list is set.
    target_info: Option<TargetInfo>,
}

/// What [`ScrapeFilter::admitted`] keeps, and the names it drops for a reason to report.
#[derive(Debug)]
pub(super) struct Admitted {
    pub(super) families: Vec<MetricFamily>,
    /// Names that a listed instrument shares with an instrument the allow-list leaves out, or
    /// with `target_info`. The scrape cannot tell their series apart, so it drops them.
    pub(super) shared: Vec<String>,
    /// Names that no instrument renders to by [`naming::rendered_name`]. Only a change in the
    /// exporter's naming produces one.
    pub(super) unmatched: Vec<String>,
}

#[derive(Debug)]
struct InstrumentAllowList {
    /// The listed instrument names, in ASCII lower case.
    names: HashSet<String>,
    /// Each rendered name of an instrument that the provider created, and whether a listed
    /// instrument, an unlisted one or both render to it.
    rendered: Mutex<HashMap<String, Origin>>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Origin {
    listed: bool,
    unlisted: bool,
}

#[derive(Debug)]
struct TargetInfo {
    keys: HashSet<Key>,
    /// The family built from the provider's resource. It holds `None` when the resource is
    /// empty, because opentelemetry-prometheus then renders no `target_info`.
    family: OnceLock<Option<MetricFamily>>,
}

impl ScrapeFilter {
    /// Returns a filter for these allow-lists. With an instrument allow-list and no
    /// `target_info` keys, `target_info` carries no resource attribute.
    pub(super) fn new(
        instrument_names: Option<HashSet<String>>,
        target_info_keys: Option<HashSet<Key>>,
    ) -> Self {
        let target_info_keys =
            target_info_keys.or_else(|| instrument_names.as_ref().map(|_| HashSet::new()));

        Self {
            instruments: instrument_names.map(|names| InstrumentAllowList {
                names: names
                    .into_iter()
                    .map(|name| name.to_ascii_lowercase())
                    .collect(),
                rendered: Mutex::default(),
            }),
            target_info: target_info_keys.map(|keys| TargetInfo {
                keys,
                family: OnceLock::new(),
            }),
        }
    }

    pub(super) fn has_instrument_allow_list(&self) -> bool {
        self.instruments.is_some()
    }

    /// Records the name that `instrument` renders to, and whether the allow-list lists it.
    /// The provider calls this from a view when it creates an instrument, once for each reader.
    ///
    /// The list matches names ASCII-case-insensitively, because the SDK treats two names that
    /// differ only in case as one instrument and records both into the stream of the first.
    pub(super) fn observe(&self, instrument: &Instrument) {
        let Some(instruments) = &self.instruments else {
            return;
        };

        let listed = instruments
            .names
            .contains(&instrument.name().to_ascii_lowercase());
        let name = naming::rendered_name(instrument.name(), instrument.unit(), instrument.kind());
        let mut rendered = instruments
            .rendered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let origin = rendered.entry(name).or_default();
        if listed {
            origin.listed = true;
        } else {
            origin.unlisted = true;
        }
    }

    /// Builds the `target_info` that the filter renders from the provider's resource.
    ///
    /// If two selected keys share a label name, such as `a.b` and `a_b`, the family carries
    /// neither, and this logs a warning with the label name. A label with both values joined,
    /// as a series gets from the resource selector, would match neither attribute.
    pub(super) fn use_resource(&self, resource: &Resource) {
        if let Some(target_info) = &self.target_info {
            _ = target_info.family.set(
                (!resource.is_empty()).then(|| target_info_family(resource, &target_info.keys)),
            );
        }
    }

    /// Returns the families that the scrape carries, out of the families that a collection
    /// gathered.
    pub(super) fn admitted(&self, families: Vec<MetricFamily>) -> Admitted {
        let mut admitted = Admitted {
            families: Vec::with_capacity(families.len()),
            shared: Vec::new(),
            unmatched: Vec::new(),
        };
        // The caller gathers before this call, and this takes the lock only now, for two
        // reasons. An observable callback runs inside the gather, and a callback that creates
        // its instrument again runs the view, which takes this lock: holding it across the
        // gather would deadlock. And the view records an instrument before the SDK registers
        // its stream, so after the gather the table holds every gathered family's instrument,
        // and a family that matches none is never a race.
        let rendered = self.instruments.as_ref().map(|instruments| {
            instruments
                .rendered
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
        });
        for family in families {
            if family.name() == TARGET_INFO_NAME {
                if rendered
                    .as_ref()
                    .and_then(|rendered| rendered.get(TARGET_INFO_NAME))
                    .is_some_and(|origin| origin.listed)
                {
                    admitted.shared.push(TARGET_INFO_NAME.to_owned());
                }
                match &self.target_info {
                    None => admitted.families.push(family),
                    // The reader sets the built family when it joins a provider, and collection
                    // fails until then, so the built family is always set here. If it is not,
                    // the scrape drops `target_info` rather than show every resource attribute.
                    Some(target_info) => {
                        if let Some(Some(built)) = target_info.family.get() {
                            admitted.families.push(built.clone());
                        }
                    }
                }
                continue;
            }

            let Some(rendered) = &rendered else {
                admitted.families.push(family);
                continue;
            };
            match rendered.get(family.name()) {
                Some(Origin {
                    listed: true,
                    unlisted: false,
                }) => admitted.families.push(family),
                Some(Origin {
                    listed: true,
                    unlisted: true,
                }) => admitted.shared.push(family.name().to_owned()),
                Some(Origin { listed: false, .. }) => {}
                None => admitted.unmatched.push(family.name().to_owned()),
            }
        }

        admitted
    }
}

fn target_info_family(resource: &Resource, keys: &HashSet<Key>) -> MetricFamily {
    let mut values_by_label = BTreeMap::<String, Vec<String>>::new();
    for (key, value) in resource.iter().filter(|(key, _)| keys.contains(*key)) {
        values_by_label
            .entry(label_name(key.as_str()))
            .or_default()
            .push(value.to_string());
    }

    let mut labels = Vec::with_capacity(values_by_label.len());
    for (name, values) in values_by_label {
        let Ok([value]) = <[String; 1]>::try_from(values) else {
            warn!(
                label = name,
                "two selected resource attributes render to this label name, so target_info \
                 carries neither"
            );
            continue;
        };

        let mut label = LabelPair::default();
        label.set_name(name);
        label.set_value(value);
        labels.push(label);
    }

    let mut gauge = Gauge::default();
    gauge.set_value(1.0);

    let mut metric = Metric::default();
    metric.set_label(labels);
    metric.set_gauge(gauge);

    let mut family = MetricFamily::default();
    family.set_name(TARGET_INFO_NAME.to_owned());
    family.set_help(TARGET_INFO_HELP.to_owned());
    family.set_field_type(MetricType::GAUGE);
    family.set_metric(vec![metric]);
    family
}

/// Returns the label name that opentelemetry-prometheus gives a resource attribute key: each
/// character other than an ASCII letter, digit or `:` becomes `_`. It must match upstream's
/// `sanitize_prom_kv`, or a selected attribute renders under another name than on a series.
fn label_name(key: &str) -> String {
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
