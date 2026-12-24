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
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
};

use opentelemetry::{Key, Value};
use opentelemetry_sdk::{
    Resource,
    metrics::{Instrument, Stream},
};
use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};
use tracing::warn;

use super::naming::{self, TARGET_INFO_HELP, TARGET_INFO_NAME};

/// Removes from the gathered families what the reader's allow-lists leave out, and replaces
/// `target_info` with one that carries only the selected resource attributes.
#[derive(Debug)]
pub(super) struct ScrapeFilter {
    instrument_allow_list: Option<Arc<InstrumentAllowList>>,
    /// The `target_info` that the scrape carries instead of the exporter's, when a list is set.
    target_info: Option<TargetInfo>,
}

/// The families that [`ScrapeFilter::admitted`] keeps, and what it left out that the operator
/// needs to know about.
#[derive(Debug)]
pub(super) struct FilteredFamilies {
    pub(super) families: Vec<MetricFamily>,
    pub(super) drops: Vec<ReportedDrop>,
}

/// A family, or a list entry, that the scrape leaves out for a reason the operator can fix or
/// report.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) enum ReportedDrop {
    /// Listed and unlisted instruments could render to this metric name.
    SharedName {
        metric: String,
        listed: Vec<String>,
        unlisted: Vec<String>,
    },
    /// Instruments render to `target_info`, which the scrape keeps for the resource. The
    /// instrument names are empty without an instrument allow-list.
    TargetInfoName { instruments: Vec<String> },
    /// No observed instrument maps to this family under [`naming::rendered_name`].
    UnmatchedName { metric: String },
    /// The entry matches a rendered name but no instrument name seen so far.
    RenderedNameEntry { entry: String, instrument: String },
}

#[derive(Debug)]
struct InstrumentAllowList {
    /// The listed instrument names, in ASCII lower case.
    names: HashSet<String>,
    observed: Mutex<ObservedInstruments>,
}

/// What the view has recorded of the instruments that the provider created.
#[derive(Debug, Default)]
struct ObservedInstruments {
    /// The SDK runs the view before it reuses a stream, so a spelling here can differ from
    /// the name the exporter sees.
    by_rendered_name: HashMap<String, RenderingInstruments>,
    matched_entries: HashSet<String>,
    /// Each list entry that is the rendered name of an unlisted instrument, in lower case, with
    /// that instrument's name.
    rendered_name_entries: BTreeMap<String, String>,
}

/// The names of the listed and the unlisted instruments that render to one metric name.
#[derive(Debug, Default)]
struct RenderingInstruments {
    listed: BTreeSet<String>,
    unlisted: BTreeSet<String>,
}

#[derive(Debug)]
struct TargetInfo {
    keys: HashSet<Key>,
    /// The family built from the provider's resource. It holds `None` when the resource is
    /// empty, because the exporter then renders no `target_info`.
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
            instrument_allow_list: instrument_names.map(|names| {
                Arc::new(InstrumentAllowList {
                    names: names
                        .into_iter()
                        .map(|name| name.to_ascii_lowercase())
                        .collect(),
                    observed: Mutex::default(),
                })
            }),
            target_info: target_info_keys.map(|keys| TargetInfo {
                keys,
                family: OnceLock::new(),
            }),
        }
    }

    /// Returns the view that records each instrument the provider creates, when the filter has
    /// an instrument allow-list. The view returns `None`, so the SDK gives each instrument its
    /// default stream for every reader of the provider.
    pub(super) fn instrument_view(
        &self,
    ) -> Option<impl Fn(&Instrument) -> Option<Stream> + Send + Sync + 'static> {
        let instrument_allow_list = Arc::clone(self.instrument_allow_list.as_ref()?);
        Some(move |instrument: &Instrument| {
            instrument_allow_list.observe(instrument);
            None
        })
    }

    /// Builds the `target_info` that the filter renders, from the provider's resource.
    pub(super) fn build_target_info(&self, resource: &Resource) {
        if let Some(target_info) = &self.target_info {
            _ = target_info
                .family
                .set((!resource.is_empty()).then(|| target_info.family_for(resource)));
        }
    }

    /// Returns the families that the scrape carries, out of the families that a collection
    /// gathered.
    pub(super) fn admitted(&self, families: Vec<MetricFamily>) -> FilteredFamilies {
        let mut filtered = FilteredFamilies {
            families: Vec::with_capacity(families.len()),
            drops: Vec::new(),
        };
        // The caller gathers before this call, and this takes the lock only now. An
        // observable callback runs inside the gather, and a callback that creates its
        // instrument again runs the view, which takes this lock. Holding it across the gather
        // would deadlock.
        let observed = self
            .instrument_allow_list
            .as_ref()
            .map(|instrument_allow_list| {
                instrument_allow_list
                    .observed
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
            });

        if let Some(observed) = &observed {
            filtered.drops.extend(
                observed
                    .rendered_name_entries
                    .iter()
                    .filter(|(entry, _)| !observed.matched_entries.contains(*entry))
                    .map(|(entry, instrument)| ReportedDrop::RenderedNameEntry {
                        entry: entry.clone(),
                        instrument: instrument.clone(),
                    }),
            );
        }

        for family in families {
            if family.name() == TARGET_INFO_NAME {
                self.admit_target_info(family, observed.as_deref(), &mut filtered);
                continue;
            }

            let Some(observed) = &observed else {
                filtered.families.push(family);
                continue;
            };
            match observed.by_rendered_name.get(family.name()) {
                Some(instruments) if instruments.unlisted.is_empty() => {
                    filtered.families.push(family);
                }
                Some(instruments) if instruments.listed.is_empty() => {}
                Some(instruments) => filtered.drops.push(ReportedDrop::SharedName {
                    metric: family.name().to_owned(),
                    listed: instruments.listed.iter().cloned().collect(),
                    unlisted: instruments.unlisted.iter().cloned().collect(),
                }),
                // The view records an instrument before the SDK registers its stream, so after
                // the gather the table holds the instrument of every gathered family. A family
                // that matches none means that the naming copy differs from the exporter's.
                None => filtered.drops.push(ReportedDrop::UnmatchedName {
                    metric: family.name().to_owned(),
                }),
            }
        }

        filtered
    }

    fn admit_target_info(
        &self,
        family: MetricFamily,
        observed: Option<&ObservedInstruments>,
        filtered: &mut FilteredFamilies,
    ) {
        let Some(target_info) = &self.target_info else {
            filtered.families.push(family);
            return;
        };

        // Collection succeeds only after the reader joins a provider and builds this family.
        debug_assert!(target_info.family.get().is_some());
        let built = target_info.family.get().and_then(Option::as_ref);
        // The exporter adds one sample for a nonempty resource. Any extra sample comes
        // from an instrument. With an instrument allow-list, only listed ones warrant a warning.
        let resource_samples = usize::from(built.is_some());
        let instruments = observed
            .and_then(|observed| observed.by_rendered_name.get(TARGET_INFO_NAME))
            .map(|instruments| instruments.listed.iter().cloned().collect::<Vec<_>>())
            .unwrap_or_default();
        if !instruments.is_empty()
            || (observed.is_none() && family.get_metric().len() > resource_samples)
        {
            filtered
                .drops
                .push(ReportedDrop::TargetInfoName { instruments });
        }

        if let Some(built) = built {
            filtered.families.push(built.clone());
        }
    }
}

impl InstrumentAllowList {
    /// Records the metric name that `instrument` renders to, and whether the list holds the
    /// instrument.
    ///
    /// The list matches names ASCII-case-insensitively, because the SDK treats two names that
    /// differ only in case as one instrument and records both into the stream of the first.
    fn observe(&self, instrument: &Instrument) {
        let name = instrument.name();
        let lower_case_name = name.to_ascii_lowercase();
        let listed = self.names.contains(&lower_case_name);
        let rendered_name = naming::rendered_name(name, instrument.unit(), instrument.kind());
        let lower_case_rendered_name = rendered_name.to_ascii_lowercase();

        let mut observed = self
            .observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if listed {
            _ = observed.matched_entries.insert(lower_case_name);
        } else if self.names.contains(&lower_case_rendered_name) {
            _ = observed
                .rendered_name_entries
                .insert(lower_case_rendered_name, name.to_owned());
        }
        let instruments = observed.by_rendered_name.entry(rendered_name).or_default();
        if listed {
            _ = instruments.listed.insert(name.to_owned());
        } else {
            _ = instruments.unlisted.insert(name.to_owned());
        }
    }
}

impl TargetInfo {
    /// Returns a `target_info` family whose labels are the selected keys of `resource`.
    ///
    /// If two or more selected keys render to one label name, such as `a.b` and `a_b`, the
    /// family carries none of them, and this logs a warning with the label name and the keys.
    /// A label with the values joined, as a series gets for the resource attributes it carries,
    /// would match no attribute.
    fn family_for(&self, resource: &Resource) -> MetricFamily {
        let mut attributes_by_label = BTreeMap::<String, Vec<(&Key, &Value)>>::new();
        for (key, value) in resource.iter().filter(|(key, _)| self.keys.contains(*key)) {
            attributes_by_label
                .entry(naming::label_name(key.as_str()))
                .or_default()
                .push((key, value));
        }

        let mut labels = Vec::with_capacity(attributes_by_label.len());
        for (name, attributes) in attributes_by_label {
            if let [(_, value)] = attributes.as_slice() {
                let mut label = LabelPair::default();
                label.set_name(name);
                label.set_value(value.to_string());
                labels.push(label);
            } else {
                let mut keys = attributes
                    .into_iter()
                    .map(|(key, _)| key.as_str())
                    .collect::<Vec<_>>();
                keys.sort();
                warn!(
                    label = name,
                    keys = keys.join(", "),
                    "two or more selected resource attributes render to this label name, so \
                     target_info carries none of them"
                );
            }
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
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A real instrument cannot produce this case while [`naming`] matches the exporter, so the
    /// test builds the gathered family by hand.
    #[test]
    fn an_unmatched_family_is_dropped_and_reported() {
        let filter = ScrapeFilter::new(Some(HashSet::from(["app.records".to_owned()])), None);
        let mut gauge = Gauge::default();
        gauge.set_value(7.0);
        let mut metric = Metric::default();
        metric.set_gauge(gauge);
        let mut family = MetricFamily::default();
        family.set_name("app_unknown".to_owned());
        family.set_field_type(MetricType::GAUGE);
        family.set_metric(vec![metric]);

        let filtered = filter.admitted(vec![family]);

        assert!(filtered.families.is_empty(), "{:?}", filtered.families);
        assert_eq!(
            vec![ReportedDrop::UnmatchedName {
                metric: "app_unknown".to_owned()
            }],
            filtered.drops
        );
    }
}
