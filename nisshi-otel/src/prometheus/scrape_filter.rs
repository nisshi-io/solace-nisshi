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
    collections::{BTreeMap, HashSet},
    sync::OnceLock,
};

use opentelemetry::Key;
use opentelemetry_sdk::Resource;
use prometheus::proto::{Gauge, LabelPair, Metric, MetricFamily, MetricType};
use tracing::warn;

/// The name and help text of the family that describes the target. They must match
/// opentelemetry-prometheus's own, because the filter replaces that family.
const TARGET_INFO_NAME: &str = "target_info";
const TARGET_INFO_HELP: &str = "Target metadata";

/// Removes from the gathered families what the reader's allow-lists leave out.
#[derive(Debug, Default)]
pub(super) struct ScrapeFilter {
    /// The `target_info` that the scrape carries instead of upstream's, when a list is set.
    target_info: Option<TargetInfo>,
}

/// Families that [`ScrapeFilter::admitted`] keeps.
#[derive(Debug)]
pub(super) struct Admitted {
    pub(super) families: Vec<MetricFamily>,
}

#[derive(Debug)]
struct TargetInfo {
    keys: HashSet<Key>,
    /// The family built from the provider's resource. It holds `None` when the resource is
    /// empty, because opentelemetry-prometheus then renders no `target_info`.
    family: OnceLock<Option<MetricFamily>>,
}

impl ScrapeFilter {
    /// Returns a filter that, when `target_info_keys` is set, replaces `target_info` with one
    /// that carries only the resource attributes with those keys.
    pub(super) fn new(target_info_keys: Option<HashSet<Key>>) -> Self {
        Self {
            target_info: target_info_keys.map(|keys| TargetInfo {
                keys,
                family: OnceLock::new(),
            }),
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

    /// Returns the families that the scrape carries.
    pub(super) fn admitted(&self, mut families: Vec<MetricFamily>) -> Admitted {
        if let Some(target_info) = &self.target_info
            && let Some(position) = families
                .iter()
                .position(|family| family.name() == TARGET_INFO_NAME)
        {
            // The reader sets the built family when it joins a provider, and collection fails
            // until then, so the built family is always set here. If it is not, the scrape
            // drops `target_info` rather than show every resource attribute.
            match target_info.family.get() {
                Some(Some(built)) => families[position] = built.clone(),
                _ => _ = families.remove(position),
            }
        }

        Admitted { families }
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
