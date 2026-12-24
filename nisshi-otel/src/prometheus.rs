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

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};

use opentelemetry::Key;
use opentelemetry_prometheus::{ExporterBuilder, PrometheusExporter};
use opentelemetry_sdk::{Resource, metrics::MeterProviderBuilder};
use prometheus::{
    Registry, TextEncoder,
    proto::{Metric, MetricFamily, MetricType},
};
use tracing::warn;

use crate::{Error, Result};

mod scrape_filter;

use scrape_filter::ScrapeFilter;

/// A meter provider reader for the Prometheus text format. It collects the provider's
/// instruments when its [`Renderer`] renders.
#[derive(Debug)]
pub struct Reader {
    exporter: PrometheusExporter,
    renderer: Renderer,
}

impl Reader {
    pub fn builder() -> ReaderBuilder {
        ReaderBuilder::default()
    }

    pub fn renderer(&self) -> Renderer {
        self.renderer.clone()
    }

    /// Adds this reader to `provider`, whose resource is `resource`.
    pub(crate) fn add_to(
        self,
        provider: MeterProviderBuilder,
        resource: &Resource,
    ) -> MeterProviderBuilder {
        self.renderer.filter.use_resource(resource);
        provider.with_reader(self.exporter)
    }
}

#[derive(Debug, Default)]
pub struct ReaderBuilder {
    resource_keys: HashSet<Key>,
    target_info_keys: Option<HashSet<Key>>,
}

impl ReaderBuilder {
    /// Copies the resource attributes with these keys onto every series as labels. A key
    /// such as `service.instance.id` renders as the label `service_instance_id`: each
    /// character other than an ASCII letter, digit or `:` becomes `_`. The reader matches
    /// resource keys exactly before converting them to label names.
    ///
    /// A key the resource lacks adds no label. If a series already has a label with the
    /// rendered name, the series gets one label whose value joins both values with `;`. A
    /// later call replaces the keys of an earlier one. Without a call, series carry only
    /// their own labels. This choice does not change `target_info`, which
    /// [`Self::with_target_info_allow_list`] limits.
    pub fn with_resource_attributes_as_labels<K: Into<Key>>(
        self,
        keys: impl IntoIterator<Item = K>,
    ) -> Self {
        Self {
            resource_keys: keys.into_iter().map(Into::into).collect(),
            ..self
        }
    }

    /// Sets the `target_info` allow-list: `target_info` carries only the resource attributes
    /// with these keys. Pass the attribute key, such as `service.instance.id`, because the label
    /// form matches no attribute.
    ///
    /// A key the resource lacks adds no label, and with no key present `target_info` has no
    /// labels. If two selected keys render to one label name, such as `a.b` and `a_b`,
    /// `target_info` carries neither and the reader logs a warning, while a series that
    /// [`Self::with_resource_attributes_as_labels`] labels joins both values. A later call
    /// replaces the keys of an earlier one. Without a call, `target_info` carries every resource
    /// attribute.
    pub fn with_target_info_allow_list<K: Into<Key>>(
        self,
        keys: impl IntoIterator<Item = K>,
    ) -> Self {
        Self {
            target_info_keys: Some(keys.into_iter().map(Into::into).collect()),
            ..self
        }
    }

    /// Builds a reader with a registry of its own. Two readers never share a registry, and
    /// neither uses the `prometheus` crate's process-wide default registry, so a scrape shows
    /// only the instruments of the provider that holds its reader.
    ///
    /// Returns an error if the final resource selection includes `le`. Histogram buckets
    /// reserve this label for the upper bound.
    ///
    /// The reader doesn't add `otel_scope_*` labels from the meter's scope.
    /// Give each instrument a name that renders to a Prometheus name
    /// no other instrument of the provider renders to, in any meter. `request.duration` and
    /// `request_duration` with one unit render to the same name, and so do two attribute keys
    /// such as `a.b` and `a_b`. Two series with one name and one label set cannot be told
    /// apart, and [`Renderer::render`] logs a warning about them.
    pub fn build(self) -> Result<Reader> {
        if self.resource_keys.contains(&Key::new("le")) {
            return Err(Error::Prometheus(Arc::new(prometheus::Error::Msg(
                "histogram buckets reserve the resource label le".into(),
            ))));
        }
        let registry = Registry::new();

        let exporter = ExporterBuilder::default()
            .with_resource_selector(self.resource_keys)
            .scope_info_enabled(false)
            .with_registry(registry.clone())
            .build()
            .map_err(|error| Error::Prometheus(Arc::new(error)))?;

        Ok(Reader {
            exporter,
            renderer: Renderer {
                registry,
                filter: Arc::new(ScrapeFilter::new(self.target_info_keys)),
                warned_names: Arc::default(),
            },
        })
    }
}

/// Renders the instruments of the provider that holds its [`Reader`].
#[derive(Clone, Debug)]
pub struct Renderer {
    registry: Registry,
    filter: Arc<ScrapeFilter>,
    /// Metric names that [`Self::warn_on_duplicate_series`] has logged, shared by every clone
    /// so that a reader logs each name once.
    warned_names: Arc<Mutex<HashSet<String>>>,
}

impl Renderer {
    /// Returns current measurements in the Prometheus text format. If two instruments
    /// map to the same Prometheus name with different Prometheus metric types, the
    /// reader drops the conflicting instrument and logs a `MetricValidationFailed`
    /// warning.
    ///
    /// Rendering blocks the calling thread and runs observable instrument callbacks
    /// there. Call it off the async worker threads. Each reader collects one scrape
    /// at a time, so let concurrent scrapes share one render. During collection, a new
    /// instrument waits and a measurement with a new set of labels can wait.
    ///
    /// Keep the provider alive while serving scrapes. Collection fails before you
    /// add the reader to a provider and after you shut down or drop the provider.
    /// If an observable instrument's callback panics, the panic propagates and later
    /// collections fail.
    ///
    /// On collection failure the reader logs a `MetricScrapeFailed` error and the
    /// renderer returns empty text. If the resource has at least one attribute, a
    /// successful render includes `target_info`, so respond to empty text with an
    /// HTTP error status.
    ///
    /// The first render that finds two series with one metric name and one label set logs a
    /// warning with that name in its `metric` field. Later renders of that reader do not log
    /// it again, so look for it after the first scrape. The scrape still shows both series.
    pub fn render(&self) -> Result<String> {
        let families = self.filter.admitted(self.registry.gather()).families;
        self.warn_on_duplicate_series(&families);

        TextEncoder::new()
            .encode_to_string(&families)
            .map_err(|error| Error::Prometheus(Arc::new(error)))
    }

    /// Warns once per metric name if two samples have the same labels.
    /// [`Registry::gather`] keeps both samples.
    fn warn_on_duplicate_series(&self, families: &[MetricFamily]) {
        let histograms: HashMap<_, _> = families
            .iter()
            .filter(|family| family.get_field_type() == MetricType::HISTOGRAM)
            .map(|family| (family.name(), family))
            .collect();

        for family in families {
            let mut labels = HashSet::with_capacity(family.get_metric().len());
            let name = family.name();
            let duplicate = family
                .get_metric()
                .iter()
                .any(|metric| !labels.insert(series_labels(metric, None)))
                || (family.get_field_type() != MetricType::HISTOGRAM
                    && overlaps_histogram(name, &labels, &histograms));
            if duplicate
                && self
                    .warned_names
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(name.to_owned())
            {
                warn!(
                    metric = name,
                    "Two samples have the same metric name and labels. Check instrument names, \
                     attribute keys and value types"
                );
            }
        }
    }
}

type Labels<'a> = Vec<(&'a str, &'a str)>;

fn series_labels<'a>(metric: &'a Metric, bound: Option<&'a str>) -> Labels<'a> {
    let mut labels: Labels<'_> = metric
        .get_label()
        .iter()
        .filter(|label| !label.value().is_empty())
        .map(|label| (label.name(), label.value()))
        .chain(bound.map(|upper| ("le", upper)))
        .collect();
    labels.sort_unstable();
    labels
}

/// Checks whether a standalone sample overlaps a histogram sample. The text
/// encoder adds the suffix and the bucket label after the registry gathers metrics.
fn overlaps_histogram(
    name: &str,
    labels: &HashSet<Labels<'_>>,
    histograms: &HashMap<&str, &MetricFamily>,
) -> bool {
    let Some((base, suffix)) = name.rsplit_once('_') else {
        return false;
    };
    let Some(histogram) = histograms.get(base) else {
        return false;
    };
    histogram.get_metric().iter().any(|metric| match suffix {
        "sum" | "count" => labels.contains(&series_labels(metric, None)),
        "bucket" => {
            let buckets = metric.get_histogram();
            let mut implicit_infinity = true;
            for bucket in buckets.get_bucket() {
                let upper = bucket.upper_bound();
                if labels.contains(&series_labels(metric, Some(&upper.to_string()))) {
                    return true;
                }
                if upper == f64::INFINITY {
                    implicit_infinity = false;
                }
            }
            implicit_infinity && labels.contains(&series_labels(metric, Some("+Inf")))
        }
        _ => false,
    })
}
