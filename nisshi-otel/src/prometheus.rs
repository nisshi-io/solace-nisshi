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
use opentelemetry_sdk::{
    Resource,
    metrics::{Instrument, MeterProviderBuilder},
};
use prometheus::{
    Registry, TextEncoder,
    proto::{Metric, MetricFamily, MetricType},
};
use tracing::warn;

use crate::{Error, Result};

mod naming;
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
        let filter = &self.renderer.filter;
        filter.use_resource(resource);

        let provider = if filter.has_instrument_allow_list() {
            let filter = Arc::clone(filter);
            // The view only records each instrument for the filter. It returns `None`, so the
            // SDK gives the instrument its default stream for every reader of the provider.
            provider.with_view(move |instrument: &Instrument| {
                filter.observe(instrument);
                None
            })
        } else {
            provider
        };

        provider.with_reader(self.exporter)
    }
}

#[derive(Debug, Default)]
pub struct ReaderBuilder {
    resource_keys: HashSet<Key>,
    instrument_names: Option<HashSet<String>>,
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

    /// Sets the instrument allow-list: the scrape renders only the instruments with these
    /// names, and `target_info`. Pass the name the code gives the instrument, such as
    /// `app.requests`. Names match ASCII-case-insensitively, as the SDK's instrument identity
    /// does. An entry that no instrument has, such as the rendered name `app_requests_total`,
    /// keeps nothing, and nothing reports it.
    ///
    /// The scrape also leaves out a listed instrument whose rendered name an unlisted
    /// instrument or `target_info` shares, because their series cannot be told apart, and
    /// [`Renderer::render`] logs a warning once with the name. Without a call to
    /// [`Self::with_target_info_allow_list`], `target_info` then carries no resource attribute.
    /// A later call replaces the names of an earlier one. Without a call, the scrape renders
    /// every instrument.
    pub fn with_instrument_allow_list<N: Into<String>>(
        self,
        names: impl IntoIterator<Item = N>,
    ) -> Self {
        Self {
            instrument_names: Some(names.into_iter().map(Into::into).collect()),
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
    /// attribute, unless [`Self::with_instrument_allow_list`] is set.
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
    /// apart, and [`Renderer::render`] logs a warning about them when the scrape carries them.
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
                filter: Arc::new(ScrapeFilter::new(
                    self.instrument_names,
                    self.target_info_keys,
                )),
                warned_duplicate_names: Arc::default(),
                warned_shared_names: Arc::default(),
                warned_unmatched_names: Arc::default(),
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
    warned_duplicate_names: Arc<Mutex<HashSet<String>>>,
    /// Metric names that the instrument allow-list dropped because two instruments share
    /// them, logged once each.
    warned_shared_names: Arc<Mutex<HashSet<String>>>,
    /// Metric names that the instrument allow-list dropped because no instrument renders to
    /// them, logged once each.
    warned_unmatched_names: Arc<Mutex<HashSet<String>>>,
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
    /// The first render that finds two series on the scrape with one metric name and one label
    /// set logs a warning with that name in its `metric` field. Later renders of that reader do
    /// not log it again, so look for it after the first scrape. The scrape still shows both
    /// series.
    ///
    /// With an instrument allow-list, the scrape carries only the listed instruments and
    /// `target_info`. A listed instrument that the scrape leaves out because another instrument
    /// shares its name, or a metric that no instrument renders to because the exporter's
    /// naming changed, gets one warning with the name in its `metric` field.
    pub fn render(&self) -> Result<String> {
        let admitted = self.filter.admitted(self.registry.gather());
        for name in &admitted.shared {
            if first_warning(&self.warned_shared_names, name) {
                warn!(
                    metric = name,
                    "a listed instrument shares this name with an instrument or target_info that \
                     the allow-list leaves out, so the scrape leaves the listed instrument out"
                );
            }
        }
        for name in &admitted.unmatched {
            if first_warning(&self.warned_unmatched_names, name) {
                warn!(
                    metric = name,
                    "no instrument renders to this name by the reader's copy of the exporter's \
                     naming, so the scrape leaves it out. The exporter's naming has changed"
                );
            }
        }

        let families = admitted.families;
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
            if duplicate && first_warning(&self.warned_duplicate_names, name) {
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

/// Returns whether `name` is new to `warned_names`, and adds it.
fn first_warning(warned_names: &Mutex<HashSet<String>>, name: &str) -> bool {
    warned_names
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(name.to_owned())
}
