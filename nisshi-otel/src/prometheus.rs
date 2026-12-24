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
    hash::Hash,
    sync::{Arc, Mutex},
};

use opentelemetry::Key;
use opentelemetry_prometheus::{ExporterBuilder, PrometheusExporter};
use opentelemetry_sdk::{Resource, metrics::MeterProviderBuilder};
use prometheus::{
    Registry, TextEncoder,
    proto::{Metric, MetricFamily, MetricType},
};
use tracing::{error, warn};

use crate::{Error, Result};

mod naming;
mod scrape_filter;

use scrape_filter::{ReportedDrop, ScrapeFilter};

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

    /// Adds this reader to `provider`. `resource` must be the provider's resource, because the
    /// reader builds `target_info` from it.
    pub(crate) fn add_to(
        self,
        provider: MeterProviderBuilder,
        resource: &Resource,
    ) -> MeterProviderBuilder {
        let filter = &self.renderer.filter;
        filter.build_target_info(resource);

        let provider = match filter.instrument_view() {
            Some(view) => provider.with_view(view),
            None => provider,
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
    /// their own labels. These keys do not change `target_info`, which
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
    /// names, and `target_info`. With this list and no call to
    /// [`Self::with_target_info_allow_list`], `target_info` carries no resource attribute.
    ///
    /// Pass the name the code gives the instrument, such as `app.requests`. Names match
    /// ASCII-case-insensitively, as the SDK's instrument identity does. If an entry is the
    /// rendered name of an instrument, such as `app_requests_total`, the scrape leaves that
    /// instrument out, and [`Renderer::render`] logs a warning that names the instrument. An
    /// entry that matches nothing else keeps nothing and is not reported, because an
    /// instrument can be created after any render.
    ///
    /// If an unlisted instrument renders to the same name as a listed one, the scrape leaves
    /// the listed one out, because their series cannot be told apart, and the renderer logs a
    /// warning that names both. A later call replaces the names of an earlier one. Without a
    /// call, the scrape renders every instrument.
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
    /// `target_info` carries neither and the reader logs a warning. A series joins both values
    /// in one label instead, for the keys of [`Self::with_resource_attributes_as_labels`]. If
    /// an instrument renders to `target_info`, the scrape leaves the instrument out and the
    /// renderer logs a warning. A later call replaces the keys of an earlier one. Without a
    /// call, `target_info` carries every resource attribute, unless
    /// [`Self::with_instrument_allow_list`] is set.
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
                warned_drops: Arc::default(),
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
    warned_duplicate_names: Arc<LoggedOnce<String>>,
    /// The drops that [`Self::render`] has logged, so that a reader logs each one once.
    warned_drops: Arc<LoggedOnce<ReportedDrop>>,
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
    /// With an allow-list, the first render that leaves out something the operator can fix
    /// logs it once: a listed instrument that shares its name with an unlisted one, an
    /// instrument that renders to `target_info`, or a list entry that is a rendered name. If
    /// the reader cannot match a metric to its instrument, it leaves the metric out and logs an
    /// error once, which is a defect to report.
    pub fn render(&self) -> Result<String> {
        let filtered = self.filter.admitted(self.registry.gather());
        for drop in &filtered.drops {
            if self.warned_drops.is_first(drop) {
                log_drop(drop);
            }
        }

        let families = filtered.families;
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
            if duplicate && self.warned_duplicate_names.is_first(name) {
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

fn log_drop(drop: &ReportedDrop) {
    match drop {
        ReportedDrop::SharedName {
            metric,
            listed,
            unlisted,
        } => warn!(
            metric,
            listed_instruments = listed.join(", "),
            unlisted_instruments = unlisted.join(", "),
            "the scrape leaves out this metric, because listed and unlisted instruments render to \
             it. List all of them to keep it, or rename an instrument"
        ),
        ReportedDrop::TargetInfoName { instruments } => warn!(
            metric = naming::TARGET_INFO_NAME,
            instruments = instruments.join(", "),
            "the scrape leaves out an instrument that renders to target_info, because target_info \
             describes the resource. Rename the instrument"
        ),
        ReportedDrop::UnmatchedName { metric } => error!(
            metric,
            "the scrape leaves out this metric, because the reader computed a different name for \
             its instrument than the exporter. Report this with the Nisshi version"
        ),
        ReportedDrop::RenderedNameEntry { entry, instrument } => warn!(
            entry,
            instrument,
            "the instrument allow-list holds this instrument's rendered name, which matches no \
             instrument. List the instrument's name instead"
        ),
    }
}

/// The values that a reader has logged, shared by every clone of its renderer.
#[derive(Debug)]
struct LoggedOnce<T>(Mutex<HashSet<T>>);

impl<T> Default for LoggedOnce<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T: Clone + Eq + Hash> LoggedOnce<T> {
    /// Returns whether `value` is new, and records it.
    fn is_first<Q>(&self, value: &Q) -> bool
    where
        Q: ToOwned<Owned = T> + ?Sized,
    {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(value.to_owned())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };

    use opentelemetry::KeyValue;
    use prometheus::{
        core::{Collector, Desc},
        proto::{Gauge, Metric, MetricType},
    };
    use tracing::{
        Event, Level, Subscriber,
        field::{Field, Visit},
    };
    use tracing_subscriber::{
        Layer,
        layer::{Context, SubscriberExt as _},
    };

    use super::*;
    use crate::provider;

    /// A collector that adds a family whose name no instrument renders to, as an exporter
    /// whose naming differs from the reader's copy would.
    struct UnknownFamily(Desc);

    impl Collector for UnknownFamily {
        fn desc(&self) -> Vec<&Desc> {
            // The registry tells collectors apart by their descriptions, and the exporter's
            // collector has none, so this one needs one to register beside it.
            vec![&self.0]
        }

        fn collect(&self) -> Vec<MetricFamily> {
            let mut gauge = Gauge::default();
            gauge.set_value(7.0);
            let mut metric = Metric::default();
            metric.set_gauge(gauge);
            let mut family = MetricFamily::default();
            family.set_name("app_unknown".to_owned());
            family.set_field_type(MetricType::GAUGE);
            family.set_metric(vec![metric]);
            vec![family]
        }
    }

    /// Records the `metric` field of each ERROR event.
    #[derive(Clone, Default)]
    struct ErrorMetrics(Arc<Mutex<Vec<String>>>);

    struct MetricField(Option<String>);

    impl Visit for MetricField {
        fn record_str(&mut self, field: &Field, value: &str) {
            if field.name() == "metric" {
                self.0 = Some(value.to_owned());
            }
        }

        fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {}
    }

    impl<S: Subscriber> Layer<S> for ErrorMetrics {
        fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
            if *event.metadata().level() == Level::ERROR {
                let mut field = MetricField(None);
                event.record(&mut field);
                self.0.lock().unwrap().extend(field.0);
            }
        }
    }

    #[test]
    fn a_metric_that_no_instrument_renders_to_logs_one_error() {
        let errors = ErrorMetrics::default();
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(errors.clone()));
        let reader = Reader::builder()
            .with_instrument_allow_list(["app.records"])
            .build()
            .unwrap();
        let renderer = reader.renderer();
        let description = Desc::new(
            "app_unknown".to_owned(),
            "Unknown".to_owned(),
            Vec::new(),
            HashMap::new(),
        )
        .unwrap();
        renderer
            .registry
            .register(Box::new(UnknownFamily(description)))
            .unwrap();
        let resource = Resource::builder_empty()
            .with_attribute(KeyValue::new("service.name", "svc-a"))
            .build();
        let _provider = provider::Builder::new(resource)
            .with_prometheus(reader)
            .build();

        // The second render shows that the metric logs once.
        _ = renderer.render().unwrap();
        let text = renderer.render().unwrap();

        assert!(!text.contains("app_unknown"), "{text}");
        assert_eq!(vec!["app_unknown".to_owned()], *errors.0.lock().unwrap());
    }
}
