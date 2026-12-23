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
    collections::HashSet,
    sync::{Arc, Mutex},
};

use opentelemetry::Key;
use opentelemetry_prometheus::{ExporterBuilder, PrometheusExporter};
use prometheus::{Registry, TextEncoder, proto::MetricFamily};
use tracing::warn;

use crate::{Error, Result};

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

    pub(crate) fn into_exporter(self) -> PrometheusExporter {
        self.exporter
    }
}

#[derive(Debug, Default)]
pub struct ReaderBuilder {
    exporter: ExporterBuilder,
}

impl ReaderBuilder {
    /// Copies the resource attributes with these keys onto every series as labels. A key
    /// such as `service.instance.id` renders as the label `service_instance_id`: each
    /// character other than an ASCII letter, digit or `:` becomes `_`. Pass the attribute
    /// key, because the label form matches no attribute and nothing reports it.
    ///
    /// A key the resource lacks adds no label. If a series already has a label with the
    /// rendered name, the series gets one label whose value joins both values with `;`. A
    /// later call replaces the keys of an earlier one. Without a call, series carry only
    /// their own labels. `target_info` carries every resource attribute either way.
    pub fn with_resource_attributes_as_labels<K: Into<Key>>(
        self,
        keys: impl IntoIterator<Item = K>,
    ) -> Self {
        Self {
            exporter: self
                .exporter
                .with_resource_selector(keys.into_iter().map(Into::into).collect::<HashSet<_>>()),
        }
    }

    /// Builds a reader with a registry of its own. Two readers never share a registry, and
    /// neither uses the `prometheus` crate's process-wide default registry, so a scrape shows
    /// only the instruments of the provider that holds its reader.
    ///
    /// Series do not carry `otel_scope_*` labels, so the scrape does not show which meter
    /// created an instrument. Give each instrument a name that renders to a Prometheus name
    /// no other instrument of the provider renders to, in any meter. `request.duration` and
    /// `request_duration` with one unit render to the same name, and so do two attribute keys
    /// such as `a.b` and `a_b`. Two series with one name and one label set cannot be told
    /// apart, and [`Renderer::render`] logs a warning about them.
    pub fn build(self) -> Result<Reader> {
        let registry = Registry::new();

        let exporter = self
            .exporter
            .scope_info_enabled(false)
            .with_registry(registry.clone())
            .build()
            .map_err(|error| Error::Prometheus(Arc::new(error)))?;

        Ok(Reader {
            exporter,
            renderer: Renderer {
                registry,
                warned_names: Arc::default(),
            },
        })
    }
}

/// Renders the instruments of the provider that holds its [`Reader`].
#[derive(Clone, Debug)]
pub struct Renderer {
    registry: Registry,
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
        let families = self.registry.gather();
        self.warn_on_duplicate_series(&families);

        TextEncoder::new()
            .encode_to_string(&families)
            .map_err(|error| Error::Prometheus(Arc::new(error)))
    }

    /// Logs a warning, once per metric name, when a family holds two series with the same
    /// labels. [`Registry::gather`] merges the families of one name without comparing their
    /// label sets, so without this check a counter reads wrong and nothing reports it.
    fn warn_on_duplicate_series(&self, families: &[MetricFamily]) {
        for family in families {
            let mut label_sets = HashSet::with_capacity(family.get_metric().len());
            let duplicated = family.get_metric().iter().any(|metric| {
                let labels = metric
                    .get_label()
                    .iter()
                    .map(|label| (label.name(), label.value()))
                    .collect::<Vec<_>>();
                !label_sets.insert(labels)
            });

            if duplicated
                && self
                    .warned_names
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .insert(family.name().to_owned())
            {
                warn!(
                    metric = family.name(),
                    "two series of this metric have the same labels, so the scrape cannot tell \
                     them apart. Two instruments, or two attribute keys, render to this name"
                );
            }
        }
    }
}
