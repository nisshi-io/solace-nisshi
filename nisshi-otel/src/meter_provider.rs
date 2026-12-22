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

use opentelemetry::Key;
use opentelemetry_otlp::{Protocol, WithExportConfig as _};
use opentelemetry_sdk::{
    Resource,
    metrics::{MeterProviderBuilder, SdkMeterProvider},
};
use opentelemetry_semantic_conventions::resource::SERVICE_NAME;
use tracing::{debug, info};
use url::Url;

use crate::{Result, metrics_endpoint, prometheus};

/// Builds a meter provider from the caller's resource, with the readers that the caller
/// adds. A provider with no reader records nothing.
#[derive(Debug)]
pub struct Builder {
    resource: Resource,
    inner: MeterProviderBuilder,
}

impl Builder {
    pub fn new(resource: Resource) -> Self {
        Self {
            inner: SdkMeterProvider::builder().with_resource(resource.clone()),
            resource,
        }
    }

    /// Adds a reader that pushes every instrument's values over OTLP/HTTP to
    /// `otlp_endpoint_url` with `v1/metrics` appended, every 60 s unless
    /// `OTEL_METRIC_EXPORT_INTERVAL` sets another interval.
    pub fn otlp(self, otlp_endpoint_url: &Url) -> Result<Self> {
        debug!(resource = ?self.resource);

        let endpoint = metrics_endpoint(otlp_endpoint_url)?;

        info!(
            endpoint = %without_credentials(&endpoint),
            service_name = ?self.resource.get(&Key::new(SERVICE_NAME)),
            attributes = ?self.resource.iter().map(|(key, _)| key.as_str()).collect::<Vec<_>>(),
            "exporting OTLP metrics"
        );

        let exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_protocol(Protocol::HttpBinary)
            .with_endpoint(endpoint.to_string())
            .build()?;

        Ok(Self {
            inner: self.inner.with_periodic_exporter(exporter),
            ..self
        })
    }

    /// Adds a reader whose [`prometheus::Scrape`] renders every instrument's values in the
    /// Prometheus text format.
    pub fn with_prometheus(self, reader: prometheus::Reader) -> Self {
        Self {
            inner: self.inner.with_reader(reader.into_exporter()),
            ..self
        }
    }

    /// Builds the provider. It does not install it as the global provider.
    pub fn build(self) -> SdkMeterProvider {
        self.inner.build()
    }
}

fn without_credentials(url: &Url) -> Url {
    let mut url = url.clone();
    _ = url.set_username("");
    _ = url.set_password(None);
    url
}
