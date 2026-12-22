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

use std::sync::Arc;

use opentelemetry_prometheus::{ExporterBuilder, PrometheusExporter};
use prometheus::{Registry, TextEncoder};

use crate::{Error, Result};

/// A reader that a [`crate::meter_provider::Builder`] takes through `with_prometheus`, and
/// that keeps the instruments' values for a [`Scrape`] to render.
#[derive(Debug)]
pub struct Reader {
    exporter: PrometheusExporter,
    scrape: Scrape,
}

impl Reader {
    pub fn builder() -> ReaderBuilder {
        ReaderBuilder::default()
    }

    pub fn scrape(&self) -> Scrape {
        self.scrape.clone()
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
    /// Builds a reader with a registry of its own. Two readers never share a registry, and
    /// neither uses the `prometheus` crate's process-wide default registry, so a scrape shows
    /// only the instruments of the provider that holds its reader.
    pub fn build(self) -> Result<Reader> {
        let registry = Registry::new();

        let exporter = self
            .exporter
            .with_registry(registry.clone())
            .build()
            .map_err(|error| Error::Prometheus(Arc::new(error)))?;

        Ok(Reader {
            exporter,
            scrape: Scrape { registry },
        })
    }
}

/// Renders the values that a [`Reader`] holds.
#[derive(Clone, Debug)]
pub struct Scrape {
    registry: Registry,
}

impl Scrape {
    /// Returns every instrument's current values in the Prometheus text exposition format.
    ///
    /// The render collects each instrument on the calling thread, and runs the observable
    /// instruments' callbacks there. It holds each instrument's lock while it reads that
    /// instrument, and a new instrument waits until the render ends. So call it off the
    /// async worker threads, and let concurrent scrapes share one render.
    ///
    /// It returns empty text, not an error, once the provider that holds the reader has been
    /// dropped or shut down, or when no provider was given the reader. The caller keeps that
    /// provider alive for as long as it serves scrapes.
    pub fn render(&self) -> Result<String> {
        TextEncoder::new()
            .encode_to_string(&self.registry.gather())
            .map_err(|error| Error::Prometheus(Arc::new(error)))
    }
}
