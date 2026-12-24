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
    collections::BTreeMap,
    fmt::Debug,
    sync::{Arc, Mutex},
};

use nisshi_otel::{
    prometheus::{Reader, Renderer},
    provider::Builder,
};
use opentelemetry::KeyValue;
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider};
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
};

pub fn resource() -> Resource {
    Resource::builder_empty()
        .with_service_name("svc-a")
        .with_attribute(KeyValue::new("service.instance.id", "pod-0"))
        .build()
}

pub fn provider_and_renderer_with(
    resource: Resource,
    reader: Reader,
) -> (SdkMeterProvider, Renderer) {
    let renderer = reader.renderer();
    let provider = Builder::new(resource).with_prometheus(reader).build();
    (provider, renderer)
}

/// Records each WARN event from the reader's module and its submodules, with its fields.
#[derive(Clone, Debug, Default)]
pub struct ReaderWarnings(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl ReaderWarnings {
    pub fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let warnings = Self::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
        (warnings, guard)
    }

    pub fn take_metrics(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .0
            .lock()
            .unwrap()
            .drain(..)
            .map(|fields| fields["metric"].clone())
            .collect();
        names.sort_unstable();
        names
    }

    pub fn recorded(&self) -> Vec<BTreeMap<String, String>> {
        self.0.lock().unwrap().clone()
    }
}

struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        _ = self.0.insert(field.name().into(), value.into());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        _ = self.0.insert(field.name().into(), format!("{value:?}"));
    }
}

impl<S: Subscriber> Layer<S> for ReaderWarnings {
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        let metadata = event.metadata();
        if *metadata.level() == Level::WARN
            && metadata.target().starts_with("nisshi_otel::prometheus")
        {
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
}
