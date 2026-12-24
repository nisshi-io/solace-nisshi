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
    panic::{self, AssertUnwindSafe},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use nisshi_otel::{
    prometheus::{Reader, Renderer},
    provider::Builder,
};
use opentelemetry::{InstrumentationScope, KeyValue, metrics::MeterProvider as _};
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider};
use tracing::{
    Event, Level, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::{
    Layer,
    layer::{Context, SubscriberExt as _},
};

fn resource() -> Resource {
    Resource::builder_empty()
        .with_service_name("svc-a")
        .with_attribute(KeyValue::new("service.instance.id", "pod-0"))
        .build()
}

fn provider_and_renderer() -> (SdkMeterProvider, Renderer) {
    provider_and_renderer_with(resource(), Reader::builder().build().unwrap())
}

fn provider_and_renderer_with(resource: Resource, reader: Reader) -> (SdkMeterProvider, Renderer) {
    let renderer = reader.renderer();
    let provider = Builder::new(resource).with_prometheus(reader).build();
    (provider, renderer)
}

/// Returns a scope with a name, version, schema URL and attributes.
fn scope() -> InstrumentationScope {
    InstrumentationScope::builder("nisshi-test")
        .with_version("1.0.0")
        .with_schema_url("https://opentelemetry.io/schemas/1.24.0")
        .with_attributes([KeyValue::new("scope.kind", "test")])
        .build()
}

fn record(provider: &SdkMeterProvider) {
    let meter = provider.meter_with_scope(scope());
    let labels = [
        KeyValue::new("topic", "orders"),
        KeyValue::new("partition", 3),
    ];

    meter
        .u64_counter("records")
        .with_description("Records produced")
        .build()
        .add(5, &labels);

    meter
        .u64_gauge("queue.depth")
        .with_description("Requests waiting")
        .build()
        .record(7, &labels);

    let histogram = meter
        .f64_histogram("request.duration")
        .with_unit("ms")
        .with_description("Request latency")
        .with_boundaries(vec![10.0, 100.0])
        .build();
    for latency in [10.0, 42.0, 100.0, 500.0] {
        histogram.record(latency, &labels);
    }
}

/// With no resource labels chosen, each series carries only its own labels and no scope
/// labels, and `target_info` carries the whole resource.
#[test]
fn renders_a_counter_a_gauge_and_a_histogram_with_only_their_own_labels() {
    let (provider, renderer) = provider_and_renderer();
    record(&provider);

    let expected = r#"# HELP queue_depth Requests waiting
# TYPE queue_depth gauge
queue_depth{partition="3",topic="orders"} 7
# HELP records_total Records produced
# TYPE records_total counter
records_total{partition="3",topic="orders"} 5
# HELP request_duration_milliseconds Request latency
# TYPE request_duration_milliseconds histogram
request_duration_milliseconds_bucket{partition="3",topic="orders",le="10"} 1
request_duration_milliseconds_bucket{partition="3",topic="orders",le="100"} 3
request_duration_milliseconds_bucket{partition="3",topic="orders",le="+Inf"} 4
request_duration_milliseconds_sum{partition="3",topic="orders"} 652
request_duration_milliseconds_count{partition="3",topic="orders"} 4
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0",service_name="svc-a"} 1
"#;

    assert_eq!(expected, renderer.render().unwrap());
}

#[test]
fn renders_only_the_chosen_resource_attributes_on_each_series() {
    let resource = Resource::builder_empty()
        .with_service_name("svc-a")
        .with_attributes([
            // Not chosen, so only target_info carries it.
            KeyValue::new("service.version", "1.2.3"),
            KeyValue::new("service.instance.id", "pod-0"),
            KeyValue::new("deployment.role", "broker"),
        ])
        .build();
    let reader = Reader::builder()
        .with_resource_attributes_as_labels(["service.instance.id", "deployment.role"])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource, reader);
    record(&provider);

    let expected = r#"# HELP queue_depth Requests waiting
# TYPE queue_depth gauge
queue_depth{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0"} 7
# HELP records_total Records produced
# TYPE records_total counter
records_total{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0"} 5
# HELP request_duration_milliseconds Request latency
# TYPE request_duration_milliseconds histogram
request_duration_milliseconds_bucket{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0",le="10"} 1
request_duration_milliseconds_bucket{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0",le="100"} 3
request_duration_milliseconds_bucket{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0",le="+Inf"} 4
request_duration_milliseconds_sum{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0"} 652
request_duration_milliseconds_count{partition="3",topic="orders",deployment_role="broker",service_instance_id="pod-0"} 4
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{deployment_role="broker",service_instance_id="pod-0",service_name="svc-a",service_version="1.2.3"} 1
"#;

    assert_eq!(expected, renderer.render().unwrap());
}

fn render_records(reader: Reader) -> String {
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    provider
        .meter("nisshi-test")
        .u64_counter("records")
        .with_description("Records produced")
        .build()
        .add(5, &[]);
    renderer.render().unwrap()
}

#[test]
fn a_chosen_key_that_the_resource_lacks_adds_no_label() {
    let reader = Reader::builder()
        // This resource has service.name but lacks service_name.
        .with_resource_attributes_as_labels(["absent.key", "service_name", "service.instance.id"])
        .build()
        .unwrap();

    let expected = r#"# HELP records_total Records produced
# TYPE records_total counter
records_total{service_instance_id="pod-0"} 5
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0",service_name="svc-a"} 1
"#;

    assert_eq!(expected, render_records(reader));
}

#[test]
fn a_series_label_with_a_chosen_name_joins_both_values() {
    let reader = Reader::builder()
        .with_resource_attributes_as_labels(["service.instance.id"])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    provider
        .meter("nisshi-test")
        .u64_counter("records")
        .build()
        .add(5, &[KeyValue::new("service.instance.id", "pod-9")]);

    let text = renderer.render().unwrap();

    assert!(
        text.lines()
            .any(|line| line == r#"records_total{service_instance_id="pod-9;pod-0"} 5"#),
        "{text}"
    );
}

#[test]
fn a_later_choice_of_resource_labels_replaces_an_earlier_one() {
    let reader = Reader::builder()
        .with_resource_attributes_as_labels(["service.name", "le"])
        .with_resource_attributes_as_labels(["service.instance.id"])
        .build()
        .unwrap();

    let text = render_records(reader);

    assert!(
        text.lines()
            .any(|line| line == r#"records_total{service_instance_id="pod-0"} 5"#),
        "{text}"
    );
}

#[test]
fn histogram_buckets_reserve_the_resource_label_le() {
    let error = Reader::builder()
        .with_resource_attributes_as_labels(["service.name", "le"])
        .build()
        .unwrap_err();
    assert!(error.to_string().contains("histogram"), "{error}");
}

/// Records each WARN event from the reader's module, with its fields.
#[derive(Clone, Default)]
struct ReaderWarnings(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl ReaderWarnings {
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let warnings = Self::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
        (warnings, guard)
    }

    fn take_metrics(&self) -> Vec<String> {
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
        if *metadata.level() == Level::WARN && metadata.target() == "nisshi_otel::prometheus" {
            let mut fields = Fields(BTreeMap::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }
}

#[test]
fn a_reader_and_its_clones_warn_once_per_duplicate_name() {
    let (warnings, _guard) = ReaderWarnings::capture();
    for _ in 0..2 {
        let (provider, renderer) = provider_and_renderer();
        record_conflicts(&provider);
        let text = renderer.render().unwrap();
        assert_eq!(
            2,
            text.lines()
                .filter(|line| *line == "records_total 1")
                .count(),
            "{text}"
        );
        assert_eq!(warnings.take_metrics(), ["jobs_total", "records_total"]);
        _ = renderer.clone().render().unwrap();
        assert!(warnings.take_metrics().is_empty());
    }
}

fn record_conflicts(provider: &SdkMeterProvider) {
    let jobs = provider.meter("nisshi-a").u64_counter("jobs").build();
    jobs.add(1, &[KeyValue::new("a.b", "same")]);
    jobs.add(1, &[KeyValue::new("a_b", "same")]);

    for scope in ["nisshi-a", "nisshi-b"] {
        provider
            .meter(scope)
            .u64_counter("records")
            .build()
            .add(1, &[]);
    }
    // Two label sets of one instrument are distinct series and must not warn.
    let unique = provider.meter("nisshi-a").u64_counter("unique").build();
    unique.add(1, &[KeyValue::new("topic", "a")]);
    unique.add(1, &[KeyValue::new("topic", "b")]);
}

#[test]
fn two_instrument_names_of_one_meter_that_render_alike_log_a_warning() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let (provider, renderer) = provider_and_renderer();
    let meter = provider.meter("nisshi-test");

    for name in ["request.count", "request_count"] {
        meter.u64_counter(name).build().add(1, &[]);
    }
    _ = renderer.render().unwrap();

    assert_eq!(warnings.take_metrics(), ["request_count_total"]);
}

#[test]
fn a_warning_mentions_value_types_and_omits_label_values() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let (provider, renderer) = provider_and_renderer();
    let counter = provider.meter("a").u64_counter("records").build();
    counter.add(1, &[KeyValue::new("code", 12345)]);
    counter.add(1, &[KeyValue::new("code", "12345")]);

    _ = renderer.render().unwrap();

    let events = warnings.0.lock().unwrap();
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(events[0]["metric"], "records_total");
    assert!(events[0]["message"].contains("value types"), "{events:?}");
    assert!(events[0].values().all(|field| !field.contains("12345")));
}

#[test]
fn an_empty_label_matches_an_absent_label() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let (provider, renderer) = provider_and_renderer();
    provider
        .meter("a")
        .u64_gauge("queue")
        .build()
        .record(1, &[]);
    provider
        .meter("b")
        .u64_gauge("queue")
        .build()
        .record(2, &[KeyValue::new("topic", "")]);

    let text = renderer.render().unwrap();
    assert!(text.contains("queue 1"), "{text}");
    assert!(text.contains(r#"queue{topic=""} 2"#), "{text}");
    assert_eq!(warnings.take_metrics(), ["queue"]);
}

#[test]
fn label_order_does_not_distinguish_series() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let reader = Reader::builder()
        .with_resource_attributes_as_labels(["service.instance.id"])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    provider
        .meter("a")
        .u64_gauge("target.info")
        .build()
        .record(2, &[KeyValue::new("service.name", "svc-a")]);

    let text = renderer.render().unwrap();
    assert!(
        text.contains(r#"target_info{service_name="svc-a",service_instance_id="pod-0"} 2"#),
        "{text}"
    );
    assert!(
        text.contains(r#"target_info{service_instance_id="pod-0",service_name="svc-a"} 1"#),
        "{text}"
    );
    assert_eq!(warnings.take_metrics(), ["target_info"]);
}

#[test]
fn histogram_samples_warn_once_when_a_gauge_has_the_same_name_and_labels() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let (provider, renderer) = provider_and_renderer();
    let meter = provider.meter("gauges");
    for name in ["requests", "latency", "distinct"] {
        provider
            .meter("histograms")
            .u64_histogram(name)
            .with_boundaries(vec![10.0])
            .build()
            .record(7, &[]);
    }
    for name in ["requests_count", "requests_sum"] {
        meter.u64_gauge(name).build().record(9, &[]);
    }
    for (name, bound) in [
        ("requests_bucket", "10"),
        ("latency_bucket", "+Inf"),
        ("distinct_bucket", "11"),
    ] {
        meter
            .u64_gauge(name)
            .build()
            .record(9, &[KeyValue::new("le", bound)]);
    }
    meter
        .u64_gauge("distinct_count")
        .build()
        .record(9, &[KeyValue::new("service", "other")]);

    let text = renderer.render().unwrap();
    assert!(text.contains("requests_count 1"), "{text}");
    assert!(text.contains("requests_count 9"), "{text}");
    assert_eq!(
        warnings.take_metrics(),
        [
            "latency_bucket",
            "requests_bucket",
            "requests_count",
            "requests_sum"
        ]
    );
    _ = renderer.render().unwrap();
    assert!(warnings.take_metrics().is_empty());
}

#[test]
fn the_default_registry_stays_empty() {
    let (provider, renderer) = provider_and_renderer();
    record(&provider);

    assert!(renderer.render().unwrap().contains("records_total"));
    assert!(::prometheus::gather().is_empty());
}

#[test]
fn each_reader_renders_only_its_own_provider() {
    let (first, first_renderer) = provider_and_renderer();
    let (second, second_renderer) = provider_and_renderer();

    first
        .meter("nisshi-test")
        .u64_counter("first")
        .build()
        .add(1, &[]);
    second
        .meter("nisshi-test")
        .u64_counter("second")
        .build()
        .add(1, &[]);

    let first_text = first_renderer.render().unwrap();
    let second_text = second_renderer.render().unwrap();

    assert!(first_text.contains("first_total"), "{first_text}");
    assert!(!first_text.contains("second_total"), "{first_text}");
    assert!(second_text.contains("second_total"), "{second_text}");
    assert!(!second_text.contains("first_total"), "{second_text}");
}

#[test]
fn renders_nothing_after_the_provider_shuts_down() {
    let (provider, renderer) = provider_and_renderer();
    record(&provider);
    assert!(!renderer.render().unwrap().is_empty());

    provider.shutdown().unwrap();

    assert_eq!("", renderer.render().unwrap());
}

#[test]
fn renders_nothing_after_the_provider_is_dropped() {
    let (provider, renderer) = provider_and_renderer();
    record(&provider);
    assert!(!renderer.render().unwrap().is_empty());

    drop(provider);

    assert_eq!("", renderer.render().unwrap());
}

#[test]
fn renders_nothing_after_an_observable_callback_panics_once() {
    let (provider, renderer) = provider_and_renderer();
    let panic_once = AtomicBool::new(true);
    let _gauge = provider
        .meter("nisshi-test")
        .u64_observable_gauge("queue.depth")
        .with_callback(move |observer| {
            if panic_once.swap(false, Ordering::Relaxed) {
                panic!("callback failed");
            }
            observer.observe(7, &[]);
        })
        .build();

    assert!(panic::catch_unwind(AssertUnwindSafe(|| renderer.render())).is_err());
    assert_eq!("", renderer.render().unwrap());
}
