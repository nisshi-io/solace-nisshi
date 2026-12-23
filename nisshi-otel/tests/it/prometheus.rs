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
    panic::{self, AssertUnwindSafe},
    sync::atomic::{AtomicBool, Ordering},
};

use nisshi_otel::{
    prometheus::{Reader, Renderer},
    provider::Builder,
};
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use opentelemetry_sdk::{Resource, metrics::SdkMeterProvider};

fn resource() -> Resource {
    Resource::builder_empty()
        .with_service_name("svc-a")
        .with_attribute(KeyValue::new("service.instance.id", "pod-0"))
        .build()
}

fn provider_and_renderer() -> (SdkMeterProvider, Renderer) {
    let reader = Reader::builder().build().unwrap();
    let renderer = reader.renderer();
    let provider = Builder::new(resource()).with_prometheus(reader).build();
    (provider, renderer)
}

fn record(provider: &SdkMeterProvider) {
    let meter = provider.meter("nisshi-test");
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

    meter
        .f64_histogram("request.duration")
        .with_unit("ms")
        .with_description("Request latency")
        .with_boundaries(vec![10.0, 100.0])
        .build()
        .record(42.0, &labels);
}

#[test]
fn renders_a_counter_a_gauge_and_a_histogram_with_their_labels() {
    let (provider, renderer) = provider_and_renderer();
    record(&provider);

    let expected = r#"# HELP queue_depth Requests waiting
# TYPE queue_depth gauge
queue_depth{partition="3",topic="orders",otel_scope_name="nisshi-test"} 7
# HELP records_total Records produced
# TYPE records_total counter
records_total{partition="3",topic="orders",otel_scope_name="nisshi-test"} 5
# HELP request_duration_milliseconds Request latency
# TYPE request_duration_milliseconds histogram
request_duration_milliseconds_bucket{partition="3",topic="orders",otel_scope_name="nisshi-test",le="10"} 0
request_duration_milliseconds_bucket{partition="3",topic="orders",otel_scope_name="nisshi-test",le="100"} 1
request_duration_milliseconds_bucket{partition="3",topic="orders",otel_scope_name="nisshi-test",le="+Inf"} 1
request_duration_milliseconds_sum{partition="3",topic="orders",otel_scope_name="nisshi-test"} 42
request_duration_milliseconds_count{partition="3",topic="orders",otel_scope_name="nisshi-test"} 1
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0",service_name="svc-a"} 1
"#;

    assert_eq!(expected, renderer.render().unwrap());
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
