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

use nisshi_otel::{prometheus::Reader, provider::Builder};
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use opentelemetry_sdk::{
    Resource,
    metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider},
};
use tracing_subscriber::layer::SubscriberExt as _;

use crate::common::{ReaderWarnings, provider_and_renderer_with, resource};

/// Returns the reader's warnings with their `metric` field, in the order logged.
fn warned_metrics(warnings: &ReaderWarnings) -> Vec<String> {
    warnings
        .recorded()
        .iter()
        .filter_map(|fields| fields.get("metric").cloned())
        .collect()
}

fn record_counter(provider: &SdkMeterProvider, name: &'static str) {
    provider
        .meter("nisshi-test")
        .u64_counter(name)
        .with_description("Counted")
        .build()
        .add(5, &[]);
}

fn record_gauge(provider: &SdkMeterProvider, name: &'static str) {
    provider
        .meter("nisshi-test")
        .u64_gauge(name)
        .with_description("Measured")
        .build()
        .record(7, &[]);
}

const TARGET_INFO_WITHOUT_LABELS: &str = "# HELP target_info Target metadata
# TYPE target_info gauge
target_info 1
";

#[test]
fn target_info_carries_only_the_selected_attributes() {
    let warnings = ReaderWarnings::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let resource = Resource::builder_empty()
        .with_service_name("svc-a")
        .with_attributes([
            KeyValue::new("service.instance.id", "pod-0"),
            KeyValue::new("service.version", "1.2.3"),
            KeyValue::new("deployment-zone", "east"),
            KeyValue::new("tenant.token", "secret"),
            // Renders to the label name of the selected key `app.role`, which the resource
            // lacks.
            KeyValue::new("app_role", "broker"),
            // Both selected, and both render to the label name `a_b`.
            KeyValue::new("a.b", "x"),
            KeyValue::new("a_b", "y"),
        ])
        .build();
    let reader = Reader::builder()
        .with_resource_attributes_as_labels(["service.instance.id"])
        .with_target_info_allow_list([
            "service.version",
            "deployment-zone",
            "a_b",
            "app.role",
            "a.b",
            "service.instance.id",
        ])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource, reader);
    provider
        .meter("nisshi-test")
        .u64_counter("app.records")
        .with_description("Records produced")
        .build()
        .add(5, &[]);

    let expected = r#"# HELP app_records_total Records produced
# TYPE app_records_total counter
app_records_total{service_instance_id="pod-0"} 5
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{deployment_zone="east",service_instance_id="pod-0",service_version="1.2.3"} 1
"#;

    assert_eq!(expected, renderer.render().unwrap());
    let recorded = warnings.recorded();
    assert_eq!(1, recorded.len(), "{recorded:?}");
    assert_eq!(Some("a_b"), recorded[0].get("label").map(String::as_str));
}

#[test]
fn target_info_has_no_attributes_when_no_selected_key_is_present() {
    let reader = Reader::builder()
        .with_target_info_allow_list(["app.role"])
        .build()
        .unwrap();
    let (_provider, renderer) = provider_and_renderer_with(resource(), reader);

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
}

#[test]
fn a_failed_collection_renders_nothing_with_an_allow_list() {
    let reader = Reader::builder()
        .with_target_info_allow_list(["service.instance.id"])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    assert!(!renderer.render().unwrap().is_empty());

    provider.shutdown().unwrap();

    assert_eq!("", renderer.render().unwrap());
}

#[test]
fn the_scrape_carries_only_listed_instruments_and_target_info() {
    let reader = Reader::builder()
        .with_instrument_allow_list(["app.records", "app.request.duration"])
        .with_target_info_allow_list(["service.instance.id"])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    record_counter(&provider, "app.records");
    record_counter(&provider, "app.secret.count");
    record_gauge(&provider, "app.queue.depth");
    provider
        .meter("nisshi-test")
        .f64_histogram("app.request.duration")
        .with_unit("ms")
        .with_description("Request latency")
        .with_boundaries(vec![10.0])
        .build()
        .record(42.0, &[]);

    let expected = r#"# HELP app_records_total Counted
# TYPE app_records_total counter
app_records_total 5
# HELP app_request_duration_milliseconds Request latency
# TYPE app_request_duration_milliseconds histogram
app_request_duration_milliseconds_bucket{le="10"} 0
app_request_duration_milliseconds_bucket{le="+Inf"} 1
app_request_duration_milliseconds_sum 42
app_request_duration_milliseconds_count 1
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0"} 1
"#;

    assert_eq!(expected, renderer.render().unwrap());
}

#[test]
fn a_listed_name_admits_no_other_instrument() {
    let warnings = ReaderWarnings::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let reader = Reader::builder()
        .with_instrument_allow_list([
            "app.requests",
            "app.up",
            "app.records",
            // The rendered name of `app.hits`, which matches no instrument.
            "app_hits_total",
            // Matches the instrument `aPP.mixed`, whose name differs in case.
            "App.Mixed",
        ])
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    for listed in ["app.requests", "aPP.mixed"] {
        record_counter(&provider, listed);
    }
    record_gauge(&provider, "app.up");
    record_counter(&provider, "app.records");
    record_counter(&provider, "app.hits");
    // Without a unit, these render to a listed name followed by a word that a unit suffix
    // could produce.
    record_counter(&provider, "app.requests.bytes");
    record_counter(&provider, "app.requests.ratio");
    record_gauge(&provider, "app.up.extra");
    // Renders to `app_up`, the name of the listed gauge.
    record_gauge(&provider, "app-up");
    // Renders to `app_records_total`, the name of the listed counter, with another type.
    record_gauge(&provider, "app.records.total");

    _ = renderer.render().unwrap();
    let text = renderer.render().unwrap();

    let expected = r#"# HELP aPP_mixed_total Counted
# TYPE aPP_mixed_total counter
aPP_mixed_total 5
# HELP app_requests_total Counted
# TYPE app_requests_total counter
app_requests_total 5
# HELP target_info Target metadata
# TYPE target_info gauge
target_info 1
"#;
    assert_eq!(expected, text);
    let mut warned = warned_metrics(&warnings);
    warned.sort();
    assert_eq!(vec!["app_records_total", "app_up"], warned);
}

#[test]
fn each_unit_and_kind_renders_under_its_listed_name() {
    let warnings = ReaderWarnings::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let units = [
        "d",
        "h",
        "min",
        "s",
        "ms",
        "us",
        "ns",
        "By",
        "KiBy",
        "MiBy",
        "GiBy",
        "TiBy",
        "KBy",
        "MBy",
        "GBy",
        "TBy",
        "B",
        "KB",
        "MB",
        "GB",
        "TB",
        "m",
        "V",
        "A",
        "J",
        "W",
        "g",
        "Cel",
        "Hz",
        "1",
        "%",
        "{request}",
        "1/s",
        "d/s",
        "h/s",
        "min/s",
        "s/s",
        "ms/s",
        "us/s",
        "ns/s",
        "By/s",
        "By/m",
        "By/h",
        "By/d",
        "By/w",
        "By/mo",
        "By/y",
        "{packet}/s",
        "By/{unknown}",
    ];
    let unit_names = (0..units.len())
        .map(|index| format!("app.unit.{index}"))
        .collect::<Vec<_>>();
    let kind_names = [
        "app.counter",
        "app.up_down_counter",
        "app.gauge",
        "app.histogram",
        "app.observable_counter",
        "app.observable_up_down_counter",
        "app.observable_gauge",
        "app.hyphen-name",
        "app.slash/name",
        // The exporter appends `_total` to a counter's name that already ends in it.
        "app.records_total",
    ];
    let reader = Reader::builder()
        .with_instrument_allow_list(
            unit_names
                .iter()
                .cloned()
                .chain(kind_names.map(String::from)),
        )
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    let meter = provider.meter("nisshi-test");
    for (name, unit) in unit_names.into_iter().zip(units) {
        meter
            .f64_gauge(name)
            .with_unit(unit)
            .build()
            .record(1.0, &[]);
    }
    meter
        .u64_counter("app.counter")
        .with_unit("s")
        .build()
        .add(1, &[]);
    meter
        .i64_up_down_counter("app.up_down_counter")
        .with_unit("By")
        .build()
        .add(1, &[]);
    meter
        .u64_gauge("app.gauge")
        .with_unit("1")
        .build()
        .record(1, &[]);
    meter
        .f64_histogram("app.histogram")
        .with_unit("ms")
        .build()
        .record(1.0, &[]);
    let _observable_counter = meter
        .u64_observable_counter("app.observable_counter")
        .with_unit("By")
        .with_callback(|observer| observer.observe(1, &[]))
        .build();
    let _observable_up_down_counter = meter
        .i64_observable_up_down_counter("app.observable_up_down_counter")
        .with_unit("s")
        .with_callback(|observer| observer.observe(1, &[]))
        .build();
    let _observable_gauge = meter
        .f64_observable_gauge("app.observable_gauge")
        .with_unit("%")
        .with_callback(|observer| observer.observe(1.0, &[]))
        .build();
    for name in ["app.hyphen-name", "app.slash/name", "app.records_total"] {
        meter.u64_counter(name).build().add(1, &[]);
    }

    let text = renderer.render().unwrap();

    let families = text
        .lines()
        .filter(|line| line.starts_with("# TYPE "))
        .count();
    assert_eq!(units.len() + kind_names.len() + 1, families, "{text}");
    assert_eq!(Vec::<String>::new(), warned_metrics(&warnings), "{text}");
}

#[test]
fn target_info_has_no_attributes_when_none_is_selected() {
    // An empty allow-list lists no instrument, so the recorded one stays off the scrape.
    let reader = Reader::builder()
        .with_instrument_allow_list(Vec::<String>::new())
        .build()
        .unwrap();
    let (provider, renderer) = provider_and_renderer_with(resource(), reader);
    record_counter(&provider, "app.records");

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
}

#[test]
fn duplicate_series_warn_only_when_their_instrument_is_listed() {
    let warnings = ReaderWarnings::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));

    for listed in [vec!["app.other"], vec!["app.other", "app.records"]] {
        let reader = Reader::builder()
            .with_instrument_allow_list(listed)
            .build()
            .unwrap();
        let (provider, renderer) = provider_and_renderer_with(resource(), reader);
        // Two meters give the scrape two series of `app_records_total` with no labels.
        for scope in ["nisshi-a", "nisshi-b"] {
            provider
                .meter(scope)
                .u64_counter("app.records")
                .build()
                .add(1, &[]);
        }
        record_counter(&provider, "app.other");
        _ = renderer.render().unwrap();
    }

    assert_eq!(vec!["app_records_total"], warned_metrics(&warnings));
}

#[test]
fn an_instrument_named_target_info_does_not_reach_the_scrape() {
    let warnings = ReaderWarnings::default();
    let _guard =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(warnings.clone()));
    let expected = r#"# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0"} 1
"#;

    for listed in [Vec::new(), vec!["target.info"]] {
        let reader = Reader::builder()
            .with_instrument_allow_list(listed)
            .with_target_info_allow_list(["service.instance.id"])
            .build()
            .unwrap();
        let (provider, renderer) = provider_and_renderer_with(resource(), reader);
        // With no labels, the registry sorts this series ahead of the exporter's own
        // `target_info`, and its value differs from that one's.
        record_gauge(&provider, "target.info");

        assert_eq!(expected, renderer.render().unwrap());
    }

    assert_eq!(vec!["target_info"], warned_metrics(&warnings));
}

#[test]
fn other_readers_keep_every_instrument() {
    let exporter = InMemoryMetricExporter::default();
    let reader = Reader::builder()
        .with_instrument_allow_list(["app.records"])
        .build()
        .unwrap();
    let provider = Builder::new(resource())
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .with_prometheus(reader)
        .build();
    record_counter(&provider, "app.records");
    provider
        .meter("nisshi-test")
        .f64_histogram("app.request.duration")
        .with_unit("ms")
        .build()
        .record(42.0, &[]);

    provider.force_flush().unwrap();

    let mut exported = exporter
        .get_finished_metrics()
        .unwrap()
        .iter()
        .flat_map(|resource| resource.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .map(|metric| (metric.name().to_owned(), metric.unit().to_owned()))
        .collect::<Vec<_>>();
    exported.sort();
    assert_eq!(
        vec![
            ("app.records".to_owned(), String::new()),
            ("app.request.duration".to_owned(), "ms".to_owned()),
        ],
        exported
    );
}
