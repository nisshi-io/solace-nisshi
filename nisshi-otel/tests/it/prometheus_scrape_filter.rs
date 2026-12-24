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

use std::{sync::mpsc, thread, time::Duration};

use nisshi_otel::{prometheus::Reader, provider::Builder};
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use opentelemetry_sdk::{
    Resource,
    metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider},
};

use crate::common::{self, ReaderWarnings};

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
    let (warnings, _guard) = ReaderWarnings::capture();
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
    let (provider, renderer) = common::provider_and_renderer_with(resource, reader);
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
    let (_provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
}

#[test]
fn a_failed_collection_renders_nothing_with_an_allow_list() {
    let reader = Reader::builder()
        .with_target_info_allow_list(["service.instance.id"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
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
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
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
    let reader = Reader::builder()
        .with_instrument_allow_list(["app.requests", "app.up"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_counter(&provider, "app.requests");
    record_gauge(&provider, "app.up");
    // These two counters have names that mimic unit suffixes.
    record_counter(&provider, "app.requests.bytes");
    record_counter(&provider, "app.requests.ratio");
    record_gauge(&provider, "app.up.extra");

    let expected = r#"# HELP app_requests_total Counted
# TYPE app_requests_total counter
app_requests_total 5
# HELP app_up Measured
# TYPE app_up gauge
app_up 7
# HELP target_info Target metadata
# TYPE target_info gauge
target_info 1
"#;
    assert_eq!(expected, renderer.render().unwrap());
}

#[test]
fn entries_match_instrument_names_in_any_case() {
    let reader = Reader::builder()
        .with_instrument_allow_list(["App.Mixed"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_counter(&provider, "aPP.mixed");

    let expected = r#"# HELP aPP_mixed_total Counted
# TYPE aPP_mixed_total counter
aPP_mixed_total 5
# HELP target_info Target metadata
# TYPE target_info gauge
target_info 1
"#;
    assert_eq!(expected, renderer.render().unwrap());
}

#[test]
fn a_name_shared_with_an_unlisted_instrument_is_left_out_with_one_warning() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let reader = Reader::builder()
        .with_instrument_allow_list(["app.up", "app.records"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_gauge(&provider, "app.up");
    record_counter(&provider, "app.records");
    // Renders to `app_up`, the name of the listed gauge.
    record_gauge(&provider, "app-up");
    // Renders to `app_records_total`, the name of the listed counter, with another type.
    record_gauge(&provider, "app.records.total");

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    let recorded = warnings.recorded();
    let mut fields = recorded
        .iter()
        .map(|fields| {
            ["metric", "listed_instruments", "unlisted_instruments"]
                .map(|field| fields.get(field).cloned().unwrap_or_default())
        })
        .collect::<Vec<_>>();
    fields.sort();
    assert_eq!(
        vec![
            ["app_records_total", "app.records", "app.records.total"].map(String::from),
            ["app_up", "app.up", "app-up"].map(String::from),
        ],
        fields
    );
    for event in &recorded {
        assert!(
            event["message"].contains("distinct Prometheus names"),
            "{event:?}"
        );
    }
    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    assert_eq!(recorded, warnings.recorded());
}

#[test]
fn a_rendered_name_on_the_list_warns_with_the_instrument_name() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let reader = Reader::builder()
        .with_instrument_allow_list(["app_hits_total"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_counter(&provider, "app.hits");

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    let recorded = warnings.recorded();
    assert_eq!(1, recorded.len(), "{recorded:?}");
    assert_eq!(
        [Some("app_hits_total"), Some("app.hits")],
        [
            recorded[0].get("entry").map(String::as_str),
            recorded[0].get("instrument").map(String::as_str)
        ]
    );
    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    assert_eq!(recorded, warnings.recorded());
}

#[test]
fn a_valid_entry_suppresses_rendered_name_advice_in_either_registration_order() {
    for counter_first in [true, false] {
        let (warnings, _guard) = ReaderWarnings::capture();
        let reader = Reader::builder()
            .with_instrument_allow_list(["app_up"])
            .build()
            .unwrap();
        let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
        if counter_first {
            record_counter(&provider, "App_Up");
            record_gauge(&provider, "app.up");
        } else {
            record_gauge(&provider, "app.up");
            record_counter(&provider, "App_Up");
        }

        let text = renderer.render().unwrap();
        assert!(text.contains("App_Up_total 5"), "{text}");
        assert!(!text.contains("app_up 7"), "{text}");
        assert!(warnings.recorded().is_empty(), "{warnings:?}");
    }
}

#[test]
fn a_rendered_name_can_match_an_instrument_created_after_the_warning() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let reader = Reader::builder()
        .with_instrument_allow_list(["app_up"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_gauge(&provider, "app.up");

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    let recorded = warnings.recorded();
    assert_eq!(recorded.len(), 1);
    assert!(
        recorded[0]["message"].contains("If you intended"),
        "{recorded:?}"
    );

    record_counter(&provider, "app_up");
    let text = renderer.render().unwrap();
    assert!(text.contains("app_up_total 5"), "{text}");
    assert_eq!(recorded, warnings.recorded());
}

#[test]
fn a_second_spelling_can_hide_a_listed_gauge_even_if_the_sdk_reuses_the_first() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let reader = Reader::builder()
        .with_instrument_allow_list(["App-Up"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_gauge(&provider, "App-Up");
    record_gauge(&provider, "app.up");
    let text = renderer.render().unwrap();
    assert!(text.contains("App_Up 7"), "{text}");
    assert!(warnings.recorded().is_empty());

    record_gauge(&provider, "App.Up");
    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    let recorded = warnings.recorded();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0]["metric"], "App_Up");
    assert_eq!(recorded[0]["unlisted_instruments"], "App.Up");
    assert!(recorded[0]["message"].contains("may"), "{recorded:?}");
    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
    assert_eq!(recorded, warnings.recorded());
}

#[test]
fn each_unit_and_kind_renders_under_its_listed_name() {
    let (warnings, _guard) = ReaderWarnings::capture();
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
        // Units that the naming copy does not know, so that an exporter version that learns
        // one renders a name the copy does not compute.
        "Pa",
        "kg",
        "cm",
        "By/ms",
        "km/h",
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
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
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
    assert!(warnings.recorded().is_empty(), "{warnings:?}");
}

#[test]
fn an_instrument_allow_list_alone_leaves_target_info_without_attributes() {
    // An empty allow-list lists no instrument, so the recorded one stays off the scrape.
    let reader = Reader::builder()
        .with_instrument_allow_list(Vec::<String>::new())
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_counter(&provider, "app.records");

    assert_eq!(TARGET_INFO_WITHOUT_LABELS, renderer.render().unwrap());
}

#[test]
fn duplicate_series_warn_only_when_their_instrument_is_listed() {
    for (listed, expected) in [
        (vec!["app.other"], vec![]),
        (vec!["app.other", "app.records"], vec!["app_records_total"]),
    ] {
        let (warnings, _guard) = ReaderWarnings::capture();
        let reader = Reader::builder()
            .with_instrument_allow_list(listed)
            .build()
            .unwrap();
        let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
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
        assert_eq!(warnings.take_metrics(), expected);
    }
}

#[test]
fn an_instrument_named_target_info_does_not_reach_the_scrape() {
    let expected = r#"# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0"} 1
"#;

    // An unlisted instrument leaves the scrape without a warning, as any unlisted instrument
    // does. A listed one, or any one without an instrument allow-list, warns.
    for (listed, expected_warnings) in [
        (Some(Vec::new()), vec![]),
        (Some(vec!["target.info"]), vec!["target_info"]),
        (None, vec!["target_info"]),
    ] {
        let (warnings, _guard) = ReaderWarnings::capture();
        let mut builder = Reader::builder().with_target_info_allow_list(["service.instance.id"]);
        if let Some(listed) = listed {
            builder = builder.with_instrument_allow_list(listed);
        }
        let reader = builder.build().unwrap();
        let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
        // With no labels, the registry sorts this series ahead of the exporter's own
        // `target_info`, and its value differs from that one's.
        record_gauge(&provider, "target.info");

        assert_eq!(expected, renderer.render().unwrap());
        assert_eq!(warnings.take_metrics(), expected_warnings);
    }
}

#[test]
fn a_reserved_name_warns_once_even_when_the_resource_is_empty() {
    let (warnings, _guard) = ReaderWarnings::capture();
    let reader = Reader::builder()
        .with_target_info_allow_list(["service.instance.id"])
        .build()
        .unwrap();
    let (provider, renderer) =
        common::provider_and_renderer_with(Resource::builder_empty().build(), reader);
    record_gauge(&provider, "target.info");

    assert_eq!("", renderer.render().unwrap());
    assert_eq!(warnings.take_metrics(), ["target_info"]);
    assert_eq!("", renderer.render().unwrap());
    assert!(warnings.take_metrics().is_empty());
}

#[test]
fn other_readers_keep_every_instrument() {
    let exporter = InMemoryMetricExporter::default();
    let reader = Reader::builder()
        .with_instrument_allow_list(["app.records"])
        .build()
        .unwrap();
    let provider = Builder::new(common::resource())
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
        .last()
        .unwrap()
        .scope_metrics()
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

#[test]
fn a_callback_that_creates_an_instrument_again_does_not_block_a_render() {
    let reader = Reader::builder()
        .with_instrument_allow_list(["app.records", "app.queue.depth"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    let meter = provider.meter("nisshi-test");
    meter.u64_counter("app.records").build().add(5, &[]);
    let callback_meter = meter.clone();
    // The callback runs inside the render's collection. Creating the existing counter again
    // runs the provider's views, so a render that held the allow-list's table during the
    // collection would wait for itself. A new instrument would wait in the SDK instead.
    let gauge = meter
        .u64_observable_gauge("app.queue.depth")
        .with_callback(move |observer| {
            _ = callback_meter.u64_counter("app.records").build();
            observer.observe(7, &[]);
        })
        .build();
    let (rendered, render) = mpsc::channel();

    _ = thread::spawn(move || _ = rendered.send(renderer.render().unwrap()));

    let Ok(text) = render.recv_timeout(Duration::from_secs(30)) else {
        // Dropping the provider would wait for the blocked render, so the test leaks it to
        // fail instead of hanging.
        std::mem::forget((provider, meter, gauge));
        panic!("the render did not finish");
    };
    assert!(
        text.lines().any(|line| line == "app_queue_depth 7"),
        "{text}"
    );
}

#[test]
fn each_builder_choice_survives_the_others_and_a_later_call_replaces_an_earlier_one() {
    let reader = Reader::builder()
        .with_resource_attributes_as_labels(["service.instance.id"])
        .with_target_info_allow_list(["service.name"])
        .with_target_info_allow_list(["service.instance.id"])
        .with_instrument_allow_list(["app.other"])
        .with_instrument_allow_list(["app.records"])
        .build()
        .unwrap();
    let (provider, renderer) = common::provider_and_renderer_with(common::resource(), reader);
    record_counter(&provider, "app.records");
    record_counter(&provider, "app.other");

    let expected = r#"# HELP app_records_total Counted
# TYPE app_records_total counter
app_records_total{service_instance_id="pod-0"} 5
# HELP target_info Target metadata
# TYPE target_info gauge
target_info{service_instance_id="pod-0"} 1
"#;
    assert_eq!(expected, renderer.render().unwrap());
}
