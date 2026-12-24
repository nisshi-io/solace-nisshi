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
    io::{BufRead as _, BufReader, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
};

use nisshi_otel::provider::Builder;
use opentelemetry::{global, metrics::MeterProvider as _};
use opentelemetry_proto::tonic::{
    collector::metrics::v1::ExportMetricsServiceRequest,
    common::v1::any_value,
    metrics::v1::{metric, number_data_point},
};
use opentelemetry_sdk::{
    Resource,
    metrics::{
        InMemoryMetricExporter, PeriodicReader,
        data::{AggregatedMetrics, MetricData},
    },
};
use prost::Message as _;
use temp_env::with_vars;
use url::Url;

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
}

type Requests = Arc<Mutex<Vec<Request>>>;

/// Starts a fake OTLP/HTTP collector on a free local port and returns its URL and the
/// requests it receives. It records each request before replying so a flush waits for
/// the record.
fn start_collector() -> (Url, Requests) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let requests = Requests::default();

    let recorded = Arc::clone(&requests);
    _ = thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let recorded = Arc::clone(&recorded);
            _ = thread::spawn(move || answer(stream, &recorded));
        }
    });

    (url, requests)
}

fn answer(stream: TcpStream, requests: &Requests) {
    let mut reader = BufReader::new(stream);

    loop {
        let mut request_line = String::new();
        if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
            return;
        }

        let mut content_length = 0;
        loop {
            let mut header = String::new();
            _ = reader.read_line(&mut header).unwrap();
            let header = header.trim_end();
            if header.is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap();
            }
        }

        let mut body = vec![0; content_length];
        reader.read_exact(&mut body).unwrap();

        let mut parts = request_line.split_whitespace();
        requests.lock().unwrap().push(Request {
            method: parts.next().unwrap().to_owned(),
            path: parts.next().unwrap().to_owned(),
            body,
        });

        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n")
            .unwrap();
    }
}

fn with_collector_environment<T>(build: impl FnOnce() -> T) -> T {
    with_vars(
        [
            // Keep the local export out of any HTTP proxy.
            ("NO_PROXY", Some("127.0.0.1")),
            ("no_proxy", Some("127.0.0.1")),
            ("OTEL_SERVICE_NAME", None),
            ("OTEL_RESOURCE_ATTRIBUTES", None),
            ("OTEL_METRIC_EXPORT_INTERVAL", None),
            ("OTEL_EXPORTER_OTLP_COMPRESSION", None),
            ("OTEL_EXPORTER_OTLP_METRICS_COMPRESSION", None),
        ],
        build,
    )
}

fn assert_records_exported(requests: &Requests) {
    let requests = requests.lock().unwrap();
    assert_eq!(1, requests.len());
    let request = &requests[0];
    assert_eq!("POST", request.method);
    assert_eq!("/v1/metrics", request.path);

    let export = ExportMetricsServiceRequest::decode(request.body.as_slice()).unwrap();
    let metrics = &export.resource_metrics[0];
    let service = metrics
        .resource
        .as_ref()
        .unwrap()
        .attributes
        .iter()
        .find(|attribute| attribute.key == "service.name")
        .unwrap();
    assert_eq!(
        Some(any_value::Value::StringValue("svc-a".into())),
        service.value.as_ref().unwrap().value
    );

    let (scope, counter) = metrics
        .scope_metrics
        .iter()
        .flat_map(|scope| scope.metrics.iter().map(move |metric| (scope, metric)))
        .find(|(_, metric)| metric.name == "records")
        .unwrap();
    // OTLP keeps the scope. Only the Prometheus reader drops it.
    assert_eq!("nisshi-test", scope.scope.as_ref().unwrap().name);
    let Some(metric::Data::Sum(sum)) = &counter.data else {
        panic!("expected a sum for records, got {:?}", counter.data);
    };
    assert!(sum.is_monotonic);
    assert_eq!(
        Some(number_data_point::Value::AsInt(1)),
        sum.data_points[0].value
    );
}

#[test]
fn meter_provider_pushes_to_otlp_through_the_global_provider() {
    let (url, requests) = start_collector();
    let provider =
        with_collector_environment(|| nisshi_otel::meter_provider(url, "svc-a").unwrap());

    global::meter("nisshi-test")
        .u64_counter("records")
        .build()
        .add(1, &[]);

    provider.force_flush().unwrap();
    assert_records_exported(&requests);
}

#[cfg(feature = "prometheus")]
#[test]
fn one_provider_pushes_and_renders_the_same_counter() {
    let (url, requests) = start_collector();
    let reader = nisshi_otel::prometheus::Reader::builder().build().unwrap();
    let renderer = reader.renderer();
    let resource = Resource::builder_empty().with_service_name("svc-a").build();
    let provider = with_collector_environment(|| {
        Builder::new(resource)
            .with_otlp(&url)
            .unwrap()
            .with_prometheus(reader)
            .build()
    });
    provider
        .meter("nisshi-test")
        .u64_counter("records")
        .build()
        .add(1, &[]);

    provider.force_flush().unwrap();
    assert_records_exported(&requests);
    let text = renderer.render().unwrap();
    assert!(text.lines().any(|line| line == "records_total 1"), "{text}");
}

#[test]
fn caller_supplied_reader_exports_the_counter() {
    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone()).build();
    let provider = Builder::new(Resource::builder_empty().build())
        .with_reader(reader)
        .build();
    provider
        .meter("nisshi-test")
        .u64_counter("records")
        .build()
        .add(5, &[]);

    provider.force_flush().unwrap();
    let exports = exporter.get_finished_metrics().unwrap();
    let counter = exports
        .iter()
        .flat_map(|resource| resource.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .find(|metric| metric.name() == "records")
        .unwrap();
    let AggregatedMetrics::U64(MetricData::Sum(sum)) = counter.data() else {
        panic!("expected a u64 sum for records, got {:?}", counter.data());
    };
    assert_eq!(5, sum.data_points().next().unwrap().value());
}
