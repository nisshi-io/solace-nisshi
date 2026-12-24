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

use nisshi_otel::prometheus::Reader;
use opentelemetry::{KeyValue, metrics::MeterProvider as _};
use opentelemetry_sdk::Resource;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::common::{ReaderWarnings, provider_and_renderer_with, resource};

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
