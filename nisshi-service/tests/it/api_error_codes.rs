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

//! `nisshi_api_error_codes`: each Produce and Fetch response that the broker encodes adds the
//! count of each Kafka error code in it, `NONE` included, by `api_key` and `error_code`.
//!
//! The metric is read from a process-wide meter provider, which has to be installed before the
//! first instrument is created. nextest runs each test in a process of its own, so that holds
//! here. `cargo test` would share one process across the whole `it` binary.

use std::{assert_matches, collections::BTreeMap};

use anyhow::Result;
use nisshi_sans_io::{
    ApiKey as _, Body, Error as SansIoError, ErrorCode, FetchRequest, FetchResponse,
    MetadataRequest, MetadataResponse, ProduceRequest, ProduceResponse, Request, RequestInput,
    SuppressResponseExtension,
    fetch_response::{FetchableTopicResponse, PartitionData},
    produce_response::{PartitionProduceResponse, TopicProduceResponse},
};
use nisshi_service::{
    BytesFrameLayer, BytesLayer, FrameBytesLayer, FrameRouteService, RequestFrameLayer,
    RequestLayer, ResponseService, routable_max_version,
};
use opentelemetry::{Value, global};
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, PeriodicReader, SdkMeterProvider,
    data::{AggregatedMetrics, MetricData},
};
use rama::{Layer as _, Service as _, extensions::Extensions};
use uuid::Uuid;

use crate::common::{Error, init_tracing};

const API_ERROR_CODES: &str = "nisshi_api_error_codes";
const API_ERRORS: &str = "nisshi_api_errors";
const API_REQUESTS: &str = "nisshi_api_requests";

/// One exported data point of a u64 sum: its attributes as text, and its value.
type Point = (BTreeMap<String, String>, u64);

/// Installs a meter provider that exports to the returned in-memory exporter.
fn install_meter_provider() -> (SdkMeterProvider, InMemoryMetricExporter) {
    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_reader(PeriodicReader::builder(exporter.clone()).build())
        .build();
    global::set_meter_provider(provider.clone());
    (provider, exporter)
}

/// Returns the data points of the u64 sum `name` from the latest export, after a flush.
fn points(
    provider: &SdkMeterProvider,
    exporter: &InMemoryMetricExporter,
    name: &str,
) -> Result<Vec<Point>> {
    provider.force_flush()?;

    let finished = exporter.get_finished_metrics()?;

    // The exporter keeps every export and a sum is cumulative, so the last export holds the
    // current values.
    Ok(finished
        .last()
        .into_iter()
        .flat_map(|resource| resource.scope_metrics())
        .flat_map(|scope| scope.metrics())
        .filter(|metric| metric.name() == name)
        .filter_map(|metric| match metric.data() {
            AggregatedMetrics::U64(MetricData::Sum(sum)) => Some(sum),
            _ => None,
        })
        .flat_map(|sum| sum.data_points())
        .map(|point| {
            (
                point
                    .attributes()
                    .map(|attribute| {
                        if attribute.key.as_str() == "api_key" {
                            assert_matches!(&attribute.value, Value::I64(_));
                        }
                        (attribute.key.to_string(), attribute.value.to_string())
                    })
                    .collect(),
                point.value(),
            )
        })
        .collect())
}

/// Returns the attributes of a `nisshi_api_error_codes` point.
fn error_code_attributes(api_key: i16, error_code: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("api_key".to_owned(), api_key.to_string()),
        ("error_code".to_owned(), error_code.to_owned()),
    ])
}

/// Sends `request` through the client and server layers to a handler that answers `response`,
/// and marks the response for suppression first when `suppress` is set, as an `acks=0`
/// Produce handler does.
async fn exchange<Q>(
    request: Q,
    response: Q::Response,
    extensions: Extensions,
    suppress: bool,
) -> Result<Q::Response, Error>
where
    Q: Request + TryFrom<Body, Error = SansIoError> + Clone + Send + Sync + 'static,
    Q::Response: TryFrom<Body, Error = SansIoError> + Clone + Send + Sync + 'static,
    Body: From<Q::Response>,
{
    let frame_route = FrameRouteService::<Error>::builder()
        .with_service(RequestLayer::<Q>::new().into_layer(ResponseService::new(
            move |input: RequestInput<Q>| {
                if suppress {
                    SuppressResponseExtension::mark(&input.extensions);
                }
                Ok::<_, Error>(response.clone())
            },
        )))
        .and_then(|builder| builder.build())?;

    let service = (
        RequestFrameLayer,
        FrameBytesLayer,
        BytesLayer,
        BytesFrameLayer::default(),
    )
        .into_layer(frame_route);

    service
        .serve(RequestInput {
            request,
            extensions,
        })
        .await
}

fn produce_request() -> ProduceRequest {
    ProduceRequest::default()
        .acks(-1)
        .timeout_ms(30_000)
        .topic_data(Some([].into()))
}

fn produce_partition(index: i32, error_code: ErrorCode) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .index(index)
        .error_code(error_code.into())
        .base_offset(-1)
        .log_append_time_ms(Some(-1))
        .log_start_offset(Some(-1))
        .record_errors(Some([].into()))
}

/// A Produce response with two partitions answered `KAFKA_STORAGE_ERROR` and one answered
/// `NONE`.
fn produce_response() -> ProduceResponse {
    produce_response_with_partitions(vec![
        produce_partition(0, ErrorCode::KafkaStorageError),
        produce_partition(1, ErrorCode::None),
        produce_partition(2, ErrorCode::KafkaStorageError),
    ])
}

fn successful_produce_response() -> ProduceResponse {
    produce_response_with_partitions(vec![
        produce_partition(0, ErrorCode::None),
        produce_partition(1, ErrorCode::None),
    ])
}

fn produce_response_with_partitions(partitions: Vec<PartitionProduceResponse>) -> ProduceResponse {
    ProduceResponse::default()
        .responses(Some(
            [TopicProduceResponse::default()
                .name("orders".into())
                .partition_responses(Some(partitions))]
            .into(),
        ))
        .throttle_time_ms(Some(0))
        .node_endpoints(Some([].into()))
}

#[tokio::test]
async fn produce_answered_with_kafka_storage_error_counts_each_partition() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    _ = exchange(
        produce_request(),
        produce_response(),
        Extensions::default(),
        false,
    )
    .await?;

    let mut points = points(&provider, &exporter, API_ERROR_CODES)?;
    points.sort();
    assert_eq!(
        vec![
            (
                error_code_attributes(ProduceRequest::KEY, "KafkaStorageError"),
                2
            ),
            (error_code_attributes(ProduceRequest::KEY, "None"), 1),
        ],
        points
    );

    Ok(())
}

#[tokio::test]
async fn produce_leaves_the_existing_request_metrics_unchanged() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    _ = exchange(
        produce_request(),
        produce_response(),
        Extensions::default(),
        false,
    )
    .await?;

    assert_eq!(
        vec![(produce_request_attributes(), 1)],
        points(&provider, &exporter, API_REQUESTS)?
    );
    assert_eq!(
        Vec::<Point>::new(),
        points(&provider, &exporter, API_ERRORS)?
    );

    Ok(())
}

fn produce_request_attributes() -> BTreeMap<String, String> {
    let api_version = routable_max_version(ProduceRequest::KEY).unwrap_or_default();
    BTreeMap::from([
        ("api_key".to_owned(), ProduceRequest::KEY.to_string()),
        ("api_version".to_owned(), api_version.to_string()),
    ])
}

#[tokio::test]
async fn failed_produce_response_encoding_counts_only_an_api_error() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    let response = exchange(
        produce_request(),
        // Produce requires a throttle time from v1 onward.
        produce_response().throttle_time_ms(None),
        Extensions::default(),
        false,
    )
    .await;

    assert_matches!(
        response,
        Err(Error::Protocol(SansIoError::MandatoryFieldUnset { field, .. }))
            if field.ends_with("throttle_time_ms")
    );
    assert_eq!(
        vec![(produce_request_attributes(), 1)],
        points(&provider, &exporter, API_ERRORS)?
    );
    assert_eq!(
        Vec::<Point>::new(),
        points(&provider, &exporter, API_REQUESTS)?
    );
    assert_eq!(
        Vec::<Point>::new(),
        points(&provider, &exporter, API_ERROR_CODES)?
    );

    Ok(())
}

fn fetch_request() -> FetchRequest {
    FetchRequest::default()
        .replica_id(Some(-1))
        .max_wait_ms(0)
        .min_bytes(1)
        .max_bytes(Some(50 * 1024))
        .isolation_level(Some(0))
        .session_id(Some(0))
        .session_epoch(Some(-1))
        .topics(Some([].into()))
        .forgotten_topics_data(Some([].into()))
        .rack_id(Some("".into()))
}

fn fetch_partition(index: i32, error_code: ErrorCode) -> PartitionData {
    PartitionData::default()
        .partition_index(index)
        .error_code(error_code.into())
        .high_watermark(-1)
        .last_stable_offset(Some(-1))
        .log_start_offset(Some(-1))
        .aborted_transactions(Some([].into()))
        .preferred_read_replica(Some(-1))
        .records(None)
}

#[tokio::test]
async fn fetch_counts_its_top_level_code_and_each_partition() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    let response = FetchResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(Some(ErrorCode::None.into()))
        .session_id(Some(0))
        .responses(Some(
            [FetchableTopicResponse::default()
                .topic(Some("orders".into()))
                .topic_id(Some(Uuid::from_u128(7).into_bytes()))
                .partitions(Some(
                    [
                        fetch_partition(0, ErrorCode::OffsetOutOfRange),
                        fetch_partition(1, ErrorCode::None),
                    ]
                    .into(),
                ))]
            .into(),
        ))
        .node_endpoints(Some([].into()));

    _ = exchange(fetch_request(), response, Extensions::default(), false).await?;

    let mut points = points(&provider, &exporter, API_ERROR_CODES)?;
    points.sort();
    assert_eq!(
        vec![
            (error_code_attributes(FetchRequest::KEY, "None"), 2),
            (
                error_code_attributes(FetchRequest::KEY, "OffsetOutOfRange"),
                1
            ),
        ],
        points
    );

    Ok(())
}

#[tokio::test]
async fn fetch_without_partitions_counts_its_top_level_failure() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    let response = FetchResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(Some(ErrorCode::InvalidRequest.into()))
        .session_id(Some(0))
        .responses(Some([].into()))
        .node_endpoints(Some([].into()));

    _ = exchange(fetch_request(), response, Extensions::default(), false).await?;

    assert_eq!(
        vec![(
            error_code_attributes(FetchRequest::KEY, "InvalidRequest"),
            1
        )],
        points(&provider, &exporter, API_ERROR_CODES)?
    );

    Ok(())
}

#[tokio::test]
async fn another_api_adds_no_error_codes() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    let request = MetadataRequest::default()
        .topics(Some([].into()))
        .allow_auto_topic_creation(Some(false))
        .include_cluster_authorized_operations(Some(false))
        .include_topic_authorized_operations(Some(false));

    let response = MetadataResponse::default()
        .brokers(Some([].into()))
        .topics(Some([].into()))
        .cluster_id(Some("nisshi".into()))
        .controller_id(Some(111))
        .throttle_time_ms(Some(0))
        .cluster_authorized_operations(Some(-1));

    _ = exchange(request, response, Extensions::default(), false).await?;

    // The request reached the broker and was counted, so the empty result below comes from the
    // API, not from a request that never arrived.
    assert_eq!(1, points(&provider, &exporter, API_REQUESTS)?.len());
    assert_eq!(
        Vec::<Point>::new(),
        points(&provider, &exporter, API_ERROR_CODES)?
    );

    Ok(())
}

/// Returns the request's `Extensions` with the suppression marker that the connection loop
/// inserts, so that a handler's mark has a marker to set.
fn extensions_with_marker() -> Extensions {
    let extensions = Extensions::default();
    _ = extensions.insert(SuppressResponseExtension::default());
    extensions
}

#[tokio::test]
async fn suppressed_acks_zero_response_adds_no_error_codes() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    _ = exchange(
        produce_request().acks(0),
        successful_produce_response(),
        extensions_with_marker(),
        true,
    )
    .await?;

    assert_eq!(
        Vec::<Point>::new(),
        points(&provider, &exporter, API_ERROR_CODES)?
    );

    // A suppressed response still counts as a request.
    assert_eq!(
        vec![1],
        points(&provider, &exporter, API_REQUESTS)?
            .into_iter()
            .map(|(_, value)| value)
            .collect::<Vec<_>>()
    );

    Ok(())
}

#[tokio::test]
async fn unmarked_response_with_the_marker_present_adds_error_codes() -> Result<()> {
    let _guard = init_tracing()?;
    let (provider, exporter) = install_meter_provider();

    _ = exchange(
        produce_request(),
        successful_produce_response(),
        extensions_with_marker(),
        false,
    )
    .await?;

    assert_eq!(
        vec![(error_code_attributes(ProduceRequest::KEY, "None"), 2)],
        points(&provider, &exporter, API_ERROR_CODES)?
    );

    Ok(())
}
