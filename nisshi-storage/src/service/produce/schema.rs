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
    convert::Infallible,
    fmt::{self, Debug},
};

use nisshi_sans_io::{
    produce_response::PartitionProduceResponse,
    record::{deflated, inflated},
};
use nisshi_schema::Registry;
use rama::{Layer, Service};
use tracing::{debug, instrument};

use super::{
    deadline::{Deadline, Stage},
    partition::PartitionProduce,
    response,
};

/// A [`Layer`] that validates the records of a batch against the schema of the topic in
/// `schemas`, and gives its inner [`Service`] the batch with its decoded records.
#[derive(Clone, Debug, Default)]
pub struct SchemaValidationLayer {
    schemas: Option<Registry>,
}

impl SchemaValidationLayer {
    /// Returns a layer that validates against the schemas in `schemas`. A layer without `schemas`
    /// does not validate.
    pub fn new(schemas: Option<Registry>) -> Self {
        Self { schemas }
    }
}

impl<S> Layer<S> for SchemaValidationLayer {
    type Service = SchemaValidationService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        SchemaValidationService {
            schemas: self.schemas.clone(),
            inner,
        }
    }
}

/// A [`Service`] passing a batch and its decoded records to `inner` when the records match the schema of the topic, or
/// answering the partition with the error code of the failed validation.
///
/// The service passes the batch without validation when it has no schemas, or when the topic's
/// `schema.validation` is `false` and the topic has no `lake.sink`. A topic that has no schema in
/// the registry has nothing to validate against.
#[derive(Clone)]
pub struct SchemaValidationService<S> {
    schemas: Option<Registry>,
    inner: S,
}

impl<S> Debug for SchemaValidationService<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(SchemaValidationService))
            .field("schemas", &self.schemas)
            .finish()
    }
}

impl<S> Service<PartitionProduce<(deflated::Batch, inflated::Batch)>> for SchemaValidationService<S>
where
    S: Service<
            PartitionProduce<(deflated::Batch, inflated::Batch)>,
            Output = PartitionProduceResponse,
            Error = Infallible,
        >,
{
    type Output = PartitionProduceResponse;
    type Error = Infallible;

    #[instrument(skip_all)]
    async fn serve(
        &self,
        request: PartitionProduce<(deflated::Batch, inflated::Batch)>,
    ) -> Result<Self::Output, Self::Error> {
        let (request, (batch, inflated)) = request.take_batch();

        // The batch is validated here, on the records that the timestamp step decoded, and before
        // storage moves the high watermark, so that a batch rejected here leaves no state behind.
        // Storage does not validate the schema, because it would decode the batch a second time.
        // Because no offsets are reserved yet, a producer can safely send the batch again after
        // the registry fails to read the schema, which validation answers with a retriable error.
        //
        // A topic with a lake sink validates whatever its `schema.validation` is. The lake
        // converts the records through the schema after storage has reserved the batch's
        // offsets, so the registry also checks here that the lake can store the batch, before
        // the batcher merges it with other producers' batches.
        //
        // Validation can wait for the registry to read the topic's schema, so it stops at the
        // request's deadline. A request without acks has no deadline, and waits.
        if let Some(schemas) = &self.schemas
            && request.configuration.validates_schema()
        {
            let Ok(validation) = request
                .deadline
                .bound(schemas.validate_for_lake(
                    &request.topic,
                    &inflated,
                    request.configuration.lake_sink(),
                ))
                .await
            else {
                return Ok(Deadline::timed_out(Stage::NotStarted, request.index));
            };

            if let Err(error) = validation
                .inspect(|validation| debug!(?validation))
                .inspect_err(|err| debug!(?err))
            {
                return Ok(validation_failure(
                    &request.topic,
                    request.index,
                    &batch,
                    error,
                ));
            }
        }

        self.inner
            .serve(request.with_batch((batch, inflated)))
            .await
    }
}

/// Returns the response for `batch`, sent for the partition at `index` of `topic`, that the schema
/// validation refused with `error`. The response carries the message of an
/// [`nisshi_schema::Error::Rejected`], which the producer's exception shows.
fn validation_failure(
    topic: &str,
    index: i32,
    batch: &deflated::Batch,
    error: nisshi_schema::Error,
) -> PartitionProduceResponse {
    let message = match &error {
        nisshi_schema::Error::Rejected { message, .. } => Some(message.to_owned()),
        _ => None,
    };

    let response = response::produce_failure(
        topic,
        index,
        batch.producer_id,
        batch.producer_epoch,
        batch.base_sequence,
        error.into(),
    );

    if message.is_some() {
        response.error_message(message)
    } else {
        response
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use nisshi_sans_io::{
        Ack, ErrorCode,
        record::{Record, inflated},
        topic_config,
    };
    use url::Url;

    use super::*;
    use crate::{
        Result,
        service::produce::tests::support::{RecordingPartitions, error_code, partition_produce},
    };

    fn person_schemas() -> Result<Registry> {
        Registry::builder_try_from_url(&Url::parse("file://../etc/schema")?)
            .map(|builder| builder.build())
            .map_err(Into::into)
    }

    /// A batch of one person of `age`, with the same batch decoded. The person schema rejects a
    /// negative age.
    fn person(age: i64) -> Result<(deflated::Batch, inflated::Batch)> {
        let deflated = inflated::Batch::builder()
            .record(
                Record::builder()
                    .key(Some(Bytes::from_static(b"\"345-67-6543\"")))
                    .value(Some(Bytes::from(format!(
                        r#"{{"firstName":"John","lastName":"Doe","age":{age}}}"#
                    )))),
            )
            .build()
            .and_then(deflated::Batch::try_from)?;

        let inflated = inflated::Batch::try_from(&deflated)?;

        Ok((deflated, inflated))
    }

    #[tokio::test]
    async fn a_batch_that_matches_the_schema_is_passed_on_with_its_decoded_records() -> Result<()> {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();
        let sent = person(21)?;

        let Ok(response) = SchemaValidationLayer::new(Some(person_schemas()?))
            .layer(inner.clone())
            .serve(partition_produce(sent.clone(), &[]))
            .await;

        assert_eq!(ErrorCode::None, error_code(&response));
        assert_eq!(vec![sent], inner.served());

        Ok(())
    }

    #[tokio::test]
    async fn a_batch_that_breaks_the_schema_is_an_invalid_record_and_is_not_passed_on() -> Result<()>
    {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();

        let Ok(response) = SchemaValidationLayer::new(Some(person_schemas()?))
            .layer(inner.clone())
            .serve(partition_produce(person(-1)?, &[]))
            .await;

        assert_eq!(ErrorCode::InvalidRecord, error_code(&response));
        assert!(inner.served().is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn a_topic_with_schema_validation_off_passes_a_batch_that_breaks_the_schema() -> Result<()>
    {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();

        let Ok(response) = SchemaValidationLayer::new(Some(person_schemas()?))
            .layer(inner.clone())
            .serve(partition_produce(
                person(-1)?,
                &[(topic_config::SCHEMA_VALIDATION, "false")],
            ))
            .await;

        assert_eq!(ErrorCode::None, error_code(&response));
        assert_eq!(1, inner.served().len());

        Ok(())
    }

    #[tokio::test]
    async fn a_topic_with_a_lake_sink_validates_when_schema_validation_is_off() -> Result<()> {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();

        let Ok(response) = SchemaValidationLayer::new(Some(person_schemas()?))
            .layer(inner.clone())
            .serve(partition_produce(
                person(-1)?,
                &[
                    (topic_config::SCHEMA_VALIDATION, "false"),
                    (topic_config::LAKE_SINK, "true"),
                ],
            ))
            .await;

        assert_eq!(ErrorCode::InvalidRecord, error_code(&response));
        assert!(inner.served().is_empty());

        Ok(())
    }

    #[tokio::test]
    async fn a_layer_without_schemas_passes_a_batch_that_breaks_the_schema() -> Result<()> {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();

        let Ok(response) = SchemaValidationLayer::new(None)
            .layer(inner.clone())
            .serve(partition_produce(person(-1)?, &[]))
            .await;

        assert_eq!(ErrorCode::None, error_code(&response));
        assert_eq!(1, inner.served().len());

        Ok(())
    }

    #[test]
    fn a_refusal_with_a_message_answers_its_error_code_and_carries_the_message() -> Result<()> {
        let (batch, _) = person(21)?;

        let response = validation_failure(
            "abc",
            3,
            &batch,
            nisshi_schema::Error::Rejected {
                error_code: ErrorCode::InvalidRecord,
                message: String::from("Send fewer records in each batch."),
            },
        );

        assert_eq!(ErrorCode::InvalidRecord, error_code(&response));
        assert_eq!(
            Some("Send fewer records in each batch."),
            response.error_message.as_deref()
        );

        Ok(())
    }

    /// A read of the registry that takes an hour, longer than any produce deadline.
    #[cfg(feature = "dynostore")]
    fn hour_long_schema_reads() -> Registry {
        use object_store::{
            memory::InMemory,
            throttle::{ThrottleConfig, ThrottledStore},
        };

        Registry::new(ThrottledStore::new(
            InMemory::new(),
            ThrottleConfig {
                wait_get_per_call: std::time::Duration::from_secs(3_600),
                ..ThrottleConfig::default()
            },
        ))
    }

    #[cfg(feature = "dynostore")]
    #[tokio::test(start_paused = true)]
    async fn a_schema_read_that_outlasts_the_deadline_times_out_without_a_write() -> Result<()> {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();
        let mut request = partition_produce(person(21)?, &[]);
        request.deadline = Deadline::new(Ack::Leader, 1_000);

        let Ok(response) = SchemaValidationLayer::new(Some(hour_long_schema_reads()))
            .layer(inner.clone())
            .serve(request)
            .await;

        assert_eq!(ErrorCode::RequestTimedOut, error_code(&response));
        assert!(inner.served().is_empty());

        Ok(())
    }

    #[cfg(feature = "dynostore")]
    #[tokio::test(start_paused = true)]
    async fn without_acks_a_schema_read_has_no_deadline() -> Result<()> {
        let inner = RecordingPartitions::<(deflated::Batch, inflated::Batch)>::default();
        let mut request = partition_produce(person(21)?, &[]);
        request.deadline = Deadline::new(Ack::None, 1_000);

        let Ok(response) = SchemaValidationLayer::new(Some(hour_long_schema_reads()))
            .layer(inner.clone())
            .serve(request)
            .await;

        assert_eq!(ErrorCode::None, error_code(&response));
        assert_eq!(1, inner.served().len());

        Ok(())
    }
}
