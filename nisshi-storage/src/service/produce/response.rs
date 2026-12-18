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

use nisshi_sans_io::{
    ErrorCode, ProduceResponse,
    produce_request::TopicProduceData,
    produce_response::{PartitionProduceResponse, TopicProduceResponse},
};
use tracing::{error, warn};

use super::rejection::storage_error_code;
use crate::Error;

/// Returns the response for the partition at `index` that answers with `error_code`.
pub(super) fn partition_error(index: i32, error_code: ErrorCode) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .index(index)
        .error_code(error_code.into())
        .base_offset(-1)
        .log_append_time_ms(Some(-1))
        .log_start_offset(Some(0))
        .record_errors(Some([].into()))
        .error_message(None)
        .current_leader(None)
}

/// Returns the response for `topic` that answers each of its partitions with `error_code`.
pub(super) fn topic_error(topic: TopicProduceData, error_code: ErrorCode) -> TopicProduceResponse {
    let partitions = topic
        .partition_data
        .unwrap_or_default()
        .iter()
        .map(|partition| partition_error(partition.index, error_code))
        .collect();

    TopicProduceResponse::default()
        .name(topic.name)
        .partition_responses(Some(partitions))
}

/// Returns the [`ProduceResponse`] that carries `responses`, one for each topic of the request.
pub(super) fn produce_response(responses: Vec<TopicProduceResponse>) -> ProduceResponse {
    ProduceResponse::default()
        .responses(Some(responses))
        .throttle_time_ms(Some(0))
        .node_endpoints(None)
}

/// Returns the response for a batch that `storage.produce_inflated()` or the schema validation failed with
/// `error`, and logs the failure once, with the partition: a rejection that the client caused is
/// a warning, and an internal failure is an error. The response carries the message of an
/// [`Error::Rejected`], which the producer's exception shows.
pub(super) fn produce_failure(
    name: &str,
    index: i32,
    producer_id: i64,
    producer_epoch: i16,
    base_sequence: i32,
    error: Error,
) -> PartitionProduceResponse {
    let error_code = storage_error_code(&error);

    if matches!(
        error_code,
        ErrorCode::UnknownServerError | ErrorCode::KafkaStorageError
    ) {
        error!(
            topic = name,
            partition = index,
            producer_id,
            producer_epoch,
            base_sequence,
            ?error,
            "produce failed"
        );
    } else if let Error::MessageTooLarge { size, limit } = error {
        warn!(
            topic = name,
            partition = index,
            producer_id,
            size,
            limit,
            "rejecting produce batch larger than max.message.bytes"
        );
    } else {
        warn!(
            topic = name,
            partition = index,
            producer_id,
            producer_epoch,
            base_sequence,
            ?error_code,
            %error,
            "rejecting produce batch"
        );
    }

    let response = partition_error(index, error_code);

    match error {
        // Kafka sends the same message, so that the producer's `RecordTooLargeException` names
        // both sizes.
        Error::MessageTooLarge { size, limit, .. } => response.error_message(Some(format!(
            "The record batch size in the append to {name}-{index} is {size} bytes which exceeds \
             the maximum configured value of {limit}."
        ))),
        Error::Rejected { message, .. } => response.error_message(Some(message)),
        _ => response,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failure_from_a_schema_rejection_answers_its_error_code_and_carries_its_message() {
        let error = Error::from(nisshi_schema::Error::Rejected {
            error_code: ErrorCode::InvalidRecord,
            message: String::from("Send fewer records in each batch."),
        });

        let response = produce_failure("abc", 3, -1, -1, -1, error);

        assert_eq!(i16::from(ErrorCode::InvalidRecord), response.error_code);
        assert_eq!(
            Some("Send fewer records in each batch."),
            response.error_message.as_deref()
        );
    }
}
