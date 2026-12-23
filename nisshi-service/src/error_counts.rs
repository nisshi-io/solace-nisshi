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

//! The Kafka error codes that a Produce or Fetch response carries, counted for
//! [`API_ERROR_CODES`].

use nisshi_sans_io::{Body, ErrorCode};
use opentelemetry::KeyValue;

use crate::API_ERROR_CODES;

/// The number of times each Kafka error code occurs in one response, counted as Kafka's
/// `errorCounts()` counts them.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct ErrorCounts(Vec<(i16, u64)>);

impl ErrorCounts {
    /// Returns the error codes of a Produce or Fetch response, or `None` for a response of
    /// any other API.
    ///
    /// A Produce response counts each partition ([ProduceResponse.java#L152-L156]). A Fetch
    /// response counts its top-level code and then each partition
    /// ([FetchResponse.java#L131-L139]). Kafka reads an absent top-level code (below v7) as its
    /// default, `NONE`, and counts it.
    ///
    /// [ProduceResponse.java#L152-L156]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/ProduceResponse.java#L152-L156
    /// [FetchResponse.java#L131-L139]: https://github.com/apache/kafka/blob/3.9.1/clients/src/main/java/org/apache/kafka/common/requests/FetchResponse.java#L131-L139
    pub(crate) fn of(body: &Body) -> Option<Self> {
        let mut counts = Self::default();

        match body {
            Body::ProduceResponse(response) => {
                response
                    .responses
                    .iter()
                    .flatten()
                    .flat_map(|topic| topic.partition_responses.iter().flatten())
                    .for_each(|partition| counts.add(partition.error_code));
            }

            Body::FetchResponse(response) => {
                counts.add(
                    response
                        .error_code
                        .unwrap_or_else(|| ErrorCode::None.into()),
                );

                response
                    .responses
                    .iter()
                    .flatten()
                    .flat_map(|topic| topic.partitions.iter().flatten())
                    .for_each(|partition| counts.add(partition.error_code));
            }

            _ => return None,
        }

        Some(counts)
    }

    // A response holds one to three distinct codes in practice, so a linear scan of a short
    // list costs less than a map.
    fn add(&mut self, error_code: i16) {
        match self.0.iter_mut().find(|(code, _)| *code == error_code) {
            Some((_, count)) => *count += 1,
            None => self.0.push((error_code, 1)),
        }
    }

    /// Adds each count to [`API_ERROR_CODES`], under `api_key` and the code's label.
    pub(crate) fn record(&self, api_key: i16) {
        for (error_code, count) in &self.0 {
            API_ERROR_CODES.add(
                *count,
                &[
                    KeyValue::new("api_key", i64::from(api_key)),
                    KeyValue::new("error_code", label(*error_code)),
                ],
            );
        }
    }
}

/// Returns the `error_code` label of `error_code`: the [`ErrorCode`] variant name, or the
/// decimal number for a code that [`ErrorCode`] does not know.
fn label(error_code: i16) -> String {
    ErrorCode::try_from(error_code).map_or_else(
        |_| error_code.to_string(),
        |error_code| format!("{error_code:?}"),
    )
}

#[cfg(test)]
mod tests {
    use nisshi_sans_io::{
        FetchResponse, MetadataResponse, ProduceResponse,
        fetch_response::{FetchableTopicResponse, PartitionData},
        produce_response::{PartitionProduceResponse, TopicProduceResponse},
    };

    use super::*;

    fn produce_partition(error_code: ErrorCode) -> PartitionProduceResponse {
        PartitionProduceResponse::default().error_code(error_code.into())
    }

    fn fetch_partition(error_code: ErrorCode) -> PartitionData {
        PartitionData::default().error_code(error_code.into())
    }

    #[test]
    fn produce_counts_each_partition_across_topics() {
        let body = Body::ProduceResponse(ProduceResponse::default().responses(Some(vec![
            TopicProduceResponse::default().partition_responses(Some(vec![
                produce_partition(ErrorCode::KafkaStorageError),
                produce_partition(ErrorCode::None),
            ])),
            TopicProduceResponse::default().partition_responses(Some(vec![produce_partition(
                ErrorCode::KafkaStorageError,
            )])),
        ])));

        assert_eq!(
            Some(ErrorCounts(vec![
                (ErrorCode::KafkaStorageError.into(), 2),
                (ErrorCode::None.into(), 1),
            ])),
            ErrorCounts::of(&body)
        );
    }

    #[test]
    fn produce_with_no_partitions_counts_nothing() {
        let body = Body::ProduceResponse(ProduceResponse::default().responses(None));

        assert_eq!(Some(ErrorCounts::default()), ErrorCounts::of(&body));
    }

    #[test]
    fn fetch_counts_its_top_level_code_and_each_partition() {
        let body = Body::FetchResponse(
            FetchResponse::default()
                .error_code(Some(ErrorCode::None.into()))
                .responses(Some(vec![FetchableTopicResponse::default().partitions(
                    Some(vec![
                        fetch_partition(ErrorCode::OffsetOutOfRange),
                        fetch_partition(ErrorCode::None),
                    ]),
                )])),
        );

        assert_eq!(
            Some(ErrorCounts(vec![
                (ErrorCode::None.into(), 2),
                (ErrorCode::OffsetOutOfRange.into(), 1),
            ])),
            ErrorCounts::of(&body)
        );
    }

    #[test]
    fn fetch_without_a_top_level_code_counts_it_as_none() {
        // Below v7 the response has no top-level code.
        let body = Body::FetchResponse(FetchResponse::default().error_code(None).responses(Some(
            vec![FetchableTopicResponse::default().partitions(Some(
                    vec![fetch_partition(ErrorCode::NotLeaderOrFollower)],
                ))],
        )));

        assert_eq!(
            Some(ErrorCounts(vec![
                (ErrorCode::None.into(), 1),
                (ErrorCode::NotLeaderOrFollower.into(), 1),
            ])),
            ErrorCounts::of(&body)
        );
    }

    #[test]
    fn another_api_has_no_counts() {
        let body = Body::MetadataResponse(MetadataResponse::default());

        assert_eq!(None, ErrorCounts::of(&body));
    }

    #[test]
    fn label_is_the_error_code_name() {
        assert_eq!(
            "KafkaStorageError",
            label(ErrorCode::KafkaStorageError.into())
        );
        assert_eq!("None", label(ErrorCode::None.into()));
    }

    #[test]
    fn label_of_an_unknown_code_is_its_number() {
        // No Kafka error code has this value.
        assert_eq!("-32000", label(-32000));
    }
}
