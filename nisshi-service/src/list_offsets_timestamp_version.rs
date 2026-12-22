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

use std::fmt;

use nisshi_sans_io::{Body, FrameInput, ListOffset, ListOffsetsRequest};
use rama::{Layer, Service};
use tracing::{debug, instrument};

/// A timestamp that no ListOffsets version accepts. The ListOffsets service answers a partition
/// with such a timestamp `UNSUPPORTED_VERSION`.
pub const UNSUPPORTED_LIST_OFFSETS_TIMESTAMP: i64 = i64::MIN;

/// A [`Layer`] for the ListOffsets route that refuses each partition whose timestamp asks for a
/// lookup that the request's version does not have, such as the record with the largest
/// timestamp (`-3`) before version 7.
///
/// Kafka answers such a partition `UNSUPPORTED_VERSION`, and answers the other partitions of the
/// request ([KafkaApis.scala#L1197-L1199]). The ListOffsets service answers every negative
/// timestamp that is not a lookup in the same way, and it does not see the request's version, so
/// the layer replaces each refused timestamp with [`UNSUPPORTED_LIST_OFFSETS_TIMESTAMP`] and
/// passes the request on.
///
/// [KafkaApis.scala#L1197-L1199]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/server/KafkaApis.scala#L1197-L1199
#[derive(Clone, Copy, Debug, Default)]
pub struct ListOffsetsTimestampVersionLayer;

impl<S> Layer<S> for ListOffsetsTimestampVersionLayer {
    type Service = ListOffsetsTimestampVersionService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        ListOffsetsTimestampVersionService { inner }
    }
}

/// A [`Service`] built by [`ListOffsetsTimestampVersionLayer`].
#[derive(Clone)]
pub struct ListOffsetsTimestampVersionService<S> {
    inner: S,
}

impl<S> fmt::Debug for ListOffsetsTimestampVersionService<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct(stringify!(ListOffsetsTimestampVersionService))
            .finish()
    }
}

impl<S> Service<FrameInput> for ListOffsetsTimestampVersionService<S>
where
    S: Service<FrameInput>,
    S::Error: From<nisshi_sans_io::Error>,
{
    type Output = S::Output;
    type Error = S::Error;

    #[instrument(skip_all)]
    async fn serve(&self, mut req: FrameInput) -> Result<Self::Output, Self::Error> {
        if matches!(req.frame.body, Body::ListOffsetsRequest(_)) {
            let api_version = req.frame.api_version()?;

            if let Body::ListOffsetsRequest(ref mut request) = req.frame.body {
                refuse_timestamps_above_version(api_version, request);
            }
        }

        self.inner.serve(req).await
    }
}

/// Replaces each timestamp of `request` that needs a newer version than `api_version` with
/// [`UNSUPPORTED_LIST_OFFSETS_TIMESTAMP`].
///
/// [`ListOffsetsTimestampVersionLayer`] applies it to each request. A test that serves a
/// ListOffsets request to the ListOffsets service without the layer, as a fuzz target does, can
/// call this on the request first.
pub fn refuse_timestamps_above_version(api_version: i16, request: &mut ListOffsetsRequest) {
    for topic in request.topics.iter_mut().flatten() {
        for partition in topic.partitions.iter_mut().flatten() {
            if ListOffset::first_version(partition.timestamp)
                .is_some_and(|first_version| first_version > api_version)
            {
                debug!(
                    api_version,
                    topic = topic.name,
                    partition = partition.partition_index,
                    timestamp = partition.timestamp,
                    "timestamp needs a newer ListOffsets version"
                );

                partition.timestamp = UNSUPPORTED_LIST_OFFSETS_TIMESTAMP;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nisshi_sans_io::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};

    use super::*;

    const RECORD_TIME: i64 = 1_700_000_000_000;

    /// Returns a request with one partition for each of `timestamps`, numbered in order.
    fn request(timestamps: &[i64]) -> ListOffsetsRequest {
        ListOffsetsRequest::default().topics(Some(vec![
            ListOffsetsTopic::default()
                .name("t".into())
                .partitions(Some(
                    (0..)
                        .zip(timestamps)
                        .map(|(partition_index, timestamp)| {
                            ListOffsetsPartition::default()
                                .partition_index(partition_index)
                                .timestamp(*timestamp)
                        })
                        .collect(),
                )),
        ]))
    }

    fn timestamps(request: &ListOffsetsRequest) -> Vec<i64> {
        request
            .topics
            .iter()
            .flatten()
            .flat_map(|topic| topic.partitions.iter().flatten())
            .map(|partition| partition.timestamp)
            .collect()
    }

    const EVERY_LOOKUP: [i64; 6] = [RECORD_TIME, -1, -2, -3, -4, -5];

    #[test]
    fn each_sentinel_is_refused_below_its_version() {
        let refused = UNSUPPORTED_LIST_OFFSETS_TIMESTAMP;

        for (api_version, expected) in [
            (0, [RECORD_TIME, -1, -2, refused, refused, refused]),
            (6, [RECORD_TIME, -1, -2, refused, refused, refused]),
            (7, [RECORD_TIME, -1, -2, -3, refused, refused]),
            (8, [RECORD_TIME, -1, -2, -3, -4, refused]),
            (9, EVERY_LOOKUP),
        ] {
            let mut request = request(&EVERY_LOOKUP);
            refuse_timestamps_above_version(api_version, &mut request);

            assert_eq!(expected.to_vec(), timestamps(&request), "v{api_version}");
        }
    }

    /// A timestamp that no version accepts is the ListOffsets service's to answer, so the layer
    /// passes it on unchanged.
    #[test]
    fn timestamp_that_no_version_accepts_passes_unchanged() {
        let mut request = request(&[-6, -100]);
        refuse_timestamps_above_version(0, &mut request);

        assert_eq!(vec![-6, -100], timestamps(&request));
    }
}
