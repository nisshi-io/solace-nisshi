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

//! Sends ListOffsets requests through the broker's ListOffsets route, encoded on the wire at a
//! chosen version, as a client sends them.

use bytes::Bytes;
use nisshi_broker::{Error, Result, service::storage};
use nisshi_sans_io::{
    ApiKey as _, BytesInput, ErrorCode, Frame, Header, IsolationLevel, ListOffsetsRequest,
    ListOffsetsResponse,
    list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic},
};
use nisshi_service::{BytesFrameLayer, FrameRouteService};
use nisshi_storage::Storage;
use rama::{Layer as _, Service as _, extensions::Extensions};

/// The answer for one partition of a ListOffsets request.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Answer {
    pub(crate) error_code: ErrorCode,
    pub(crate) timestamp: i64,
    pub(crate) offset: i64,
    pub(crate) leader_epoch: i32,
}

impl Answer {
    /// The answer of a lookup that matched the record at `offset` with `timestamp`.
    pub(crate) fn found(offset: i64, timestamp: i64) -> Self {
        Self {
            error_code: ErrorCode::None,
            timestamp,
            offset,
            leader_epoch: 0,
        }
    }

    /// The answer of a lookup that matched no record.
    pub(crate) fn not_found() -> Self {
        Self {
            leader_epoch: -1,
            ..Self::error(ErrorCode::None)
        }
    }

    /// The answer of a partition that failed with `error_code`.
    pub(crate) fn error(error_code: ErrorCode) -> Self {
        Self {
            error_code,
            timestamp: -1,
            offset: -1,
            leader_epoch: 0,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Lookup {
    pub(crate) partition: i32,
    pub(crate) timestamp: i64,
}

impl From<(i32, i64)> for Lookup {
    fn from((partition, timestamp): (i32, i64)) -> Self {
        Self {
            partition,
            timestamp,
        }
    }
}

/// Sends one ListOffsets request at `api_version` through the ListOffsets route on `storage`, for
/// each partition of `topic` and timestamp in `lookups`, and returns the answer of each, in the
/// order of `lookups`.
pub(crate) async fn list_offsets<G>(
    storage: G,
    api_version: i16,
    isolation_level: IsolationLevel,
    topic: &str,
    lookups: &[impl Copy + Into<Lookup>],
) -> Result<Vec<Answer>>
where
    G: Storage + Clone,
{
    let route = storage::list_offsets(FrameRouteService::<Error>::builder(), storage)?
        .build()
        .map_err(Error::from)?;

    let request = Frame::request(
        Header::Request {
            api_key: ListOffsetsRequest::KEY,
            api_version,
            correlation_id: 1,
            client_id: Some("list-offsets".into()),
        },
        ListOffsetsRequest::default()
            .replica_id(-1)
            .isolation_level(Some(isolation_level.into()))
            .topics(Some(vec![
                ListOffsetsTopic::default()
                    .name(topic.into())
                    .partitions(Some(
                        lookups
                            .iter()
                            .copied()
                            .map(|lookup| {
                                let lookup: Lookup = lookup.into();
                                ListOffsetsPartition::default()
                                    .partition_index(lookup.partition)
                                    .current_leader_epoch(Some(-1))
                                    .max_num_offsets(Some(1))
                                    .timestamp(lookup.timestamp)
                            })
                            .collect(),
                    )),
            ]))
            .into(),
    )?;

    let response: Bytes = BytesFrameLayer::default()
        .into_layer(route)
        .serve(BytesInput {
            bytes: request,
            extensions: Extensions::default(),
        })
        .await?;

    let response = ListOffsetsResponse::try_from(
        Frame::response_from_bytes(response, ListOffsetsRequest::KEY, api_version)?.body,
    )?;

    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len(), "{topics:?}");
    assert_eq!(topic, topics[0].name);

    let partitions = topics[0].partitions.clone().unwrap_or_default();

    lookups
        .iter()
        .copied()
        .map(|lookup| {
            let Lookup { partition, .. } = lookup.into();
            let answered = partitions
                .iter()
                .find(|answered| answered.partition_index == partition)
                .ok_or_else(|| Error::Message(format!("partition {partition} is unanswered")))?;

            Ok(Answer {
                error_code: ErrorCode::try_from(answered.error_code)?,
                timestamp: answered.timestamp.unwrap_or(-1),
                offset: answered.offset.unwrap_or(-1),
                leader_epoch: answered.leader_epoch.unwrap_or(-1),
            })
        })
        .collect()
}
