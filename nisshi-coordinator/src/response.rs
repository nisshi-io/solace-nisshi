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

use bytes::Bytes;
use nisshi_sans_io::{
    Body, ErrorCode,
    heartbeat_response::HeartbeatResponse,
    join_group_response::JoinGroupResponse,
    offset_commit_response::{
        OffsetCommitResponse, OffsetCommitResponsePartition, OffsetCommitResponseTopic,
    },
    sync_group_response::SyncGroupResponse,
};
use tracing::debug;

use super::request::OffsetCommit;

/// Returns a `JoinGroup` response that reports `error_code` to `member_id`.
pub fn join_error_response(member_id: &str, error_code: ErrorCode) -> Body {
    debug!(join_outcome = ?error_code);

    JoinGroupResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(error_code.into())
        .generation_id(-1)
        .protocol_type(None)
        // ProtocolName is non-nullable before version 7, so encoding None
        // fails with `MandatoryFieldUnset`.
        .protocol_name(Some("".into()))
        .leader("".into())
        .skip_assignment(Some(false))
        .member_id(member_id.to_owned())
        .members(Some([].into()))
        .into()
}

/// Returns a `SyncGroup` response that reports `error_code`.
pub fn sync_error_response(error_code: ErrorCode) -> Body {
    debug!(sync_outcome = ?error_code);

    SyncGroupResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(error_code.into())
        .protocol_type(None)
        .protocol_name(None)
        .assignment(Bytes::from_static(b""))
        .into()
}

pub fn heartbeat_response(error_code: ErrorCode) -> Body {
    debug!(heartbeat_outcome = ?error_code);

    HeartbeatResponse::default()
        .throttle_time_ms(Some(0))
        .error_code(error_code.into())
        .into()
}

pub fn offset_commit_response(detail: &OffsetCommit<'_>, error_code: ErrorCode) -> Body {
    OffsetCommitResponse::default()
        .throttle_time_ms(Some(0))
        .topics(detail.topics.map(|topics| {
            topics
                .iter()
                .map(|topic| {
                    OffsetCommitResponseTopic::default()
                        .name(topic.name.clone())
                        .partitions(topic.partitions.as_ref().map(|partitions| {
                            partitions
                                .iter()
                                .map(|partition| {
                                    OffsetCommitResponsePartition::default()
                                        .partition_index(partition.partition_index)
                                        .error_code(error_code.into())
                                })
                                .collect()
                        }))
                })
                .collect()
        }))
        .into()
}
