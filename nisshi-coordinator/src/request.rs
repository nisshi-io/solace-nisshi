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
    ErrorCode, join_group_request::JoinGroupRequestProtocol,
    offset_commit_request::OffsetCommitRequestTopic,
    sync_group_request::SyncGroupRequestAssignment,
};

use super::SessionTimeout;

/// A `JoinGroup` request, with the values that the coordinator has resolved.
#[derive(Clone, Copy, Debug)]
pub struct JoinRequest<'a> {
    pub api_version: i16,
    pub client_id: Option<&'a str>,
    /// The client's address, as `DescribeGroups` reports it.
    pub client_host: Option<&'a str>,
    pub group_id: &'a str,
    pub session_timeout: SessionTimeout,
    /// The request's rebalance timeout, or its session timeout for version 0, which has no
    /// rebalance timeout.
    pub rebalance_timeout_ms: i32,
    pub member_id: &'a str,
    pub group_instance_id: Option<&'a str>,
    pub protocol_type: &'a str,
    pub protocols: Option<&'a [JoinGroupRequestProtocol]>,
    pub reason: Option<&'a str>,
}

/// A `SyncGroup` request.
#[derive(Clone, Copy, Debug)]
pub struct SyncRequest<'a> {
    pub group_id: &'a str,
    pub generation_id: i32,
    pub member_id: &'a str,
    pub group_instance_id: Option<&'a str>,
    pub protocol_type: Option<&'a str>,
    pub protocol_name: Option<&'a str>,
    pub assignments: Option<&'a [SyncGroupRequestAssignment]>,
}

#[derive(Debug)]
pub struct OffsetCommit<'a> {
    pub group_id: &'a str,
    pub generation_id_or_member_epoch: Option<i32>,
    pub member_id: Option<&'a str>,
    pub group_instance_id: Option<&'a str>,
    pub retention_time_ms: Option<i64>,
    pub topics: Option<&'a [OffsetCommitRequestTopic]>,
    /// Whether this is the group check of a `TxnOffsetCommit`, which Kafka does not hold to the
    /// group's state: a group that waits for its leader's assignment does not refuse it, and
    /// it is not a contact from the member.
    pub is_transactional: bool,
}

/// The protocol type and name that a group has settled on.
#[derive(Clone, Copy, Debug)]
pub(crate) struct GroupProtocol<'a> {
    pub(crate) protocol_type: &'a str,
    pub(crate) protocol_name: &'a str,
}

impl<'a> JoinRequest<'a> {
    /// Returns the joining protocol: the protocol of this request that the member joins with.
    /// It is the request's protocol named as the group's protocol, or the request's first for a
    /// group without a protocol.
    pub(crate) fn joining_protocol(
        &self,
        group_protocol: Option<GroupProtocol<'_>>,
    ) -> Result<&'a JoinGroupRequestProtocol, ErrorCode> {
        let protocols = self.protocols.ok_or(ErrorCode::InvalidRequest)?;

        match group_protocol {
            Some(group_protocol) => {
                if self.protocol_type != group_protocol.protocol_type {
                    return Err(ErrorCode::InconsistentGroupProtocol);
                }

                protocols
                    .iter()
                    .find(|protocol| protocol.name == group_protocol.protocol_name)
                    .ok_or(ErrorCode::InconsistentGroupProtocol)
            }

            None if self.protocol_type.is_empty() => Err(ErrorCode::InconsistentGroupProtocol),
            None => protocols
                .first()
                .ok_or(ErrorCode::InconsistentGroupProtocol),
        }
    }
}
