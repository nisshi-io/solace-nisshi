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

//! The coordinator requests and answers that a replay reads from a recording.
//!
//! The recording writes each body as JSON, leaves out a field that holds its default value, and
//! writes each byte field of a JoinGroup or SyncGroup body as `{"len":N,"hex":HEX}`. The sans-io
//! types need every field, so the replay reads the fields it uses by hand.

use anyhow::{Context as _, Result, anyhow, bail};
use bytes::Bytes;
use nisshi_sans_io::{
    ApiKey as _, Body, ErrorCode, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest,
    JoinGroupResponse, LeaveGroupRequest, LeaveGroupResponse, OffsetCommitRequest,
    SyncGroupRequest, SyncGroupResponse, join_group_request::JoinGroupRequestProtocol,
    leave_group_request::MemberIdentity, sync_group_request::SyncGroupRequestAssignment,
};
use serde_json::Value;

/// A coordinator request that changes or checks the group, with owned fields.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Request {
    Join(Join),
    Sync(Sync),
    Heartbeat(Heartbeat),
    Leave(Leave),
    Commit(Commit),
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Join {
    pub(crate) api_version: i16,
    pub(crate) client_id: Option<String>,
    pub(crate) group_id: String,
    pub(crate) session_timeout_ms: i32,
    /// The rebalance timeout that the coordinator applies: the session timeout for version 0,
    /// which has no rebalance timeout.
    pub(crate) rebalance_timeout_ms: i32,
    pub(crate) member_id: String,
    pub(crate) group_instance_id: Option<String>,
    pub(crate) protocol_type: String,
    pub(crate) protocols: Vec<JoinGroupRequestProtocol>,
    pub(crate) reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Sync {
    pub(crate) api_version: i16,
    pub(crate) group_id: String,
    pub(crate) generation_id: i32,
    pub(crate) member_id: String,
    pub(crate) group_instance_id: Option<String>,
    pub(crate) protocol_type: Option<String>,
    pub(crate) protocol_name: Option<String>,
    pub(crate) assignments: Vec<SyncGroupRequestAssignment>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Heartbeat {
    pub(crate) group_id: String,
    pub(crate) generation_id: i32,
    pub(crate) member_id: String,
    pub(crate) group_instance_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Leave {
    pub(crate) group_id: String,
    pub(crate) member_id: Option<String>,
    pub(crate) members: Option<Vec<MemberIdentity>>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Commit {
    pub(crate) group_id: String,
    pub(crate) generation_id_or_member_epoch: Option<i32>,
    pub(crate) member_id: Option<String>,
    pub(crate) group_instance_id: Option<String>,
}

impl Request {
    /// Reads the request of `api_key` from its recorded `body`, or returns `None` for an API
    /// that does not touch the group state machine.
    pub(crate) fn decode(
        api_key: i16,
        api_version: i16,
        client_id: Option<&str>,
        body: &Value,
    ) -> Result<Option<Self>> {
        let fields = Fields::of(body);
        let request = match api_key {
            JoinGroupRequest::KEY => {
                let session_timeout_ms = fields.i32("session_timeout_ms")?;
                Self::Join(Join {
                    api_version,
                    client_id: client_id.map(str::to_owned),
                    group_id: fields.string("group_id")?,
                    session_timeout_ms,
                    rebalance_timeout_ms: fields
                        .optional_i32("rebalance_timeout_ms")?
                        .unwrap_or(session_timeout_ms),
                    member_id: fields.string("member_id")?,
                    group_instance_id: fields.optional_string("group_instance_id")?,
                    protocol_type: fields.string("protocol_type")?,
                    protocols: fields
                        .list("protocols")
                        .iter()
                        .map(|protocol| {
                            let protocol = Fields(protocol);
                            Ok(JoinGroupRequestProtocol::default()
                                .name(protocol.string("name")?)
                                .metadata(protocol.bytes("metadata")?))
                        })
                        .collect::<Result<_>>()?,
                    reason: fields.optional_string("reason")?,
                })
            }
            SyncGroupRequest::KEY => Self::Sync(Sync {
                api_version,
                group_id: fields.string("group_id")?,
                generation_id: fields.i32("generation_id")?,
                member_id: fields.string("member_id")?,
                group_instance_id: fields.optional_string("group_instance_id")?,
                protocol_type: fields.optional_string("protocol_type")?,
                protocol_name: fields.optional_string("protocol_name")?,
                assignments: fields
                    .list("assignments")
                    .iter()
                    .map(|assignment| {
                        let assignment = Fields(assignment);
                        Ok(SyncGroupRequestAssignment::default()
                            .member_id(assignment.string("member_id")?)
                            .assignment(assignment.bytes("assignment")?))
                    })
                    .collect::<Result<_>>()?,
            }),
            HeartbeatRequest::KEY => Self::Heartbeat(Heartbeat {
                group_id: fields.string("group_id")?,
                generation_id: fields.i32("generation_id")?,
                member_id: fields.string("member_id")?,
                group_instance_id: fields.optional_string("group_instance_id")?,
            }),
            LeaveGroupRequest::KEY => Self::Leave(Leave {
                group_id: fields.string("group_id")?,
                member_id: fields.optional_string("member_id")?,
                members: fields
                    .optional_list("members")
                    .map(|members| {
                        members
                            .iter()
                            .map(|member| {
                                let member = Fields(member);
                                Ok(MemberIdentity::default()
                                    .member_id(member.string("member_id")?)
                                    .group_instance_id(member.optional_string("group_instance_id")?)
                                    .reason(member.optional_string("reason")?))
                            })
                            .collect::<Result<_>>()
                    })
                    .transpose()?,
            }),
            OffsetCommitRequest::KEY => Self::Commit(Commit {
                group_id: fields.string("group_id")?,
                generation_id_or_member_epoch: fields
                    .optional_i32("generation_id_or_member_epoch")?,
                member_id: fields.optional_string("member_id")?,
                group_instance_id: fields.optional_string("group_instance_id")?,
            }),
            _ => return Ok(None),
        };
        Ok(Some(request))
    }

    pub(crate) fn group_id(&self) -> &str {
        match self {
            Self::Join(join) => &join.group_id,
            Self::Sync(sync) => &sync.group_id,
            Self::Heartbeat(heartbeat) => &heartbeat.group_id,
            Self::Leave(leave) => &leave.group_id,
            Self::Commit(commit) => &commit.group_id,
        }
    }

    /// Returns the name of the request's API.
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Self::Join(_) => "JoinGroup",
            Self::Sync(_) => "SyncGroup",
            Self::Heartbeat(_) => "Heartbeat",
            Self::Leave(_) => "LeaveGroup",
            Self::Commit(_) => "OffsetCommit",
        }
    }

    /// Returns a held JoinGroup with the member id that the coordinator gave it, which
    /// `Controller` sends when it runs the request again. Any other request is returned as it is.
    pub(crate) fn rejoining_as(mut self, member_id: &str) -> Self {
        if let Self::Join(join) = &mut self {
            member_id.clone_into(&mut join.member_id);
        }
        self
    }

    /// Returns the request with each member id that `rename` knows replaced by its new id.
    pub(crate) fn renamed(mut self, rename: impl Fn(&str) -> String) -> Self {
        match &mut self {
            Self::Join(join) => join.member_id = rename(&join.member_id),
            Self::Sync(sync) => {
                sync.member_id = rename(&sync.member_id);
                for assignment in &mut sync.assignments {
                    assignment.member_id = rename(&assignment.member_id);
                }
            }
            Self::Heartbeat(heartbeat) => heartbeat.member_id = rename(&heartbeat.member_id),
            Self::Leave(leave) => {
                leave.member_id = leave.member_id.as_deref().map(&rename);
                for member in leave.members.iter_mut().flatten() {
                    member.member_id = rename(&member.member_id);
                }
            }
            Self::Commit(commit) => commit.member_id = commit.member_id.as_deref().map(&rename),
        }
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct JoinMember {
    pub(crate) member_id: String,
    group_instance_id: Option<String>,
    metadata: Bytes,
}

/// What a client learned from a coordinator answer, in a form that a recorded answer and a
/// replayed one share.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Answer {
    Join {
        error_code: ErrorCode,
        generation_id: i32,
        protocol_type: Option<String>,
        protocol_name: Option<String>,
        skip_assignment: bool,
        leader: String,
        member_id: String,
        members: Vec<JoinMember>,
    },
    Sync {
        error_code: ErrorCode,
        protocol_type: Option<String>,
        protocol_name: Option<String>,
        assignment: Bytes,
    },
    /// A Heartbeat, a LeaveGroup or an OffsetCommit, whose error codes are all that a client
    /// acts on. A LeaveGroup answers each member that it names.
    Codes(Vec<ErrorCode>),
}

impl Answer {
    /// Reads the answer to a request of `api_key` from its recorded `body`.
    pub(crate) fn decode(api_key: i16, body: &Value) -> Result<Self> {
        let fields = Fields::of(body);
        Ok(match api_key {
            JoinGroupRequest::KEY => Self::Join {
                error_code: fields.error_code()?,
                generation_id: fields.i32("generation_id")?,
                protocol_type: fields.optional_string("protocol_type")?,
                protocol_name: fields.optional_string("protocol_name")?,
                skip_assignment: fields
                    .get("skip_assignment")
                    .map(|flag| serde_json::from_value(flag.clone()))
                    .transpose()?
                    .unwrap_or_default(),
                leader: fields.string("leader")?,
                member_id: fields.string("member_id")?,
                members: fields
                    .list("members")
                    .iter()
                    .map(|member| {
                        let member = Fields(member);
                        Ok(JoinMember {
                            member_id: member.string("member_id")?,
                            group_instance_id: member.optional_string("group_instance_id")?,
                            metadata: member.bytes("metadata")?,
                        })
                    })
                    .collect::<Result<_>>()?,
            },
            SyncGroupRequest::KEY => Self::Sync {
                error_code: fields.error_code()?,
                protocol_type: fields.optional_string("protocol_type")?,
                protocol_name: fields.optional_string("protocol_name")?,
                assignment: fields.bytes("assignment")?,
            },
            HeartbeatRequest::KEY => Self::Codes(vec![fields.error_code()?]),
            LeaveGroupRequest::KEY => Self::Codes(
                std::iter::once(fields.error_code())
                    .chain(
                        fields
                            .list("members")
                            .iter()
                            .map(|member| Fields(member).error_code()),
                    )
                    .collect::<Result<_>>()?,
            ),
            OffsetCommitRequest::KEY => Self::Codes(vec![
                fields
                    .list("topics")
                    .iter()
                    .flat_map(|topic| Fields(topic).list("partitions"))
                    .map(|partition| Fields(partition).error_code())
                    .next()
                    .transpose()?
                    .unwrap_or(ErrorCode::None),
            ]),
            _ => bail!("API {api_key} has no answer that the replay reads"),
        })
    }

    /// Returns the answer of a replayed JoinGroup.
    pub(crate) fn join(body: Body) -> Result<Self> {
        let answer = JoinGroupResponse::try_from(body)?;
        Ok(Self::Join {
            error_code: ErrorCode::try_from(answer.error_code)?,
            generation_id: answer.generation_id,
            protocol_type: answer.protocol_type,
            protocol_name: answer.protocol_name,
            skip_assignment: answer.skip_assignment.unwrap_or_default(),
            leader: answer.leader,
            member_id: answer.member_id,
            members: answer
                .members
                .unwrap_or_default()
                .into_iter()
                .map(|member| JoinMember {
                    member_id: member.member_id,
                    group_instance_id: member.group_instance_id,
                    metadata: member.metadata,
                })
                .collect(),
        })
    }

    /// Returns the answer of a replayed SyncGroup.
    pub(crate) fn sync(body: Body) -> Result<Self> {
        let answer = SyncGroupResponse::try_from(body)?;
        Ok(Self::Sync {
            error_code: ErrorCode::try_from(answer.error_code)?,
            protocol_type: answer.protocol_type,
            protocol_name: answer.protocol_name,
            assignment: answer.assignment,
        })
    }

    /// Keeps the fields the wire version carries. The coordinator fills in fields for newer
    /// versions too, while the proxy sees only the encoded reply.
    pub(crate) fn for_version(mut self, version: i16) -> Self {
        match &mut self {
            Self::Join {
                protocol_type,
                skip_assignment,
                members,
                ..
            } => {
                if version < 9 {
                    *skip_assignment = false;
                }
                if version < 7 {
                    *protocol_type = None;
                }
                if version < 5 {
                    for member in members {
                        member.group_instance_id = None;
                    }
                }
            }
            Self::Sync {
                protocol_type,
                protocol_name,
                ..
            } if version < 5 => {
                *protocol_type = None;
                *protocol_name = None;
            }
            _ => {}
        }
        self
    }

    /// Returns the answer of a replayed Heartbeat.
    pub(crate) fn heartbeat(body: Body) -> Result<Self> {
        let answer = HeartbeatResponse::try_from(body)?;
        Ok(Self::Codes(vec![ErrorCode::try_from(answer.error_code)?]))
    }

    /// Returns the answer of a replayed LeaveGroup.
    pub(crate) fn leave(body: Body) -> Result<Self> {
        let answer = LeaveGroupResponse::try_from(body)?;
        std::iter::once(answer.error_code)
            .chain(
                answer
                    .members
                    .unwrap_or_default()
                    .into_iter()
                    .map(|member| member.error_code),
            )
            .map(|code| ErrorCode::try_from(code).map_err(Into::into))
            .collect::<Result<_>>()
            .map(Self::Codes)
    }

    /// Returns the error code of the answer: the first one, for an answer with several.
    pub(crate) fn error_code(&self) -> ErrorCode {
        match self {
            Self::Join { error_code, .. } | Self::Sync { error_code, .. } => *error_code,
            Self::Codes(codes) => codes.first().copied().unwrap_or(ErrorCode::None),
        }
    }
}

/// The fields of a recorded message, or of a recorded element of one of its lists.
#[derive(Clone, Copy)]
struct Fields<'a>(&'a Value);

impl<'a> Fields<'a> {
    /// Returns the fields of a recorded body, which names its message type around them.
    fn of(body: &'a Value) -> Self {
        Self(
            body.as_object()
                .and_then(|message| message.values().next())
                .unwrap_or(body),
        )
    }

    fn get(self, name: &str) -> Option<&'a Value> {
        self.0.get(name).filter(|value| !value.is_null())
    }

    fn optional_i32(self, name: &str) -> Result<Option<i32>> {
        self.get(name)
            .map(|value| {
                value
                    .as_i64()
                    .ok_or_else(|| anyhow!("{name} is not a number: {value}"))
                    .and_then(|number| i32::try_from(number).map_err(Into::into))
            })
            .transpose()
    }

    fn i32(self, name: &str) -> Result<i32> {
        self.optional_i32(name).map(Option::unwrap_or_default)
    }

    fn optional_string(self, name: &str) -> Result<Option<String>> {
        self.get(name)
            .map(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| anyhow!("{name} is not a string: {value}"))
            })
            .transpose()
    }

    fn string(self, name: &str) -> Result<String> {
        self.optional_string(name).map(Option::unwrap_or_default)
    }

    fn optional_list(self, name: &str) -> Option<&'a [Value]> {
        self.get(name).and_then(Value::as_array).map(Vec::as_slice)
    }

    fn list(self, name: &str) -> &'a [Value] {
        self.optional_list(name).unwrap_or_default()
    }

    fn error_code(self) -> Result<ErrorCode> {
        self.i32("error_code")
            .and_then(|code| i16::try_from(code).map_err(Into::into))
            .and_then(|code| ErrorCode::try_from(code).map_err(Into::into))
    }

    /// Returns a byte field that the recording wrote whole, as `{"len":N,"hex":HEX}`.
    fn bytes(self, name: &str) -> Result<Bytes> {
        let Some(field) = self.get(name) else {
            return Ok(Bytes::new());
        };
        let hex = field
            .get("hex")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("{name} holds no hexadecimal bytes: {field}"))?;
        decode_hex(hex).with_context(|| format!("{name}: {field}"))
    }
}

/// Returns the bytes that `hex` spells, two digits to a byte.
fn decode_hex(hex: &str) -> Result<Bytes> {
    if !hex.len().is_multiple_of(2) {
        bail!("an odd number of hexadecimal digits");
    }
    (0..hex.len())
        .step_by(2)
        .map(|at| {
            hex.get(at..at + 2)
                .ok_or_else(|| anyhow!("not hexadecimal"))
                .and_then(|digits| u8::from_str_radix(digits, 16).map_err(Into::into))
        })
        .collect::<Result<Vec<_>>>()
        .map(Bytes::from)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn hex_decodes_to_its_bytes() -> Result<()> {
        assert_eq!(
            Bytes::from_static(&[0x00, 0x1f, 0xab]),
            decode_hex("001fAB")?
        );
        assert!(decode_hex("abc").is_err());
        assert!(decode_hex("zz").is_err());
        Ok(())
    }

    #[test]
    fn join_without_a_rebalance_timeout_takes_its_session_timeout() -> Result<()> {
        let body = json!({"JoinGroupRequest": {
            "group_id": "g",
            "session_timeout_ms": 6000,
            "protocol_type": "consumer",
            "protocols": [{"name": "range", "metadata": {"len": 2, "hex": "0102"}}]
        }});
        let Some(Request::Join(join)) =
            Request::decode(JoinGroupRequest::KEY, 0, Some("m1"), &body)?
        else {
            bail!("not a join");
        };
        assert_eq!(6000, join.rebalance_timeout_ms);
        assert_eq!("", join.member_id);
        assert_eq!(Bytes::from_static(&[1, 2]), join.protocols[0].metadata);
        Ok(())
    }

    /// Lines of a real recording of `static-restart.txt`, shortened to one protocol.
    #[test]
    fn recorded_bodies_decode() -> Result<()> {
        let join: Value = serde_json::from_str(
            r#"{"JoinGroupRequest":{"group_id":"g-z","session_timeout_ms":30000,"rebalance_timeout_ms":300000,"member_id":"","group_instance_id":"s1-z","protocol_type":"consumer","protocols":[{"name":"range","metadata":{"len":3,"hex":"000300"},"tag_buffer":[[0]]}],"reason":"","tag_buffer":[[0]]}}"#,
        )?;
        let joined: Value = serde_json::from_str(
            r#"{"JoinGroupResponse":{"throttle_time_ms":0,"error_code":0,"generation_id":1,"protocol_type":"consumer","protocol_name":"range","leader":"s1-z-1","skip_assignment":false,"member_id":"s1-z-1","members":[{"member_id":"s1-z-1","group_instance_id":"s1-z","metadata":{"len":3,"hex":"000300"},"tag_buffer":[[0]]}],"tag_buffer":[[0]]}}"#,
        )?;
        let commit: Value = serde_json::from_str(
            r#"{"OffsetCommitRequest":{"group_id":"g-z","generation_id_or_member_epoch":2,"member_id":"m2-1","group_instance_id":null,"retention_time_ms":null,"topics":[],"tag_buffer":[[0]]}}"#,
        )?;
        let committed: Value = serde_json::from_str(
            r#"{"OffsetCommitResponse":{"throttle_time_ms":0,"topics":[{"name":"t-z","partitions":[{"partition_index":1,"error_code":0,"tag_buffer":[[0]]}],"tag_buffer":[[0]]}],"tag_buffer":[[0]]}}"#,
        )?;
        let left: Value = serde_json::from_str(
            r#"{"LeaveGroupResponse":{"throttle_time_ms":0,"error_code":0,"members":[{"member_id":"m2-1","group_instance_id":null,"error_code":25,"tag_buffer":[[0]]}],"tag_buffer":[[0]]}}"#,
        )?;

        let Some(Request::Join(join)) =
            Request::decode(JoinGroupRequest::KEY, 9, Some("m1"), &join)?
        else {
            bail!("not a join");
        };
        assert_eq!(
            (Some("s1-z"), 300_000, Bytes::from_static(&[0, 3, 0])),
            (
                join.group_instance_id.as_deref(),
                join.rebalance_timeout_ms,
                join.protocols[0].metadata.clone()
            )
        );
        assert_eq!(
            Answer::Join {
                error_code: ErrorCode::None,
                generation_id: 1,
                protocol_type: Some("consumer".to_owned()),
                protocol_name: Some("range".to_owned()),
                skip_assignment: false,
                leader: "s1-z-1".to_owned(),
                member_id: "s1-z-1".to_owned(),
                members: vec![JoinMember {
                    member_id: "s1-z-1".to_owned(),
                    group_instance_id: Some("s1-z".to_owned()),
                    metadata: Bytes::from_static(&[0, 3, 0]),
                }],
            },
            Answer::decode(JoinGroupRequest::KEY, &joined)?
        );
        assert_eq!(
            Some(Request::Commit(Commit {
                group_id: "g-z".to_owned(),
                generation_id_or_member_epoch: Some(2),
                member_id: Some("m2-1".to_owned()),
                group_instance_id: None,
            })),
            Request::decode(OffsetCommitRequest::KEY, 9, Some("m2"), &commit)?
        );
        assert_eq!(
            Answer::Codes(vec![ErrorCode::None]),
            Answer::decode(OffsetCommitRequest::KEY, &committed)?
        );
        assert_eq!(
            Answer::Codes(vec![ErrorCode::None, ErrorCode::UnknownMemberId]),
            Answer::decode(LeaveGroupRequest::KEY, &left)?
        );
        Ok(())
    }

    #[test]
    fn join_compares_skip_assignment_only_when_the_client_can_see_it() -> Result<()> {
        let recorded = Answer::decode(
            JoinGroupRequest::KEY,
            &json!({
                "JoinGroupResponse": {"skip_assignment": true, "protocol_type": "consumer"}
            }),
        )?;
        let replayed = Answer::join(
            JoinGroupResponse::default()
                .protocol_type(Some("consumer".to_owned()))
                .skip_assignment(Some(false))
                .generation_id(0)
                .protocol_name(None)
                .into(),
        )?;
        assert_ne!(
            recorded.clone().for_version(9),
            replayed.clone().for_version(9)
        );
        assert_eq!(
            recorded.clone().for_version(8),
            replayed.clone().for_version(8)
        );
        assert_eq!(recorded.for_version(6), replayed.for_version(6));
        Ok(())
    }

    #[test]
    fn sync_compares_the_protocol_starting_at_version_five() -> Result<()> {
        let recorded = Answer::decode(
            SyncGroupRequest::KEY,
            &json!({
                "SyncGroupResponse": {"protocol_type": "consumer", "protocol_name": "range"}
            }),
        )?;
        let replayed = Answer::sync(
            SyncGroupResponse::default()
                .protocol_type(Some("consumer".to_owned()))
                .protocol_name(Some("cooperative-sticky".to_owned()))
                .into(),
        )?;
        assert_ne!(
            recorded.clone().for_version(5),
            replayed.clone().for_version(5)
        );
        assert_eq!(recorded.for_version(4), replayed.for_version(4));
        Ok(())
    }

    #[test]
    fn a_field_left_out_holds_its_default() -> Result<()> {
        let body = json!({"HeartbeatResponse": {"throttle_time_ms": 0}});
        assert_eq!(
            Answer::Codes(vec![ErrorCode::None]),
            Answer::decode(HeartbeatRequest::KEY, &body)?
        );
        Ok(())
    }
}
