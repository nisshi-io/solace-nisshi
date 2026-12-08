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

use nisshi_sans_io::ErrorCode;
use nisshi_storage::{
    ChannelRequest, OffsetCommitRequest, Request, RequestChannelService, Response, Result,
    Storage as _, Topition, bounded_channel,
};

use super::super::Engine;

const GENERATION_ID: i32 = 7;

/// The engine passes the generation to the delegate behind its channel, rather than sending a
/// plain offset commit through the default, which would drop the generation.
#[tokio::test]
async fn engine_forwards_offset_commit_in_generation() -> Result<()> {
    let (sender, mut receiver) = bounded_channel(1);
    let engine = Engine {
        inner: RequestChannelService::new(sender),
    };

    let delegate = tokio::spawn(async move {
        let ChannelRequest {
            request, response, ..
        } = receiver.recv().await.expect("an offset commit");

        let generation_id = match request {
            Request::OffsetCommitInGeneration { generation_id, .. } => Some(generation_id),
            _ => None,
        };

        _ = response.send(Ok(Response::OffsetCommit(Ok(vec![]))));
        generation_id
    });

    let offsets = [(
        Topition::new("t", 0),
        OffsetCommitRequest::default().offset(42),
    )];

    assert_eq!(
        Vec::<(Topition, ErrorCode)>::new(),
        engine
            .offset_commit_in_generation("group", GENERATION_ID, None, &offsets)
            .await?
    );
    assert_eq!(Some(GENERATION_ID), delegate.await?);

    Ok(())
}
