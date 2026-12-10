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

use std::sync::{Arc, Mutex};

use nisshi_sans_io::ErrorCode;
use rama::{Layer as _, Service as _};
use tokio_util::sync::CancellationToken;

use crate::{
    ByteLimit, ChannelRequestLayer, LatencyIntroducingStorage, OffsetCommitRequest,
    ProduceRequestBatcher, RequestChannelService, RequestStorageService, Result, SemaphoreProxy,
    Storage, Topition, bounded_channel, storage_double::storage_double,
};

const GROUP: &str = "group";
const GENERATION_ID: i32 = 7;

/// An engine that records the generation of each `offset_commit_in_generation`, and commits
/// every partition. Its `offset_commit` is the double's `unimplemented!()`, so a wrapper that
/// leaves `offset_commit_in_generation` on the default panics there.
#[derive(Clone, Debug, Default)]
struct RecordsGeneration {
    generations: Arc<Mutex<Vec<i32>>>,
}

impl RecordsGeneration {
    fn generations(&self) -> Vec<i32> {
        self.generations.lock().expect("generations").clone()
    }
}

storage_double!(RecordsGeneration {
    async fn fetch(
        &self,
        _topition: &Topition,
        _offset: i64,
        _min_bytes: u32,
        _limit: ByteLimit,
        _isolation_level: IsolationLevel,
        _fetched_sender: FetchedSender,
    ) -> Result<ReadEnd> {
        unimplemented!()
    }

    async fn offset_stage(&self, _topition: &Topition) -> Result<OffsetStage> {
        unimplemented!()
    }

    async fn metadata(&self, _topics: Option<&[TopicId]>) -> Result<MetadataResponse> {
        unimplemented!()
    }

    async fn aborted_transactions(
        &self,
        _topition: &Topition,
        _offset: i64,
        _last_stable_offset: i64,
    ) -> Result<Vec<AbortedTransaction>> {
        unimplemented!()
    }

    async fn offset_commit_in_generation(
        &self,
        _group_id: &str,
        generation_id: i32,
        _retention_time_ms: Option<Duration>,
        offsets: &[(Topition, OffsetCommitRequest)],
    ) -> Result<Vec<(Topition, ErrorCode)>> {
        self.generations.lock()?.push(generation_id);

        Ok(offsets
            .iter()
            .map(|(topition, _)| (topition.clone(), ErrorCode::None))
            .collect())
    }
});

fn offsets() -> Vec<(Topition, OffsetCommitRequest)> {
    vec![(
        Topition::new("t", 0),
        OffsetCommitRequest::default().offset(42),
    )]
}

/// Commits through `storage` in `GENERATION_ID`, and returns what the commit answered.
async fn commit_in_generation(storage: &impl Storage) -> Result<Vec<(Topition, ErrorCode)>> {
    storage
        .offset_commit_in_generation(GROUP, GENERATION_ID, None, &offsets())
        .await
}

/// Each storage that holds another passes the generation to the one it holds, rather than
/// calling its own `offset_commit` through the default, which would drop the generation.
#[tokio::test(start_paused = true)]
async fn wrappers_forward_offset_commit_in_generation() -> Result<()> {
    let committed = vec![(Topition::new("t", 0), ErrorCode::None)];

    let engine = RecordsGeneration::default();
    assert_eq!(
        committed,
        commit_in_generation(&Arc::new(engine.clone())).await?
    );
    assert_eq!(
        committed,
        commit_in_generation(&Box::new(engine.clone())).await?
    );

    let boxed: Box<dyn Storage> = Box::new(engine.clone());
    assert_eq!(committed, commit_in_generation(&boxed).await?);

    // The shape that the dynostore factory builds.
    let dynamic: Arc<dyn Storage> = Arc::new(Box::new(engine.clone()));
    assert_eq!(committed, commit_in_generation(&dynamic).await?);

    // Its latency is a sleep, which the paused clock skips.
    assert_eq!(
        committed,
        commit_in_generation(&LatencyIntroducingStorage::new(engine.clone())).await?
    );
    assert_eq!(
        committed,
        commit_in_generation(&ProduceRequestBatcher::new(engine.clone())).await?
    );
    assert_eq!(
        committed,
        commit_in_generation(&SemaphoreProxy::new(engine.clone())).await?
    );

    assert_eq!(vec![GENERATION_ID; 7], engine.generations());

    Ok(())
}

/// A commit through the channel reaches the engine behind it with its generation, and the
/// engine's answer comes back.
#[tokio::test]
async fn the_channel_carries_the_generation_to_the_engine() -> Result<()> {
    let engine = RecordsGeneration::default();

    let (sender, receiver) = bounded_channel(1);
    let cancellation = CancellationToken::new();

    let server = tokio::spawn({
        let cancellation = cancellation.clone();
        let engine = engine.clone();

        async move {
            ChannelRequestLayer::new(cancellation)
                .into_layer(RequestStorageService::new(engine))
                .serve(receiver)
                .await
        }
    });

    let client = RequestChannelService::new(sender);

    assert_eq!(
        vec![(Topition::new("t", 0), ErrorCode::None)],
        commit_in_generation(&client).await?
    );
    assert_eq!(vec![GENERATION_ID], engine.generations());

    cancellation.cancel();
    let _ = server.await;

    Ok(())
}
