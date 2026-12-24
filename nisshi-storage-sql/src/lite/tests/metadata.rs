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

use super::*;

async fn queued_pair<T>(
    storage: &Delegate,
    first: impl Future<Output = Result<T>>,
    second: impl Future<Output = Result<T>>,
) -> Result<(T, T)> {
    // Queue both reads before either can take a second connection.
    let held = (storage.connection().await?, storage.connection().await?);
    let reads = async { tokio::try_join!(first, second) };
    tokio::pin!(reads);
    assert!(futures::poll!(&mut reads).is_pending());
    assert_eq!(2, storage.pool.status().waiting);
    drop(held);
    tokio::time::timeout(Duration::from_secs(5), reads)
        .await
        .expect("both reads must finish with two connections")
}

#[tokio::test]
async fn concurrent_keyed_metadata_and_offsets_use_one_connection_per_read() -> Result<()> {
    let (_directory, storage, base, first) = keyed_topic_with_two_connections().await?;
    let second = Topition::new(format!("{}/other", base.topic()), 0);
    let topics = [
        TopicId::Name(first.topic().into()),
        TopicId::Name(second.topic().into()),
    ];
    let (a, b) = queued_pair(
        &storage,
        storage.metadata(Some(&topics[..1])),
        storage.metadata(Some(&topics[1..])),
    )
    .await?;
    for response in [&a, &b] {
        let topic = &response.topics()[0];
        assert_eq!(i16::from(ErrorCode::None), topic.error_code);
        assert_eq!(1, topic.partitions.as_ref().unwrap().len());
        assert!(topic.topic_id.is_some());
    }
    assert_ne!(a.topics()[0].topic_id, b.topics()[0].topic_id);

    let offsets = queued_pair(
        &storage,
        storage.current_offset_stage(&first),
        storage.current_offset_stage(&second),
    )
    .await?;
    let expected = storage.offset_stage(&base).await?;
    assert_eq!((expected, expected), offsets);
    Ok(())
}
