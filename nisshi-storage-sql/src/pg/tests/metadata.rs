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

use std::task::Poll;

use super::*;

#[tokio::test]
async fn concurrent_keyed_metadata_uses_one_connection_per_topic() -> Result<()> {
    let Some((storage, base)) = storage_with_empty_topic().await? else {
        return Ok(());
    };
    let keyed = keyed_view(&storage, &base).await?;
    let storage = Postgres::builder(&format!("{}?pool_max_size=2", *CONNECTION))?
        .cluster(storage.cluster.clone())
        .node(storage.node)
        .build();

    let key_a = [TopicId::Name(keyed.topic().to_owned())];
    let key_b = [TopicId::Name(format!("{}/key-b", base.topic()))];

    // Queue both lookups before releasing either connection. Otherwise one lookup
    // can take both connections before the other starts.
    let held = (storage.connection().await?, storage.connection().await?);
    let lookups = async {
        tokio::try_join!(
            storage.metadata(Some(&key_a)),
            storage.metadata(Some(&key_b))
        )
    };
    tokio::pin!(lookups);
    assert_matches!(futures_util::poll!(&mut lookups), Poll::Pending);
    drop(held);

    let (a, b) = timeout(Duration::from_secs(5), lookups)
        .await
        .expect("each metadata lookup must finish with one connection")?;

    for response in [&a, &b] {
        let topic = &response.topics()[0];
        assert_eq!(i16::from(ErrorCode::None), topic.error_code);
        assert_eq!(1, topic.partitions.as_ref().unwrap().len());
        assert!(topic.topic_id.is_some());
    }
    assert_ne!(a.topics()[0].topic_id, b.topics()[0].topic_id);
    Ok(())
}
