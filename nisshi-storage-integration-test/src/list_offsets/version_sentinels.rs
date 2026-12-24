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

//! ListOffsets lookups that need no record with a maximum timestamp.

use super::{an_hour_ago, batch, create_topic, produce};
use crate::list_offsets_route::{Answer, Lookup, list_offsets};
use nisshi_broker::Result;
use nisshi_sans_io::{Compression, ErrorCode, IsolationLevel, ListOffset};
use nisshi_storage::Storage;

/// The partition has no tiered storage, so `-4` answers the earliest offset, and `-5` answers no
/// offset and no leader epoch.
pub async fn earliest_local_and_latest_tiered_answer_as_without_tiered_storage<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;
    _ = produce(
        &storage,
        &topic,
        vec![batch(Compression::None, &[time, time + 1])?],
    )
    .await?;

    assert_eq!(
        vec![Answer::found(0, -1)],
        list_offsets(
            storage.clone(),
            8,
            IsolationLevel::ReadUncommitted,
            &topic,
            &[Lookup {
                partition: 0,
                timestamp: ListOffset::EARLIEST_LOCAL_TIMESTAMP
            }],
        )
        .await?
    );

    assert_eq!(
        vec![Answer::not_found()],
        list_offsets(
            storage,
            9,
            IsolationLevel::ReadUncommitted,
            &topic,
            &[Lookup {
                partition: 0,
                timestamp: ListOffset::LATEST_TIERED_TIMESTAMP
            }],
        )
        .await?
    );

    Ok(())
}

/// Each new timestamp answers `UNSUPPORTED_VERSION` below its version, and a lookup beside it in
/// the same request still answers.
pub async fn a_timestamp_above_the_request_version_answers_unsupported_version<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage, &[]).await?;
    let time = an_hour_ago()?;
    _ = produce(
        &storage,
        &topic,
        vec![batch(Compression::None, &[time, time + 1])?],
    )
    .await?;

    // Partition 1 is empty, so its latest offset is 0.
    let latest = Answer::found(0, -1);
    let unsupported = Answer::error(ErrorCode::UnsupportedVersion);

    struct Case {
        api_version: i16,
        timestamp: i64,
    }

    for Case {
        api_version,
        timestamp,
    } in [
        Case {
            api_version: 6,
            timestamp: ListOffset::MAX_TIMESTAMP,
        },
        Case {
            api_version: 7,
            timestamp: ListOffset::EARLIEST_LOCAL_TIMESTAMP,
        },
        Case {
            api_version: 8,
            timestamp: ListOffset::LATEST_TIERED_TIMESTAMP,
        },
    ] {
        assert_eq!(
            vec![unsupported, latest],
            list_offsets(
                storage.clone(),
                api_version,
                IsolationLevel::ReadUncommitted,
                &topic,
                &[
                    Lookup {
                        partition: 0,
                        timestamp
                    },
                    Lookup {
                        partition: 1,
                        timestamp: -1
                    }
                ],
            )
            .await?,
            "v{api_version} {timestamp}"
        );
    }

    Ok(())
}
