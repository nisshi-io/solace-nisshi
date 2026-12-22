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

//! Tests of the lookup that each partition's timestamp asks for: the sentinels of ListOffsets
//! versions 7 to 9, and a negative timestamp that is not a lookup.

use super::*;

/// The timestamp, in milliseconds, of the record that a stub's lookup matches.
const RECORD_TIME: i64 = 1_700_000_000_000;

/// Serves a request with one partition for each of `timestamps`, numbered in order, and returns
/// its partitions.
async fn list_offsets_at(
    storage: Stub,
    isolation_level: IsolationLevel,
    timestamps: &[i64],
) -> Result<Vec<ListOffsetsPartitionResponse>> {
    let request = ListOffsetsRequest::default()
        .isolation_level(Some(isolation_level.into()))
        .replica_id(-1)
        .topics(Some(vec![
            ListOffsetsTopic::default()
                .name(TOPIC.into())
                .partitions(Some(
                    (0..)
                        .zip(timestamps)
                        .map(|(partition, timestamp)| {
                            ListOffsetsPartition::default()
                                .partition_index(partition)
                                .current_leader_epoch(Some(-1))
                                .timestamp(*timestamp)
                        })
                        .collect(),
                )),
        ]));

    let response = timeout(
        HANG,
        ListOffsetsService { storage }.serve(RequestInput {
            request,
            extensions: Extensions::default(),
        }),
    )
    .await
    .map_err(|_| Error::Message("list offsets hung".into()))??;

    let topics = response.topics.unwrap_or_default();
    assert_eq!(1, topics.len());
    Ok(topics[0].partitions.clone().unwrap_or_default())
}

/// The error code, timestamp, offset and leader epoch of `partition`.
fn answer(
    partition: &ListOffsetsPartitionResponse,
) -> (i16, Option<i64>, Option<i64>, Option<i32>) {
    (
        partition.error_code,
        partition.timestamp,
        partition.offset,
        partition.leader_epoch,
    )
}

fn lookups(storage: &Stub) -> Result<Vec<ListOffset>> {
    Ok(storage.lookups.lock()?.clone())
}

#[tokio::test]
async fn max_timestamp_answers_the_record_and_its_timestamp() -> Result<()> {
    let storage = Stub::new(&[Answer::OffsetAt(4, RECORD_TIME)]);

    let partitions =
        list_offsets_at(storage.clone(), IsolationLevel::ReadUncommitted, &[-3]).await?;

    assert_eq!(
        vec![(0, Some(RECORD_TIME), Some(4), Some(0))],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );
    assert_eq!(vec![ListOffset::MaxTimestamp], lookups(&storage)?);

    Ok(())
}

/// Under `READ_COMMITTED`, a record at or after the last stable offset is not an answer, and the
/// lookup does not fall back to an earlier record.
#[tokio::test]
async fn read_committed_max_timestamp_at_or_after_the_last_stable_offset_has_no_offset()
-> Result<()> {
    let storage = Stub {
        last_stable: Some(4),
        ..Stub::new(&[
            Answer::OffsetAt(3, RECORD_TIME),
            Answer::OffsetAt(4, RECORD_TIME),
            Answer::OffsetAt(5, RECORD_TIME),
        ])
    };

    let partitions = list_offsets_at(storage, IsolationLevel::ReadCommitted, &[-3, -3, -3]).await?;

    assert_eq!(
        vec![
            (0, Some(RECORD_TIME), Some(3), Some(0)),
            (0, Some(-1), Some(-1), Some(0)),
            (0, Some(-1), Some(-1), Some(0)),
        ],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );

    Ok(())
}

/// A failed read of the last stable offset answers in its partition, as a failed lookup does.
#[tokio::test(start_paused = true)]
async fn read_committed_max_timestamp_answers_a_failed_last_stable_read() -> Result<()> {
    // `last_stable` is `None`, so the stub fails `offset_stage`.
    let storage = Stub::new(&[Answer::OffsetAt(3, RECORD_TIME)]);

    let partitions = list_offsets_at(storage, IsolationLevel::ReadCommitted, &[-3]).await?;

    assert_eq!(
        vec![(
            i16::from(ErrorCode::UnknownServerError),
            Some(-1),
            Some(-1),
            Some(0)
        )],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );

    Ok(())
}

/// Under `READ_UNCOMMITTED`, the service answers the record without reading the last stable
/// offset, which the stub fails to read.
#[tokio::test]
async fn read_uncommitted_max_timestamp_does_not_read_the_last_stable_offset() -> Result<()> {
    let storage = Stub::new(&[Answer::OffsetAt(3, RECORD_TIME)]);

    let partitions = list_offsets_at(storage, IsolationLevel::ReadUncommitted, &[-3]).await?;

    assert_eq!(
        vec![(0, Some(RECORD_TIME), Some(3), Some(0))],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );

    Ok(())
}

#[tokio::test]
async fn earliest_local_timestamp_answers_the_earliest_offset() -> Result<()> {
    let storage = Stub::new(&[Answer::OffsetAt(2, RECORD_TIME)]);

    let partitions = list_offsets_at(
        storage.clone(),
        IsolationLevel::ReadUncommitted,
        &[ListOffset::EARLIEST_LOCAL_TIMESTAMP],
    )
    .await?;

    assert_eq!(
        vec![(0, Some(-1), Some(2), Some(0))],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );
    assert_eq!(vec![ListOffset::Earliest], lookups(&storage)?);

    Ok(())
}

#[tokio::test]
async fn latest_tiered_timestamp_answers_no_offset_and_no_leader_epoch() -> Result<()> {
    let storage = Stub::new(&[Answer::OffsetAt(2, RECORD_TIME)]);

    let partitions = list_offsets_at(
        storage.clone(),
        IsolationLevel::ReadUncommitted,
        &[ListOffset::LATEST_TIERED_TIMESTAMP],
    )
    .await?;

    assert_eq!(
        vec![(0, Some(-1), Some(-1), Some(-1))],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );
    // The service still reads the partition, so that an unknown partition gets its error.
    assert_eq!(vec![ListOffset::Earliest], lookups(&storage)?);

    Ok(())
}

#[tokio::test(start_paused = true)]
async fn latest_tiered_timestamp_answers_the_error_of_an_unknown_partition() -> Result<()> {
    let storage = Stub::new(&[Answer::FailWith(ErrorCode::UnknownTopicOrPartition)]);

    let partitions = list_offsets_at(
        storage,
        IsolationLevel::ReadUncommitted,
        &[ListOffset::LATEST_TIERED_TIMESTAMP],
    )
    .await?;

    assert_eq!(
        vec![(
            i16::from(ErrorCode::UnknownTopicOrPartition),
            Some(-1),
            Some(-1),
            Some(0)
        )],
        partitions.iter().map(answer).collect::<Vec<_>>()
    );

    Ok(())
}

/// Kafka answers a negative timestamp that is not a lookup with `UNSUPPORTED_VERSION` in its own
/// partition, and answers the other partitions of the request.
#[tokio::test]
async fn timestamp_that_is_not_a_lookup_answers_unsupported_version() -> Result<()> {
    let storage = Stub::new(&[
        Answer::OffsetAt(9, RECORD_TIME),
        Answer::OffsetAt(9, RECORD_TIME),
        Answer::Offset(7),
    ]);

    let partitions = list_offsets_at(
        storage.clone(),
        IsolationLevel::ReadUncommitted,
        &[-6, i64::MIN, -1],
    )
    .await?;

    let mut answers = partitions
        .iter()
        .map(|partition| (partition.partition_index, answer(partition)))
        .collect::<Vec<_>>();
    answers.sort_unstable();

    let unsupported = i16::from(ErrorCode::UnsupportedVersion);
    assert_eq!(
        vec![
            (0, (unsupported, Some(-1), Some(-1), Some(0))),
            (1, (unsupported, Some(-1), Some(-1), Some(0))),
            (2, (0, Some(-1), Some(7), Some(0))),
        ],
        answers
    );
    assert_eq!(vec![2], storage.calls());

    Ok(())
}
