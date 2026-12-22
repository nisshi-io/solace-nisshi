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

//! Cases about the record with the largest timestamp (`-3`) of a partition that a transaction
//! writes to.
//!
//! Under `READ_COMMITTED`, Kafka finds the record with the largest timestamp, and answers no
//! offset when that record is at or after the last stable offset. It does not answer an earlier
//! record instead ([Partition.scala#L1622-L1623]).
//!
//! [Partition.scala#L1622-L1623]: https://github.com/apache/kafka/blob/3.9.1/core/src/main/scala/kafka/cluster/Partition.scala#L1622-L1623

use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use nisshi_broker::{Error, Result};
use nisshi_sans_io::{
    BatchAttribute, ErrorCode, IsolationLevel,
    add_partitions_to_txn_request::AddPartitionsToTxnTopic,
    record::{Record, deflated, inflated},
};
use nisshi_storage::{Storage, Topition, TxnAddPartitionsRequest};

use crate::{
    commit_metadata::{PARTITION, create_topic},
    list_offsets_route::{Answer, list_offsets},
    random,
};

const MAX_TIMESTAMP: i64 = -3;

/// How far after the case's clock the transactional record's timestamp is.
const IN_HALF_AN_HOUR: i64 = 30 * 60 * 1000;

fn now() -> Result<i64> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| Error::Message(error.to_string()))?
        .as_millis();

    i64::try_from(now).map_err(|error| Error::Message(error.to_string()))
}

/// A batch of one record at `timestamp`.
fn batch_at(timestamp: i64) -> inflated::Builder {
    inflated::Batch::builder()
        .base_timestamp(timestamp)
        .max_timestamp(timestamp)
        .record(Record::builder().value(Some(Bytes::from_static(b"Lorem ipsum"))))
}

async fn max_timestamp<G>(
    storage: &G,
    isolation_level: IsolationLevel,
    topic: &str,
) -> Result<Vec<Answer>>
where
    G: Storage + Clone,
{
    list_offsets(
        storage.clone(),
        9,
        isolation_level,
        topic,
        &[(PARTITION, MAX_TIMESTAMP)],
    )
    .await
}

/// The record with the largest timestamp is in an open transaction, so `READ_COMMITTED` answers no
/// offset until the transaction commits, and `READ_UNCOMMITTED` answers the record at once.
///
/// The case gives the transactional record a timestamp half an hour after its clock. It assumes
/// that the engine stamps the transaction's commit marker with a time before that, so that the
/// record still has the largest timestamp after the commit.
pub async fn read_committed_answers_a_transactional_record_once_its_transaction_commits<G>(
    cluster_id: impl Into<String>,
    broker_id: i32,
    storage: G,
) -> Result<()>
where
    G: Storage + Clone,
{
    let topic = create_topic(cluster_id, broker_id, &storage).await?;
    let topition = Topition::new(topic.clone(), PARTITION);
    let now = now()?;

    let committed: deflated::Batch = batch_at(now).build().and_then(TryInto::try_into)?;
    assert_eq!(0, storage.produce(None, &topition, committed).await?);

    let transaction_id = random::alphanumeric_string(15);
    let producer = storage
        .init_producer(Some(transaction_id.as_str()), 10_000, Some(-1), Some(-1))
        .await?;
    assert_eq!(ErrorCode::None, producer.error);

    _ = storage
        .txn_add_partitions(TxnAddPartitionsRequest::VersionZeroToThree {
            transaction_id: transaction_id.clone(),
            producer_id: producer.id,
            producer_epoch: producer.epoch,
            topics: vec![
                AddPartitionsToTxnTopic::default()
                    .name(topic.clone())
                    .partitions(Some(vec![PARTITION])),
            ],
        })
        .await?;

    let transactional: deflated::Batch = batch_at(now + IN_HALF_AN_HOUR)
        .attributes(BatchAttribute::default().transaction(true).into())
        .producer_id(producer.id)
        .producer_epoch(producer.epoch)
        .base_sequence(0)
        .build()
        .and_then(TryInto::try_into)?;
    assert_eq!(
        1,
        storage
            .produce(Some(transaction_id.as_str()), &topition, transactional)
            .await?
    );

    let newest = Answer::found(1, now + IN_HALF_AN_HOUR);

    assert_eq!(
        vec![Answer::not_found()],
        max_timestamp(&storage, IsolationLevel::ReadCommitted, &topic).await?
    );
    assert_eq!(
        vec![newest],
        max_timestamp(&storage, IsolationLevel::ReadUncommitted, &topic).await?
    );

    assert_eq!(
        ErrorCode::None,
        storage
            .txn_end(&transaction_id, producer.id, producer.epoch, true)
            .await?
    );

    assert_eq!(
        vec![newest],
        max_timestamp(&storage, IsolationLevel::ReadCommitted, &topic).await?
    );

    Ok(())
}
