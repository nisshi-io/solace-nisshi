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

//! The check, before storage reserves a batch's offsets, that the lake can store the batch.

use nisshi_sans_io::ErrorCode;

use super::*;
use crate::{Unstorable, lake::LakeHouseType};

/// The topic of each test, whose key is a string and whose value is an object with an integer
/// `id`.
const TOPIC: &str = "abc";

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "key": { "type": "string" },
            "value": {
                "type": "object",
                "properties": { "id": { "type": "integer" } }
            }
        }
    })
}

/// Returns a batch of one record of each pair of encoded key and value.
fn batch(records: &[(Option<&str>, Option<&str>)]) -> Result<Batch> {
    records
        .iter()
        .fold(
            Batch::builder().base_timestamp(1_234_567_890 * 1_000),
            |batch, (key, value)| {
                let mut record = Record::builder();
                if let Some(key) = key {
                    record = record.key(Bytes::from(key.to_string()).into());
                }
                if let Some(value) = value {
                    record = record.value(Bytes::from(value.to_string()).into());
                }
                batch.record(record)
            },
        )
        .build()
        .map_err(Into::into)
}

async fn validate_for_lake(
    schema: &Value,
    lake: LakeHouseType,
    records: &[(Option<&str>, Option<&str>)],
    sink: bool,
) -> Result<()> {
    registry_with(TOPIC, schema)
        .await?
        .with_lake(lake)
        .validate_for_lake(TOPIC, &batch(records)?, sink)
        .await
}

#[tokio::test]
async fn value_that_its_column_cannot_store_is_an_invalid_record() -> Result<()> {
    let _guard = init_tracing()?;

    let result = validate_for_lake(
        &schema(),
        LakeHouseType::Delta,
        &[(Some(r#""a""#), Some(r#"{"id": 9223372036854775808}"#))],
        false,
    )
    .await;

    assert_matches!(result, Err(Error::Api(ErrorCode::InvalidRecord)));

    Ok(())
}

#[tokio::test]
async fn broker_without_a_lake_only_validates() -> Result<()> {
    let _guard = init_tracing()?;

    validate_for_lake(
        &schema(),
        LakeHouseType::None,
        &[(Some(r#""a""#), Some(r#"{"id": 9223372036854775808}"#))],
        false,
    )
    .await
}

/// Returns the result of validating a batch of one record for a topic that has no schema, on a
/// broker with `lake`.
async fn validate_without_a_schema(lake: LakeHouseType, sink: bool) -> Result<()> {
    Registry::new(InMemory::new())
        .with_lake(lake)
        .validate_for_lake(TOPIC, &batch(&[(None, Some(r#"{"id":1}"#))])?, sink)
        .await
}

#[tokio::test]
async fn sink_without_a_schema_is_an_invalid_record() -> Result<()> {
    let _guard = init_tracing()?;

    // The producer's exception shows the message, which names the topic.
    assert_matches!(
        validate_without_a_schema(LakeHouseType::Parquet, true).await,
        Err(Error::Rejected {
            error_code: ErrorCode::InvalidRecord,
            message,
        }) if message.contains(TOPIC)
    );

    Ok(())
}

#[tokio::test]
async fn topic_without_a_schema_that_keeps_its_log_or_has_no_lake_is_not_checked() -> Result<()> {
    let _guard = init_tracing()?;

    validate_without_a_schema(LakeHouseType::Parquet, false).await?;
    validate_without_a_schema(LakeHouseType::None, true).await
}

#[tokio::test]
async fn record_that_breaks_the_schema_is_an_invalid_record() -> Result<()> {
    let _guard = init_tracing()?;

    let result = validate_for_lake(
        &schema(),
        LakeHouseType::Delta,
        &[(Some(r#""a""#), Some(r#"{"id": "one"}"#))],
        false,
    )
    .await;

    assert_matches!(result, Err(Error::Api(ErrorCode::InvalidRecord)));

    Ok(())
}

#[tokio::test]
async fn integer_that_the_float_rounds_in_json_text_is_an_invalid_record() -> Result<()> {
    let _guard = init_tracing()?;

    // Without an outer `type`, the lake stores the value as JSON text. The parser reads 2^64 + 1
    // as the float 2^64.
    let json_text = json!({
        "type": "object",
        "properties": {
            "value": { "properties": { "id": { "type": "integer" } } }
        }
    });

    let result = validate_for_lake(
        &json_text,
        LakeHouseType::Delta,
        &[(None, Some(r#"{"id": 18446744073709551617}"#))],
        true,
    )
    .await;

    assert_matches!(result, Err(Error::Api(ErrorCode::InvalidRecord)));

    Ok(())
}

#[tokio::test]
async fn batch_over_the_value_limit_is_an_invalid_record_that_says_to_send_fewer_records()
-> Result<()> {
    let _guard = init_tracing()?;

    // A value of 1,000 properties that a record leaves out takes 1,001 values, 1 for the struct
    // and 1 for each null, and the record takes 6 more for its metadata and 1 for its key. So
    // 13,004 records take more than the limit of 13,107,200 values.
    let wide = json!({
        "type": "object",
        "properties": {
            "key": { "type": "string" },
            "value": {
                "type": "object",
                "properties": (0..1_000)
                    .map(|property| (property.to_string(), json!({ "type": "integer" })))
                    .collect::<Map<_, _>>()
            }
        }
    });
    let records = vec![(Some(r#""a""#), Some("{}")); 13_004];

    let result = validate_for_lake(&wide, LakeHouseType::Delta, &records, false).await;

    assert_matches!(
        result,
        Err(Error::Rejected { error_code: ErrorCode::InvalidRecord, message })
            if message.contains("fewer records")
    );

    Ok(())
}

#[tokio::test]
async fn record_over_the_value_limit_alone_is_an_invalid_record_that_no_batch_can_hold()
-> Result<()> {
    let _guard = init_tracing()?;

    // An item of 1,000 properties that the record leaves out takes 1,001 values, 1 for the
    // struct and 1 for each null. So 13,108 items take more than the limit of 13,107,200 values.
    let items = json!({
        "type": "object",
        "properties": {
            "key": { "type": "string" },
            "value": {
                "type": "object",
                "properties": {
                    "items": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": (0..1_000)
                                .map(|property| {
                                    (property.to_string(), json!({ "type": "integer" }))
                                })
                                .collect::<Map<_, _>>()
                        }
                    }
                }
            }
        }
    });
    let value = json!({ "items": vec![json!({}); 13_108] }).to_string();

    let result = validate_for_lake(
        &items,
        LakeHouseType::Delta,
        &[(Some(r#""a""#), Some(&value))],
        false,
    )
    .await;

    assert_matches!(
        result,
        Err(Error::Rejected { error_code: ErrorCode::InvalidRecord, message })
            if message.contains("no batch can hold") && !message.contains("fewer records")
    );

    Ok(())
}

#[tokio::test]
async fn sink_refuses_a_side_that_the_schema_does_not_declare() -> Result<()> {
    let _guard = init_tracing()?;

    let key_only = json!({
        "type": "object",
        "properties": { "key": { "type": "string" } }
    });

    let result = validate_for_lake(
        &key_only,
        LakeHouseType::Delta,
        &[(Some(r#""a""#), Some("42"))],
        true,
    )
    .await;

    assert_matches!(result, Err(Error::Api(ErrorCode::InvalidRecord)));

    Ok(())
}

#[tokio::test]
async fn sink_refuses_a_property_that_no_column_holds() -> Result<()> {
    let _guard = init_tracing()?;

    let result = validate_for_lake(
        &schema(),
        LakeHouseType::Delta,
        &[(Some(r#""a""#), Some(r#"{"id": 1, "direction": "north"}"#))],
        true,
    )
    .await;

    assert_matches!(result, Err(Error::Api(ErrorCode::InvalidRecord)));

    Ok(())
}

#[tokio::test]
async fn sink_accepts_a_record_that_its_columns_hold_whole() -> Result<()> {
    let _guard = init_tracing()?;

    validate_for_lake(
        &schema(),
        LakeHouseType::Delta,
        &[
            (Some(r#""a""#), Some(r#"{"id": 1}"#)),
            (Some(r#""b""#), Some("{}")),
        ],
        true,
    )
    .await
}

#[tokio::test]
async fn topic_that_keeps_its_log_accepts_an_undeclared_property() -> Result<()> {
    let _guard = init_tracing()?;

    validate_for_lake(
        &schema(),
        LakeHouseType::Delta,
        &[(Some(r#""a""#), Some(r#"{"id": 1, "direction": "north"}"#))],
        false,
    )
    .await
}

/// Returns the column and the reason of the error that a sink topic's check gives a record with
/// `value` under a value of `value_schema`.
async fn sink_refusal(value_schema: Value, value: &str) -> Result<(String, Unstorable)> {
    let schema = serde_json::to_vec(&json!({
        "type": "object",
        "properties": { "key": { "type": "string" }, "value": value_schema }
    }))
    .map(Bytes::from)
    .map_err(Error::from)
    .and_then(Schema::try_from)?;

    match schema
        .check_lake(
            &batch(&[(Some(r#""a""#), Some(value))])?,
            LakeHouseType::Delta,
            true,
        )
        .await
    {
        Err(Error::UnstorableValue { column, reason }) => Ok((column, reason)),
        otherwise => Err(Error::Message(format!("{otherwise:?}"))),
    }
}

#[tokio::test]
async fn sink_refuses_an_undeclared_property_in_a_nested_struct() -> Result<()> {
    let _guard = init_tracing()?;

    let refusal = sink_refusal(
        json!({
            "type": "object",
            "properties": {
                "order": { "type": "object", "properties": { "id": { "type": "integer" } } }
            }
        }),
        r#"{"order": {"id": 1, "note": "x"}}"#,
    )
    .await?;

    assert_matches!(refusal, (column, Unstorable::Undeclared) if column == "value.order");
    Ok(())
}

#[tokio::test]
async fn sink_refuses_an_undeclared_property_in_a_list_item() -> Result<()> {
    let _guard = init_tracing()?;

    let refusal = sink_refusal(
        json!({
            "type": "object",
            "properties": {
                "items": {
                    "type": "array",
                    "items": { "type": "object", "properties": { "id": { "type": "integer" } } }
                }
            }
        }),
        r#"{"items": [{"id": 1}, {"id": 2, "note": "x"}]}"#,
    )
    .await?;

    assert_matches!(refusal, (column, Unstorable::Undeclared) if column == "value.items.element");
    Ok(())
}

#[tokio::test]
async fn sink_refuses_an_undeclared_property_in_a_map_value() -> Result<()> {
    let _guard = init_tracing()?;

    let refusal = sink_refusal(
        json!({
            "type": "object",
            "additionalProperties": {
                "type": "object",
                "properties": { "id": { "type": "integer" } }
            }
        }),
        r#"{"alice": {"id": 1, "note": "x"}}"#,
    )
    .await?;

    assert_matches!(refusal, (column, Unstorable::Undeclared) if column == "value.value");
    Ok(())
}

/// Returns a topic schema whose value's columns take the resolver past its work limit: each
/// definition uses the next twice, so the value declares 2^30 fields.
fn schema_past_the_work_limit() -> Value {
    let definitions = (0..30)
        .map(|level| {
            let next = json!({ "$ref": format!("#/$defs/d{}", level + 1) });
            (
                format!("d{level}"),
                json!({ "type": "object", "properties": { "a": next, "b": next } }),
            )
        })
        .chain([(String::from("d30"), json!({ "type": "integer" }))])
        .collect::<Map<_, _>>();

    json!({
        "type": "object",
        "properties": {
            "value": { "$defs": definitions, "$ref": "#/$defs/d0" }
        }
    })
}

#[tokio::test]
async fn broker_without_a_lake_validates_a_schema_past_the_resolver_limits() -> Result<()> {
    let _guard = init_tracing()?;

    validate_for_lake(
        &schema_past_the_work_limit(),
        LakeHouseType::None,
        &[(None, Some(r#"{"a": {}}"#))],
        false,
    )
    .await
}

#[tokio::test]
async fn broker_with_a_lake_refuses_a_schema_past_the_resolver_limits() -> Result<()> {
    let _guard = init_tracing()?;

    let result = validate_for_lake(
        &schema_past_the_work_limit(),
        LakeHouseType::Delta,
        &[(None, Some(r#"{"a": {}}"#))],
        false,
    )
    .await;

    assert_matches!(
        result,
        Err(Error::InvalidJsonSchema { message_kind, .. }) if message_kind == "value"
    );

    Ok(())
}

#[tokio::test]
async fn sink_accepts_a_property_that_an_untyped_all_of_branch_allows() -> Result<()> {
    let _guard = init_tracing()?;

    let schema = json!({
        "type": "object",
        "properties": {
            "value": {
                "type": "object",
                "properties": { "id": { "type": "integer" } },
                "allOf": [{ "patternProperties": { "^x-": { "type": "string" } } }]
            }
        }
    });

    validate_for_lake(
        &schema,
        LakeHouseType::Delta,
        &[(None, Some(r#"{"id": 1, "x-name": "A"}"#))],
        true,
    )
    .await
}
