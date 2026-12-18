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

//! The conversion refuses a record whose number the JSON parser's 64-bit float changes, from the
//! record's own bytes.

use super::*;

/// Returns the error reason and column path of converting the encoded values with the schema, or
/// `None` if the conversion succeeds.
async fn unstorable(schema: Value, encoded: &[&str]) -> Option<(String, Unstorable)> {
    match value_array(schema, encoded).await {
        Err(Error::UnstorableValue { column, reason }) => Some((column, reason)),
        _ => None,
    }
}

fn integer_column() -> Value {
    json!({
        "type": "object",
        "properties": { "value": { "type": "integer" } }
    })
}

fn number_column() -> Value {
    json!({
        "type": "object",
        "properties": { "value": { "type": "number" } }
    })
}

/// A value schema without a `type`, which the lake stores as JSON text.
fn json_text_column() -> Value {
    json!({
        "type": "object",
        "properties": {
            "value": { "properties": { "id": { "type": "integer" } } }
        }
    })
}

#[tokio::test]
async fn fraction_that_the_float_rounds_to_an_integer_is_an_error_in_an_integer_column()
-> Result<()> {
    let _guard = init_tracing()?;

    // The float of 2^52 + 0.1 is 2^52, and the float of 1.00000000000000001 is 1, so the validator
    // reads both as integers.
    for encoded in [
        "4503599627370496.1",
        "1.00000000000000001",
        "-1.00000000000000001",
    ] {
        assert_eq!(
            Some((String::from("value"), Unstorable::InexactNumber)),
            unstorable(integer_column(), &[encoded]).await,
            "{encoded}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn integer_that_the_float_rounds_is_an_error_in_a_json_text_column() -> Result<()> {
    let _guard = init_tracing()?;

    // 2^64 + 1 is beyond `u64`, so the parser reads it as the float 2^64.
    assert_eq!(
        Some((String::from("value"), Unstorable::InexactNumber)),
        unstorable(json_text_column(), &[r#"{"id": 18446744073709551617}"#]).await
    );

    Ok(())
}

#[tokio::test]
async fn integer_that_the_float_rounds_is_an_error_in_a_number_column() -> Result<()> {
    let _guard = init_tracing()?;

    // The parser reads each spelling of 2^53 + 1 as the float 2^53.
    for encoded in [
        "9007199254740993.0",
        "9007199254740993e0",
        "90071992547409930e-1",
    ] {
        assert_eq!(
            Some((String::from("value"), Unstorable::InexactNumber)),
            unstorable(number_column(), &[encoded]).await,
            "{encoded}"
        );
    }

    Ok(())
}

#[tokio::test]
async fn exact_integer_written_with_a_fraction_or_an_exponent_is_stored_in_an_integer_column()
-> Result<()> {
    let _guard = init_tracing()?;

    let values = value_array(
        integer_column(),
        &["1e18", "-1e18", "1.0", "100e-2", "-0.0", "0e999"],
    )
    .await?;

    assert_eq!(
        values.as_any().downcast_ref::<arrow::array::Int64Array>(),
        Some(&arrow::array::Int64Array::from(vec![
            1_000_000_000_000_000_000,
            -1_000_000_000_000_000_000,
            1,
            1,
            0,
            0
        ]))
    );

    Ok(())
}

#[tokio::test]
async fn fraction_that_the_float_keeps_a_fraction_of_is_stored_in_a_number_column() -> Result<()> {
    let _guard = init_tracing()?;

    let values = value_array(number_column(), &["0.1", "2.5e-1", "-1.5"]).await?;

    assert_eq!(
        values.as_any().downcast_ref::<arrow::array::Float64Array>(),
        Some(&arrow::array::Float64Array::from(vec![0.1, 0.25, -1.5]))
    );

    Ok(())
}

#[tokio::test]
async fn number_in_a_string_is_stored_as_written() -> Result<()> {
    let _guard = init_tracing()?;

    // The escaped quote keeps the digits after it inside the string.
    let encoded = r#"{"id": 1, "note": "a \"18446744073709551617\" and 1.00000000000000001"}"#;

    let values = value_array(json_text_column(), &[encoded]).await?;

    assert_eq!(
        values
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .map(|strings| strings.value(0)),
        Some(r#"{"id":1,"note":"a \"18446744073709551617\" and 1.00000000000000001"}"#)
    );

    Ok(())
}

#[tokio::test]
async fn integer_written_with_an_exponent_beyond_an_i64_is_stored_as_the_nearest_float()
-> Result<()> {
    let _guard = init_tracing()?;

    // No float holds 10^23 or 6.02 * 10^23 exactly. Both are beyond the range of an `integer`
    // column, so only a column that holds a float, or JSON text, stores them.
    let encoded = ["1e23", "6.02e23", "-1.5e300"];

    let values = value_array(number_column(), &encoded).await?;

    assert_eq!(
        values.as_any().downcast_ref::<arrow::array::Float64Array>(),
        Some(&arrow::array::Float64Array::from(vec![
            1e23, 6.02e23, -1.5e300
        ]))
    );

    let values = value_array(json_text_column(), &[r#"{"id": 1, "mass": 6.02e23}"#]).await?;

    assert_eq!(
        values
            .as_any()
            .downcast_ref::<arrow::array::StringArray>()
            .map(|strings| strings.value(0)),
        // serde_json writes the float in its own spelling.
        Some(r#"{"id":1,"mass":6.02e+23}"#)
    );

    Ok(())
}

#[tokio::test]
async fn integer_next_to_an_i64_bound_written_with_an_exponent_is_refused() -> Result<()> {
    let _guard = init_tracing()?;

    // The float of each number is -2^63 or 2^63, which differs from the number written.
    for encoded in [
        "-9223372036854775807e0",
        "-9223372036854775809e0",
        "9223372036854775807e0",
    ] {
        assert_eq!(
            Some((String::from("value"), Unstorable::InexactNumber)),
            unstorable(integer_column(), &[encoded]).await,
            "{encoded}"
        );
    }

    assert_eq!(
        Some((String::from("value"), Unstorable::InexactNumber)),
        unstorable(number_column(), &["9223372036854775807e0"]).await
    );

    Ok(())
}

#[tokio::test]
async fn i64_min_written_with_an_exponent_is_stored_in_an_integer_column() -> Result<()> {
    let _guard = init_tracing()?;

    let values = value_array(integer_column(), &["-9223372036854775808e0"]).await?;

    assert_eq!(
        values.as_any().downcast_ref::<arrow::array::Int64Array>(),
        Some(&arrow::array::Int64Array::from(vec![i64::MIN]))
    );

    Ok(())
}
