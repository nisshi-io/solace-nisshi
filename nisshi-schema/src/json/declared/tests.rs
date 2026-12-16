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

use serde_json::json;

use super::*;

/// Returns the column of a value with the given schema, written as a short type expression, such
/// as `struct<a: integer, b: list<json>>`.
fn value_kind(value_schema: Value) -> Result<String> {
    let columns = Columns::declared(None, Some(&value_schema), UTC)?;
    Ok(columns.value.as_ref().map(kind).unwrap_or_default())
}

fn kind(column: &Column) -> String {
    match &column.kind {
        ColumnKind::Boolean => "boolean".into(),
        ColumnKind::Integer => "integer".into(),
        ColumnKind::Number => "number".into(),
        ColumnKind::String => "string".into(),
        ColumnKind::Timestamp => "timestamp".into(),
        ColumnKind::Date => "date".into(),
        ColumnKind::Json => "json".into(),
        ColumnKind::List(element) => format!("list<{}>", kind(element)),
        ColumnKind::Struct(fields) => format!(
            "struct<{}>",
            fields
                .iter()
                .map(|field| format!("{}: {}", field.field.name(), kind(field)))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ColumnKind::Map { value, .. } => format!("map<{}>", kind(value)),
    }
}

fn field_id(column: &Column) -> Option<&str> {
    column
        .field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .map(String::as_str)
}

#[test]
fn field_ids_number_the_columns_then_the_fields_of_each() -> Result<()> {
    let columns = Columns::declared(
        Some(&json!({ "type": "integer" })),
        Some(&json!({
            "type": "object",
            "properties": {
                "email": { "type": "string" },
                "tags": { "type": "array", "items": { "type": "string" } }
            }
        })),
        UTC,
    )?;

    assert_eq!(field_id(&columns.meta), Some("1"));
    assert_eq!(columns.key.as_ref().and_then(field_id), Some("2"));
    assert_eq!(columns.value.as_ref().and_then(field_id), Some("3"));

    // The five fields of the metadata take ids 4 to 8.
    let ColumnKind::Struct(meta) = &columns.meta.kind else {
        panic!("meta is not a struct");
    };
    assert_eq!(
        meta.iter().map(field_id).collect::<Vec<_>>(),
        [Some("4"), Some("5"), Some("6"), Some("7"), Some("8")]
    );

    let Some(ColumnKind::Struct(value)) = columns.value.as_ref().map(|value| &value.kind) else {
        panic!("value is not a struct");
    };
    let ColumnKind::List(element) = &value[1].kind else {
        panic!("tags is not a list");
    };
    assert_eq!(
        [field_id(&value[0]), field_id(&value[1]), field_id(element)],
        [Some("9"), Some("10"), Some("11")]
    );

    Ok(())
}

#[test]
fn every_field_of_a_struct_takes_its_id_before_the_fields_nested_in_them() -> Result<()> {
    let columns = Columns::declared(
        None,
        Some(&json!({
            "type": "object",
            "properties": {
                "children": { "type": "array", "items": { "type": "string" } },
                "name": { "type": "string" }
            }
        })),
        UTC,
    )?;

    // The metadata takes ids 1 and 3 to 7, and the value 2.
    let Some(ColumnKind::Struct(value)) = columns.value.as_ref().map(|value| &value.kind) else {
        panic!("value is not a struct");
    };
    let ColumnKind::List(element) = &value[0].kind else {
        panic!("children is not a list");
    };
    assert_eq!(
        [field_id(&value[0]), field_id(&value[1]), field_id(element)],
        [Some("8"), Some("9"), Some("10")]
    );

    Ok(())
}

#[test]
fn a_number_is_a_float_whatever_the_values() -> Result<()> {
    assert_eq!(value_kind(json!({ "type": "number" }))?, "number");
    Ok(())
}

#[test]
fn a_nullable_type_is_that_type() -> Result<()> {
    assert_eq!(
        value_kind(json!({ "type": ["integer", "null"] }))?,
        "integer"
    );
    Ok(())
}

#[test]
fn integer_or_number_is_a_number() -> Result<()> {
    assert_eq!(
        value_kind(json!({ "type": ["integer", "number"] }))?,
        "number"
    );
    Ok(())
}

#[test]
fn string_or_integer_is_json() -> Result<()> {
    assert_eq!(
        value_kind(json!({ "type": ["string", "integer"] }))?,
        "json"
    );
    Ok(())
}

#[test]
fn an_empty_schema_is_json() -> Result<()> {
    assert_eq!(value_kind(json!({}))?, "json");
    assert_eq!(value_kind(json!(true))?, "json");
    Ok(())
}

#[test]
fn an_object_without_properties_is_json() -> Result<()> {
    assert_eq!(value_kind(json!({ "type": "object" }))?, "json");
    Ok(())
}

#[test]
fn a_ref_into_defs_is_the_definition() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "first_name": { "$ref": "#/$defs/name" } },
        "$defs": { "name": { "type": "string" } }
    });

    assert_eq!(value_kind(schema)?, "struct<first_name: string>");
    Ok(())
}

#[test]
fn a_ref_into_draft_7_definitions_is_the_definition() -> Result<()> {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "properties": { "first_name": { "$ref": "#/definitions/name" } },
        "definitions": { "name": { "type": "string" } }
    });

    assert_eq!(value_kind(schema)?, "struct<first_name: string>");
    Ok(())
}

#[test]
fn a_ref_to_an_anchor_is_the_anchored_schema() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "street": { "$ref": "#street" } },
        "$defs": { "street": { "$anchor": "street", "type": "string" } }
    });

    assert_eq!(value_kind(schema)?, "struct<street: string>");
    Ok(())
}

#[test]
fn a_recursive_ref_is_json_where_it_recurses() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": {
            "name": { "type": "string" },
            "children": { "type": "array", "items": { "$ref": "#" } }
        }
    });

    assert_eq!(
        value_kind(schema)?,
        "struct<children: list<json>, name: string>"
    );
    Ok(())
}

#[test]
fn a_ref_to_another_document_is_json() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "address": { "$ref": "https://example.com/address.json" } }
    });

    assert_eq!(value_kind(schema)?, "struct<address: json>");
    Ok(())
}

#[test]
fn all_of_objects_holds_the_properties_of_each() -> Result<()> {
    let schema = json!({
        "allOf": [
            { "type": "object", "properties": { "city": { "type": "string" } } },
            { "properties": { "zip": { "type": "integer" } } }
        ]
    });

    assert_eq!(value_kind(schema)?, "struct<city: string, zip: integer>");
    Ok(())
}

#[test]
fn one_of_a_string_and_an_object_is_json() -> Result<()> {
    let schema = json!({
        "oneOf": [
            { "type": "string" },
            { "type": "object", "properties": { "a": { "type": "string" } } }
        ]
    });

    assert_eq!(value_kind(schema)?, "json");
    Ok(())
}

#[test]
fn additional_properties_without_properties_is_a_map() -> Result<()> {
    let schema = json!({ "type": "object", "additionalProperties": { "type": "integer" } });

    assert_eq!(value_kind(schema)?, "map<integer>");
    Ok(())
}

#[test]
fn additional_properties_beside_properties_is_json() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "a": { "type": "string" } },
        "additionalProperties": { "type": "string" }
    });

    assert_eq!(value_kind(schema)?, "json");
    Ok(())
}

#[test]
fn a_tuple_is_json() -> Result<()> {
    let schema = json!({
        "type": "array",
        "prefixItems": [{ "type": "number" }, { "type": "string" }]
    });

    assert_eq!(value_kind(schema)?, "json");
    Ok(())
}

#[test]
fn a_string_enum_is_a_string() -> Result<()> {
    assert_eq!(
        value_kind(json!({ "enum": ["red", "amber", "green"] }))?,
        "string"
    );
    Ok(())
}

#[test]
fn an_enum_of_mixed_types_is_json() -> Result<()> {
    assert_eq!(value_kind(json!({ "enum": ["red", null, 42] }))?, "json");
    Ok(())
}

#[test]
fn then_and_else_add_their_properties() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "country": { "type": "string" } },
        "if": { "properties": { "country": { "const": "Canada" } } },
        "then": { "properties": { "postal_code": { "type": "string" } } },
        "else": { "properties": { "zip": { "type": "string" } } }
    });

    assert_eq!(
        value_kind(schema)?,
        "struct<country: string, postal_code: string, zip: string>"
    );
    Ok(())
}
