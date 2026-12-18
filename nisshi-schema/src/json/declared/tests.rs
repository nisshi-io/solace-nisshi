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
use std::assert_matches;

use super::*;

/// Returns the column of a value with the given schema, written as a short type expression, such
/// as `struct<a: integer, b: list<json>>`.
fn value_kind(value_schema: Value) -> Result<String> {
    let columns = Columns::declared(&Shapes::of(None, Some(&value_schema))?, UTC);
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
        &Shapes::of(
            Some(&json!({ "type": "integer" })),
            Some(&json!({
                "type": "object",
                "properties": {
                    "email": { "type": "string" },
                    "tags": { "type": "array", "items": { "type": "string" } }
                }
            })),
        )?,
        UTC,
    );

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
        &Shapes::of(
            None,
            Some(&json!({
                "type": "object",
                "properties": {
                    "children": { "type": "array", "items": { "type": "string" } },
                    "name": { "type": "string" }
                }
            })),
        )?,
        UTC,
    );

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
    let value_schema = json!({ "type": "number" });
    let columns = Columns::declared(&Shapes::of(None, Some(&value_schema))?, UTC);

    assert_eq!(
        columns.value.map(|column| column.field.data_type().clone()),
        Some(DataType::Float64)
    );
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

/// A value that meets the condition can hold any `zip`, and one that does not, any
/// `postal_code`, so each is JSON text.
#[test]
fn a_property_that_one_branch_adds_is_json() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "country": { "type": "string" } },
        "if": { "properties": { "country": { "const": "Canada" } } },
        "then": { "properties": { "postal_code": { "type": "string" } } },
        "else": { "properties": { "zip": { "type": "string" } } }
    });

    assert_eq!(
        value_kind(schema)?,
        "struct<country: string, postal_code: json, zip: json>"
    );
    Ok(())
}

/// Each definition uses the next twice, so the schema declares 2^30 fields.
#[test]
fn a_schema_that_declares_too_many_fields_reaches_the_work_limit() {
    let definitions = (0..30)
        .map(|level| {
            let next = json!({ "$ref": format!("#/$defs/d{}", level + 1) });
            (
                format!("d{level}"),
                json!({ "type": "object", "properties": { "a": next, "b": next } }),
            )
        })
        .chain([(String::from("d30"), json!({ "type": "integer" }))])
        .collect::<serde_json::Map<_, _>>();

    let schema = json!({ "$defs": definitions, "$ref": "#/$defs/d0" });

    assert_matches!(
        Shapes::of(None, Some(&schema)),
        Err(Error::InvalidJsonSchema { message_kind, reason })
            if message_kind == "value" && reason.contains("units of work")
    );
}

/// Each definition nests the next in a property, 200 deep.
#[test]
fn a_schema_that_nests_too_deep_reaches_the_depth_limit() {
    let definitions = (0..200)
        .map(|level| {
            (
                format!("d{level}"),
                json!({
                    "type": "object",
                    "properties": { "next": { "$ref": format!("#/$defs/d{}", level + 1) } }
                }),
            )
        })
        .chain([(String::from("d200"), json!({ "type": "integer" }))])
        .collect::<serde_json::Map<_, _>>();

    let schema = json!({ "$defs": definitions, "$ref": "#/$defs/d0" });

    assert_matches!(
        Shapes::of(None, Some(&schema)),
        Err(Error::InvalidJsonSchema { message_kind, reason })
            if message_kind == "value"
                && reason.contains("128 deep")
                && !reason.contains("work")
    );
}

/// The validator checks the `date` format in every draft, so a draft 6 date is a date too.
#[test]
fn a_date_is_a_date_in_every_draft() -> Result<()> {
    let date = |dialect: &str| json!({ "$schema": dialect, "type": "string", "format": "date" });

    for dialect in [
        "http://json-schema.org/draft-04/schema#",
        "http://json-schema.org/draft-06/schema#",
        "https://json-schema.org/draft/2020-12/schema",
    ] {
        assert_eq!(value_kind(date(dialect))?, "date", "{dialect}");
    }
    Ok(())
}

/// A value that meets `if` has the properties of `if` evaluated, so `unevaluatedProperties:
/// false` allows them, and the other branch of `anyOf` can't give `b` its type.
#[test]
fn a_property_of_if_is_evaluated_for_unevaluated_properties() -> Result<()> {
    let schema = json!({
        "type": "object",
        "anyOf": [
            {
                "type": "object",
                "properties": { "a": { "type": "integer" } },
                "if": { "properties": { "b": { "type": "string" } } },
                "unevaluatedProperties": false
            },
            {
                "type": "object",
                "properties": { "b": { "type": "integer" } },
                "additionalProperties": false
            }
        ]
    });

    assert_eq!(value_kind(schema)?, "struct<a: integer, b: json>");
    Ok(())
}

/// The resolver does not follow a `$dynamicRef`, so it can't close a struct on the properties
/// that the reference evaluates.
#[test]
fn unevaluated_properties_beside_a_dynamic_ref_is_json() -> Result<()> {
    let schema = json!({
        "$defs": {
            "base": { "$dynamicAnchor": "base", "properties": { "b": { "type": "string" } } }
        },
        "type": "object",
        "properties": { "a": { "type": "integer" } },
        "$dynamicRef": "#base",
        "unevaluatedProperties": false
    });

    assert_eq!(value_kind(schema)?, "json");
    Ok(())
}

/// Up to draft 7, an `$id` beside a `$ref` does not apply, so the `$ref` resolves in the root.
#[test]
fn a_draft_7_id_beside_a_ref_starts_no_resource() -> Result<()> {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "definitions": { "amount": { "type": "string" } },
        "type": "object",
        "properties": {
            "cost": {
                "$id": "http://example.com/cost",
                "$ref": "#/definitions/amount",
                "definitions": { "amount": { "type": "integer" } }
            }
        }
    });

    assert_eq!(value_kind(schema)?, "struct<cost: string>");
    Ok(())
}

/// The validator applies `dependencies` in every draft, so a 2020-12 dependent schema adds its
/// property.
#[test]
fn dependencies_apply_in_draft_2020_12() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "a": { "type": "integer" } },
        "dependencies": { "a": { "properties": { "b": { "type": "integer" } } } }
    });

    assert_eq!(value_kind(schema)?, "struct<a: integer, b: json>");
    Ok(())
}

/// An object in `default` looks like a schema, but is not one, so its `$anchor` names nothing.
#[test]
fn an_anchor_in_a_default_names_nothing() -> Result<()> {
    let schema = json!({
        "type": "object",
        "$defs": { "real": { "$anchor": "amt", "type": "string" } },
        "default": { "$anchor": "amt", "type": "integer" },
        "properties": { "cost": { "$ref": "#amt" } }
    });

    assert_eq!(value_kind(schema)?, "struct<cost: string>");
    Ok(())
}

/// Each dependent schema copies and merges the shape of every property, so many of them beside
/// many properties count toward the limit, and the schema does not compile.
#[test]
fn many_dependent_schemas_beside_many_properties_reach_the_work_limit() {
    let properties = (0..2_000)
        .map(|index| (format!("p{index}"), json!({ "type": "integer" })))
        .collect::<serde_json::Map<_, _>>();
    let dependents = (0..2_000)
        .map(|index| (format!("p{index}"), json!(true)))
        .collect::<serde_json::Map<_, _>>();

    let schema = json!({
        "type": "object",
        "properties": properties,
        "dependentSchemas": dependents
    });

    assert_matches!(
        Shapes::of(None, Some(&schema)),
        Err(Error::InvalidJsonSchema { message_kind, reason })
            if message_kind == "value" && reason.contains("units of work")
    );
}

/// Up to draft 7, `dependencies` holds the dependent schemas, and `dependentSchemas` is no
/// keyword.
#[test]
fn draft_7_dependencies_do_not_narrow_a_value_without_their_property() -> Result<()> {
    let schema = json!({
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "properties": { "x": { "type": "number" } },
        "dependencies": { "flag": { "properties": { "x": { "type": "integer" } } } },
        "dependentSchemas": { "flag": { "properties": { "y": { "type": "string" } } } }
    });

    assert_eq!(value_kind(schema)?, "struct<x: number>");
    Ok(())
}

/// A pointer through `entry`, which has an `$id` of its own, would resolve the definitions of
/// `entry` against another resource than the validator does.
#[test]
fn a_ref_through_a_nested_resource_is_json() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": {
            "entry": {
                "$id": "https://example.com/entry",
                "$defs": { "amount": { "type": "integer" } }
            },
            "cost": { "$ref": "#/properties/entry/$defs/amount" }
        }
    });

    assert_eq!(value_kind(schema)?, "struct<cost: json, entry: json>");
    Ok(())
}

/// The anchor `amount` of the nested resource `entry` is its own, so the root's `#amount` does not
/// find it.
#[test]
fn an_anchor_in_a_nested_resource_is_its_own() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": {
            "entry": {
                "$id": "https://example.com/entry",
                "$defs": { "amount": { "$anchor": "amount", "type": "integer" } }
            },
            "cost": { "$ref": "#amount" }
        }
    });

    assert_eq!(value_kind(schema)?, "struct<cost: json, entry: json>");
    Ok(())
}

/// The search for an anchor visits every subschema of its resource, so a resource larger than
/// the limit reaches it, although no `$ref` names its other definitions.
#[test]
fn a_ref_to_an_anchor_in_a_huge_resource_reaches_the_work_limit() {
    let definitions = (0..=MAX_WORK)
        .map(|index| (format!("d{index}"), json!({ "type": "integer" })))
        .chain([(
            String::from("amount"),
            json!({ "$anchor": "amount", "type": "integer" }),
        )])
        .collect::<serde_json::Map<_, _>>();

    let schema = json!({
        "type": "object",
        "properties": { "cost": { "$ref": "#amount" } },
        "$defs": definitions
    });

    assert_matches!(
        Shapes::of(None, Some(&schema)),
        Err(Error::InvalidJsonSchema { message_kind, reason })
            if message_kind == "value" && reason.contains("units of work")
    );
}

/// Returns a schema of `count` object alternatives, each of which declares a property of its own.
fn disjoint_object_alternatives(count: usize) -> Value {
    json!({
        "anyOf": (0..count)
            .map(|index| json!({
                "type": "object",
                "properties": { format!("p{index}"): { "type": "integer" } }
            }))
            .collect::<Vec<_>>()
    })
}

/// Each merge of an alternative copies the properties of the alternatives before it, so the work
/// grows with the square of their number.
#[test]
fn many_disjoint_object_alternatives_reach_the_work_limit() {
    assert_matches!(
        Shapes::of(None, Some(&disjoint_object_alternatives(10_000))),
        Err(Error::InvalidJsonSchema { message_kind, reason })
            if message_kind == "value" && reason.contains("units of work")
    );
}

/// Each alternative is open, so a property that it does not declare can hold any value in it,
/// and every property of the struct is JSON text.
#[test]
fn a_few_hundred_disjoint_object_alternatives_declare_a_struct() -> Result<()> {
    // The struct holds its fields in the order of their names as strings, so `p10` comes before
    // `p2`.
    let names = (0..300)
        .map(|index| format!("p{index}"))
        .collect::<BTreeSet<_>>();
    let expected = format!(
        "struct<{}>",
        names
            .iter()
            .map(|name| format!("{name}: json"))
            .collect::<Vec<_>>()
            .join(", ")
    );

    assert_eq!(value_kind(disjoint_object_alternatives(300))?, expected);
    Ok(())
}

/// Returns a schema of an object of `count` properties, `a0` to `a{count - 1}`, and `count` untyped
/// `allOf` branches, each of which adds one more property.
fn object_with_untyped_all_of_branches(count: usize) -> Value {
    json!({
        "type": "object",
        "properties": (0..count)
            .map(|index| (format!("a{index}"), json!({ "type": "integer" })))
            .collect::<serde_json::Map<_, _>>(),
        "allOf": (0..count)
            .map(|index| json!({ "properties": { format!("b{index}"): { "type": "integer" } } }))
            .collect::<Vec<_>>()
    })
}

/// Each untyped branch merges into the object at the cost of its own size, not the object's, so
/// the merges take time in proportion to the number of branches.
#[test]
fn many_untyped_all_of_branches_merge_into_one_struct() -> Result<()> {
    const COUNT: usize = 30_000;
    let schema = object_with_untyped_all_of_branches(COUNT);

    // The resolver visits 3 * COUNT + 1 subschemas, under the work limit, so only the time of
    // the merges can stop it.
    let (sender, receiver) = std::sync::mpsc::channel();
    _ = std::thread::spawn(move || sender.send(Shapes::of(None, Some(&schema))));

    // A merge that walks the whole object for each branch takes many minutes, and one that walks
    // only the branch takes well under a second, so the timeout leaves a wide margin either way.
    let shapes = receiver
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("declaring the columns takes more than 10 seconds")?;

    let columns = Columns::declared(&shapes, UTC);
    let Some(ColumnKind::Struct(fields)) = columns.value.as_ref().map(|value| &value.kind) else {
        panic!("the value is not a struct");
    };
    assert_eq!(fields.len(), 2 * COUNT);
    Ok(())
}

/// An `allOf` branch without a `type` applies its object keywords to an object only. When they
/// need JSON text, the object is JSON text, as it is with `"type": "object"` in the branch.
#[test]
fn an_untyped_branch_of_pattern_properties_makes_the_object_json() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "id": { "type": "integer" } },
        "allOf": [{ "patternProperties": { "^x-": { "type": "string" } } }]
    });

    assert_eq!(value_kind(schema)?, "json");
    Ok(())
}

#[test]
fn an_untyped_branch_that_allows_other_properties_makes_the_object_json() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": { "id": { "type": "integer" } },
        "allOf": [{
            "properties": { "name": { "type": "string" } },
            "additionalProperties": true
        }]
    });

    assert_eq!(value_kind(schema)?, "json");
    Ok(())
}

/// A `$ref` fragment is a percent-encoded JSON pointer, so the resolver decodes `%20` and `%25`
/// before it splits the pointer, and `~1` and `~0` in each token after, as the validator does.
#[test]
fn a_percent_encoded_ref_names_the_decoded_definition() -> Result<()> {
    let schema = json!({
        "$defs": {
            "a b": { "type": "string" },
            "a%20b": { "type": "integer" },
            "c/d": { "type": "boolean" },
            "e~f": { "type": "number" }
        },
        "type": "object",
        "properties": {
            "space": { "$ref": "#/$defs/a%20b" },
            "percent": { "$ref": "#/$defs/a%2520b" },
            "slash": { "$ref": "#/$defs/c~1d" },
            "tilde": { "$ref": "#/$defs/e%7E0f" }
        }
    });

    assert_eq!(
        value_kind(schema)?,
        "struct<percent: integer, slash: boolean, space: string, tilde: number>"
    );
    Ok(())
}

/// Returns a schema whose property `a` is a draft 7 resource, in which the `type` beside a `$ref`
/// does not apply, so `a.x` accepts any number.
fn draft_7_resource_in_a_2020_12_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "a": {
                "$id": "https://example.com/a",
                "$schema": "http://json-schema.org/draft-07/schema#",
                "type": "object",
                "definitions": { "x": { "type": "number" } },
                "properties": { "x": { "$ref": "#/definitions/x", "type": "integer" } }
            },
            "b": { "type": "integer" }
        }
    })
}

/// The validator reads a resource's keywords as the draft that its own `$schema` names. The
/// resolver reads them as the root's draft, so such a resource is JSON text.
#[test]
fn a_resource_of_another_draft_is_json() -> Result<()> {
    let schema = draft_7_resource_in_a_2020_12_schema();

    // The validator accepts a fraction in `a.x`, which an integer column can't hold.
    assert!(
        jsonschema::validator_for(&schema)
            .map_err(|err| Error::Message(err.to_string()))?
            .is_valid(&json!({"a": {"x": 3.5}}))
    );

    assert_eq!(value_kind(schema)?, "struct<a: json, b: integer>");
    Ok(())
}

#[test]
fn a_resource_of_the_root_draft_keeps_its_type() -> Result<()> {
    let schema = json!({
        "type": "object",
        "properties": {
            "a": {
                "$id": "https://example.com/a",
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                "type": "integer"
            }
        }
    });

    assert_eq!(value_kind(schema)?, "struct<a: integer>");
    Ok(())
}
