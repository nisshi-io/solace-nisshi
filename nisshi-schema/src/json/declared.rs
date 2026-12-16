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

//! The lake columns that a JSON schema declares.
//!
//! The columns come from the schema alone, never from the values in a batch, so every batch of a
//! topic has the same Arrow schema. A part of the schema that does not declare one type, such as
//! `{}` or a `oneOf` of a string and an object, is a column of JSON text.

use std::{collections::BTreeMap, sync::Arc};

use arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::Value;
use tracing::debug;

use crate::{ARROW_LIST_FIELD_NAME, Result};

use super::MessageKind;

pub(crate) const MAP_ENTRIES: &str = "key_value";
const MAP_KEY: &str = "key";
const MAP_VALUE: &str = "value";

/// The columns of a JSON schema topic's table: one for the record's metadata, and one for each of
/// the key and the value that the schema has a schema for.
#[derive(Clone, Debug)]
pub(crate) struct Columns {
    pub(crate) meta: Column,
    pub(crate) key: Option<Column>,
    pub(crate) value: Option<Column>,
}

/// A column of the lake table, or a field nested in one, and how a JSON value is stored in it.
#[derive(Clone, Debug)]
pub(crate) struct Column {
    /// The Arrow field, with the field id that Iceberg and Delta use to find the column.
    pub(crate) field: FieldRef,
    pub(crate) kind: ColumnKind,
}

/// How a JSON value is stored in a [`Column`].
#[derive(Clone, Debug)]
pub(crate) enum ColumnKind {
    Boolean,
    Integer,
    Number,
    String,

    /// An RFC 3339 `date-time`, stored in microseconds since the epoch, in UTC: Iceberg's
    /// `timestamptz`, and Delta's `timestamp`.
    Timestamp,

    /// An RFC 3339 full `date`, stored in days since the epoch.
    Date,

    /// The value's JSON text, in a `Utf8` column. A JSON null is stored as a null.
    Json,

    List(Box<Column>),
    Struct(Vec<Column>),

    /// A map from each key of a JSON object to its value. The key field is a non-null `Utf8`.
    Map {
        key: FieldRef,
        value: Box<Column>,
    },
}

impl Columns {
    /// Returns the columns that the schemas of a record's key and value declare, after the column
    /// of the record's metadata.
    ///
    /// Field ids count from 1, in the order in which Iceberg numbers the fields of a new table:
    /// every field of a struct before the fields nested in any of them, and so first the columns
    /// themselves. Iceberg keeps none of the ids that a batch gives a new table, so a batch whose
    /// ids follow another order names other fields than the table's.
    ///
    /// A `date-time` column has the given name for the UTC time zone, because each lake accepts
    /// one name only: Delta accepts [`UTC`], and Iceberg's Parquet writer accepts [`ICEBERG_UTC`].
    pub(crate) fn declared(
        key: Option<&Value>,
        value: Option<&Value>,
        utc: &'static str,
    ) -> Result<Self> {
        let meta = serde_json::from_slice::<Value>(include_bytes!("../meta.json"))?;
        let meta = &meta;

        let mut ids = Declaring::new(utc);

        let meta_id = ids.next();
        let key_id = key.map(|_| ids.next());
        let value_id = value.map(|_| ids.next());

        let meta = Column::new(
            MessageKind::Meta.as_ref(),
            meta_id,
            Shape::of(meta),
            &mut ids,
        );
        let key = key
            .zip(key_id)
            .map(|(key, id)| Column::new(MessageKind::Key.as_ref(), id, Shape::of(key), &mut ids));
        let value = value.zip(value_id).map(|(value, id)| {
            Column::new(MessageKind::Value.as_ref(), id, Shape::of(value), &mut ids)
        });

        Ok(Self { meta, key, value })
    }
}

/// The state of one walk that declares the columns of a schema.
#[derive(Debug)]
struct Declaring {
    next_id: i32,
    utc: &'static str,
}

impl Declaring {
    fn new(utc: &'static str) -> Self {
        Self { next_id: 1, utc }
    }

    /// Returns the next field id.
    fn next(&mut self) -> i32 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }
}

impl Column {
    fn new(name: &str, id: i32, shape: Shape, ids: &mut Declaring) -> Self {
        let (kind, data_type) = match shape {
            Shape::Boolean => (ColumnKind::Boolean, DataType::Boolean),
            Shape::Integer => (ColumnKind::Integer, DataType::Int64),
            Shape::Number => (ColumnKind::Number, DataType::Float64),
            Shape::String => (ColumnKind::String, DataType::Utf8),
            Shape::Timestamp => (
                ColumnKind::Timestamp,
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from(ids.utc))),
            ),
            Shape::Date => (ColumnKind::Date, DataType::Date32),

            // Neither lake has a type that holds only nulls, nor one that holds any JSON value.
            Shape::Any | Shape::Null | Shape::Json => (ColumnKind::Json, DataType::Utf8),

            // Neither lake can store a struct without fields.
            Shape::Struct(properties) if properties.is_empty() => {
                (ColumnKind::Json, DataType::Utf8)
            }

            Shape::Struct(properties) => {
                // Every field of the struct takes its id before the fields nested in any of them.
                let field_ids = properties.keys().map(|_| ids.next()).collect::<Vec<_>>();
                let fields = properties
                    .into_iter()
                    .zip(field_ids)
                    .map(|((name, shape), id)| Self::new(&name, id, shape, ids))
                    .collect::<Vec<_>>();
                let data_type = DataType::Struct(
                    fields
                        .iter()
                        .map(|field| field.field.clone())
                        .collect::<Fields>(),
                );
                (ColumnKind::Struct(fields), data_type)
            }

            Shape::List(element) => {
                let id = ids.next();
                let element = Self::new(ARROW_LIST_FIELD_NAME, id, *element, ids);
                let data_type = DataType::List(element.field.clone());
                (ColumnKind::List(Box::new(element)), data_type)
            }

            Shape::Map(value) => {
                // A map key is never null.
                let key = Arc::new(with_field_id(
                    Field::new(MAP_KEY, DataType::Utf8, false),
                    ids.next(),
                ));
                let value_id = ids.next();
                let value = Box::new(Self::new(MAP_VALUE, value_id, *value, ids));
                let entries = Field::new(
                    MAP_ENTRIES,
                    DataType::Struct(Fields::from(vec![key.clone(), value.field.clone()])),
                    false,
                );
                let data_type = DataType::Map(Arc::new(entries), false);
                (ColumnKind::Map { key, value }, data_type)
            }
        };

        Self {
            field: Arc::new(with_field_id(Field::new(name, data_type, true), id)),
            kind,
        }
    }
}

/// The name of the UTC time zone that Delta accepts for a `timestamp` column.
pub(crate) const UTC: &str = "UTC";

/// The name of the UTC time zone in the Arrow schema of an Iceberg `timestamptz` column. Iceberg's
/// Parquet writer refuses a batch whose time zone has another name.
pub(crate) const ICEBERG_UTC: &str = "+00:00";

fn with_field_id(field: Field, id: i32) -> Field {
    field.with_metadata(
        [(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())]
            .into_iter()
            .collect(),
    )
}

/// The values that a part of a JSON schema accepts, as far as they decide a column's type.
#[derive(Clone, Debug, PartialEq)]
enum Shape {
    /// The schema does not constrain the value.
    Any,

    Null,
    Boolean,
    Integer,
    Number,
    String,

    /// A string of `format` `date-time`.
    Timestamp,

    /// A string of `format` `date`.
    Date,

    /// The schema accepts values that no one column type holds.
    Json,

    List(Box<Shape>),
    Struct(BTreeMap<String, Shape>),
    Map(Box<Shape>),
}

impl Shape {
    /// Returns the shape of the values that the schema accepts. A `$ref` resolves against
    /// `schema`, as the validator resolves it.
    fn of(schema: &Value) -> Self {
        Resolver::new(schema).shape(schema)
    }

    /// Returns the shape of a value that is valid for `self` or for `other`, as `anyOf` accepts.
    fn union(self, other: Self) -> Self {
        match (self, other) {
            (left, right) if left == right => left,
            (Self::Any, _) | (_, Self::Any) => Self::Any,
            (Self::Null, other) | (other, Self::Null) => other,
            (Self::Integer, Self::Number) | (Self::Number, Self::Integer) => Self::Number,
            (
                Self::String | Self::Timestamp | Self::Date,
                Self::String | Self::Timestamp | Self::Date,
            ) => Self::String,
            (Self::List(left), Self::List(right)) => Self::List(Box::new(left.union(*right))),
            (Self::Map(left), Self::Map(right)) => Self::Map(Box::new(left.union(*right))),
            (Self::Struct(left), Self::Struct(right)) => {
                Self::Struct(merge_properties(left, right, Self::union))
            }
            _ => Self::Json,
        }
    }

    /// Returns the shape of a value that is valid for both `self` and `other`, as `allOf`
    /// accepts.
    fn intersection(self, other: Self) -> Self {
        match (self, other) {
            (left, right) if left == right => left,
            (Self::Any, other) | (other, Self::Any) => other,
            (Self::Integer, Self::Number) | (Self::Number, Self::Integer) => Self::Integer,
            (Self::String, formatted @ (Self::Timestamp | Self::Date))
            | (formatted @ (Self::Timestamp | Self::Date), Self::String) => formatted,
            (Self::List(left), Self::List(right)) => {
                Self::List(Box::new(left.intersection(*right)))
            }
            (Self::Map(left), Self::Map(right)) => Self::Map(Box::new(left.intersection(*right))),
            (Self::Struct(left), Self::Struct(right)) => {
                Self::Struct(merge_properties(left, right, Self::intersection))
            }
            _ => Self::Json,
        }
    }

    /// Returns the shape of one JSON value, as `const` and `enum` give it.
    fn of_value(value: &Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(_) => Self::Boolean,
            Value::Number(number) if number.is_f64() => Self::Number,
            Value::Number(_) => Self::Integer,
            Value::String(_) => Self::String,
            Value::Array(_) | Value::Object(_) => Self::Json,
        }
    }
}

/// Returns the properties of both structs, merging the shapes of a property that both hold.
fn merge_properties(
    mut left: BTreeMap<String, Shape>,
    right: BTreeMap<String, Shape>,
    merge: fn(Shape, Shape) -> Shape,
) -> BTreeMap<String, Shape> {
    for (name, shape) in right {
        let merged = match left.remove(&name) {
            Some(existing) => merge(existing, shape),
            None => shape,
        };
        _ = left.insert(name, merged);
    }
    left
}

/// Finds the shape of a part of a schema, following each local `$ref`.
struct Resolver<'a> {
    root: &'a Value,

    /// The references that the resolver is following, to stop at a recursive one.
    following: Vec<String>,

    /// Up to draft 7, the keywords beside a `$ref` do not apply.
    ref_replaces_siblings: bool,
}

impl<'a> Resolver<'a> {
    fn new(root: &'a Value) -> Self {
        let ref_replaces_siblings =
            root.get("$schema")
                .and_then(Value::as_str)
                .is_some_and(|dialect| {
                    ["draft-04", "draft-06", "draft-07"]
                        .iter()
                        .any(|draft| dialect.contains(draft))
                });

        // The resolver starts in the root, so a `$ref` of `#` recurses.
        Self {
            root,
            following: vec![String::from("#")],
            ref_replaces_siblings,
        }
    }

    fn shape(&mut self, schema: &'a Value) -> Shape {
        let Value::Object(keywords) = schema else {
            // A boolean schema: `true` accepts any value, and `false` accepts none.
            return Shape::Any;
        };

        let mut shapes = Vec::new();

        if let Some(reference) = keywords.get("$ref").and_then(Value::as_str) {
            shapes.push(self.reference(reference));
            if self.ref_replaces_siblings {
                return shapes.remove(0);
            }
        }

        if let Some(types) = keywords.get("type") {
            shapes.push(self.types(keywords, types));
        } else if ["properties", "additionalProperties", "patternProperties"]
            .iter()
            .any(|keyword| keywords.contains_key(*keyword))
        {
            shapes.push(self.object(keywords));
        } else if ["items", "prefixItems"]
            .iter()
            .any(|keyword| keywords.contains_key(*keyword))
        {
            shapes.push(self.array(keywords));
        }

        if let Some(value) = keywords.get("const") {
            shapes.push(Shape::of_value(value));
        }

        if let Some(values) = keywords.get("enum").and_then(Value::as_array) {
            shapes.push(
                values
                    .iter()
                    .map(Shape::of_value)
                    .reduce(Shape::union)
                    .unwrap_or(Shape::Any),
            );
        }

        if let Some(schemas) = keywords.get("allOf").and_then(Value::as_array) {
            for schema in schemas {
                let shape = self.shape(schema);
                shapes.push(shape);
            }
        }

        for keyword in ["anyOf", "oneOf"] {
            if let Some(schemas) = keywords.get(keyword).and_then(Value::as_array) {
                shapes.push(self.union(schemas.iter()));
            }
        }

        // The branches of a conditional and each dependent schema can add properties. Each
        // applies to some values only, so a property that one of them adds is optional, as every
        // property is.
        let branches = ["then", "else"]
            .iter()
            .filter_map(|keyword| keywords.get(*keyword))
            .collect::<Vec<_>>();
        if !branches.is_empty() {
            shapes.push(self.union(branches.into_iter()));
        }

        if let Some(schemas) = keywords.get("dependentSchemas").and_then(Value::as_object) {
            for schema in schemas.values() {
                let shape = self.shape(schema);
                shapes.push(shape);
            }
        }

        shapes.into_iter().fold(Shape::Any, Shape::intersection)
    }

    fn union(&mut self, schemas: impl Iterator<Item = &'a Value>) -> Shape {
        schemas
            .map(|schema| self.shape(schema))
            .reduce(Shape::union)
            .unwrap_or(Shape::Any)
    }

    fn types(&mut self, keywords: &'a serde_json::Map<String, Value>, types: &Value) -> Shape {
        let mut shape_of_type = |name: &str| match name {
            "null" => Shape::Null,
            "boolean" => Shape::Boolean,
            "integer" => Shape::Integer,
            "number" => Shape::Number,
            "string" => match keywords.get("format").and_then(Value::as_str) {
                Some("date-time") => Shape::Timestamp,
                Some("date") => Shape::Date,
                _ => Shape::String,
            },
            "object" => self.object(keywords),
            "array" => self.array(keywords),
            _ => Shape::Json,
        };

        match types {
            Value::String(name) => shape_of_type(name),
            Value::Array(names) => names
                .iter()
                .filter_map(Value::as_str)
                .map(shape_of_type)
                .reduce(Shape::union)
                .unwrap_or(Shape::Any),
            _ => Shape::Json,
        }
    }

    fn object(&mut self, keywords: &'a serde_json::Map<String, Value>) -> Shape {
        let allows = |keyword: &str| {
            keywords
                .get(keyword)
                .is_some_and(|schema| schema != &Value::Bool(false))
        };

        let properties = keywords
            .get("properties")
            .and_then(Value::as_object)
            .map(|properties| {
                properties
                    .iter()
                    .map(|(name, schema)| (name.to_owned(), self.shape(schema)))
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();

        let undeclared_keys = keywords.contains_key("patternProperties")
            || allows("additionalProperties")
            || allows("unevaluatedProperties");

        match keywords.get("additionalProperties") {
            // An object that holds only keys that the schema does not name, each with a value of
            // one schema, is a map.
            Some(additional)
                if properties.is_empty() && !keywords.contains_key("patternProperties") =>
            {
                if additional == &Value::Bool(false) {
                    Shape::Struct(properties)
                } else {
                    Shape::Map(Box::new(self.shape(additional)))
                }
            }

            // A struct holds only the properties that the schema names, so it would drop the
            // other keys. A column of JSON text keeps them.
            _ if undeclared_keys => Shape::Json,

            _ => Shape::Struct(properties),
        }
    }

    fn array(&mut self, keywords: &'a serde_json::Map<String, Value>) -> Shape {
        // Each item of a tuple has a schema of its own, which can declare a type of its own.
        if keywords.contains_key("prefixItems")
            || keywords.get("items").is_some_and(Value::is_array)
        {
            return Shape::Json;
        }

        Shape::List(Box::new(
            keywords
                .get("items")
                .map_or(Shape::Any, |items| self.shape(items)),
        ))
    }

    /// Returns the shape of the schema that a `$ref` names.
    ///
    /// The resolver follows a reference into the same schema only. A reference to another
    /// document, or one that it is already following, is JSON text.
    fn reference(&mut self, reference: &str) -> Shape {
        if self
            .following
            .iter()
            .any(|following| following == reference)
        {
            debug!(recursive = reference);
            return Shape::Json;
        }

        let Some(target) = self.target(reference) else {
            debug!(unresolved = reference);
            return Shape::Json;
        };

        self.following.push(reference.to_owned());
        let shape = self.shape(target);
        _ = self.following.pop();
        shape
    }

    fn target(&self, reference: &str) -> Option<&'a Value> {
        let fragment = reference.strip_prefix('#')?;

        if fragment.is_empty() {
            Some(self.root)
        } else if fragment.starts_with('/') {
            self.root.pointer(fragment)
        } else {
            anchor(self.root, fragment)
        }
    }
}

/// Returns the subschema that `$anchor`, or a draft 7 `$id` of `#name`, names `name`.
fn anchor<'a>(schema: &'a Value, name: &str) -> Option<&'a Value> {
    match schema {
        Value::Object(keywords) => {
            let names_it = keywords.get("$anchor").and_then(Value::as_str) == Some(name)
                || keywords
                    .get("$id")
                    .and_then(Value::as_str)
                    .and_then(|id| id.strip_prefix('#'))
                    == Some(name);

            if names_it {
                Some(schema)
            } else {
                keywords.values().find_map(|nested| anchor(nested, name))
            }
        }
        Value::Array(schemas) => schemas.iter().find_map(|nested| anchor(nested, name)),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
