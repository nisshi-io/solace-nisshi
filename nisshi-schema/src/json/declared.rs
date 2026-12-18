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

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use arrow::datatypes::{DataType, Field, FieldRef, Fields, TimeUnit};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::Value;
use tracing::debug;

use crate::{ARROW_LIST_FIELD_NAME, Error, Result};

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

/// The shapes of a JSON schema topic's metadata, key and value, which the resolver finds once for
/// the columns of every lake.
#[derive(Clone, Debug)]
pub(crate) struct Shapes {
    meta: Shape,
    key: Option<Shape>,
    value: Option<Shape>,
}

impl Shapes {
    /// Returns the shapes of the record's metadata, and of the key and the value that the topic
    /// has a schema for.
    ///
    /// Returns [`Error::InvalidJsonSchema`] for a schema whose columns would take the resolver
    /// past [`MAX_WORK`] or [`MAX_DEPTH`].
    pub(crate) fn of(key: Option<&Value>, value: Option<&Value>) -> Result<Self> {
        let meta = serde_json::from_slice::<Value>(include_bytes!("../meta.json"))?;

        let resolve = |message_kind: MessageKind, schema: &Value| {
            Resolver::resolve(schema).map_err(|reason| Error::InvalidJsonSchema {
                message_kind: message_kind.as_ref().to_owned(),
                reason,
            })
        };

        Ok(Self {
            meta: resolve(MessageKind::Meta, &meta)?,
            key: key.map(|key| resolve(MessageKind::Key, key)).transpose()?,
            value: value
                .map(|value| resolve(MessageKind::Value, value))
                .transpose()?,
        })
    }
}

/// The columns of a JSON schema topic's table in each lake.
#[derive(Debug)]
pub(crate) struct LakeColumns {
    /// The columns in Delta and in Parquet files.
    pub(crate) columns: Columns,

    /// The columns in Iceberg. They differ only in the name of the UTC time zone of a
    /// `date-time` column.
    #[cfg(feature = "iceberg")]
    pub(crate) iceberg_columns: Columns,
}

impl LakeColumns {
    /// Returns the columns of a topic whose key and value have the given schemas.
    ///
    /// Returns [`Error::InvalidJsonSchema`] for a schema whose columns would take the resolver
    /// past [`MAX_WORK`] or [`MAX_DEPTH`].
    pub(crate) fn declared(key: Option<&Value>, value: Option<&Value>) -> Result<Self> {
        let shapes = Shapes::of(key, value)?;

        Ok(Self {
            columns: Columns::declared(&shapes, UTC),
            #[cfg(feature = "iceberg")]
            iceberg_columns: Columns::declared(&shapes, ICEBERG_UTC),
        })
    }
}

impl Columns {
    /// Returns the columns of the shapes of a record's key and value, after the column of the
    /// record's metadata.
    ///
    /// Field ids count from 1, in the order in which Iceberg numbers the fields of a new table:
    /// every field of a struct before the fields nested in any of them, and so first the columns
    /// themselves. Iceberg keeps none of the ids that a batch gives a new table, so a batch whose
    /// ids follow another order names other fields than the table's.
    ///
    /// A `date-time` column has the given name for the UTC time zone, because each lake accepts
    /// one name only: Delta accepts [`UTC`], and Iceberg's Parquet writer accepts [`ICEBERG_UTC`].
    pub(crate) fn declared(shapes: &Shapes, utc: &'static str) -> Self {
        let mut ids = Declaring::new(utc);

        let meta_id = ids.next();
        let key_id = shapes.key.as_ref().map(|_| ids.next());
        let value_id = shapes.value.as_ref().map(|_| ids.next());

        let meta = Column::new(
            MessageKind::Meta.as_ref(),
            meta_id,
            shapes.meta.clone(),
            &mut ids,
        );
        let key = shapes
            .key
            .clone()
            .zip(key_id)
            .map(|(key, id)| Column::new(MessageKind::Key.as_ref(), id, key, &mut ids));
        let value = shapes
            .value
            .clone()
            .zip(value_id)
            .map(|(value, id)| Column::new(MessageKind::Value.as_ref(), id, value, &mut ids));

        Self { meta, key, value }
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
            Shape::Any | Shape::Null | Shape::Json | Shape::IfObject(_) | Shape::IfArray(_) => {
                (ColumnKind::Json, DataType::Utf8)
            }

            // Neither lake can store a struct without fields.
            Shape::Struct { properties, .. } if properties.is_empty() => {
                (ColumnKind::Json, DataType::Utf8)
            }

            Shape::Struct { properties, .. } => {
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
#[cfg(feature = "iceberg")]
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
    /// The schema supplies no column type: it does not constrain the value, or, as `false` does,
    /// it accepts no value at all.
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

    /// An object of the named properties. An object that is `closed` holds no other property,
    /// and one that is not can hold any other property, with any value.
    Struct {
        properties: BTreeMap<String, Shape>,
        closed: bool,
    },

    Map(Box<Shape>),

    /// A value of any type, of which an object must have the shape. The keywords of an object,
    /// such as `properties`, apply to an object only, so without a `type` they accept any other
    /// value as well.
    IfObject(Box<Shape>),

    /// A value of any type, of which an array must have the shape, as [`Shape::IfObject`]
    /// describes for an object and the keywords of an array, such as `items`.
    IfArray(Box<Shape>),
}

impl Shape {
    /// Returns the number of shapes in this one, itself included, as a measure of the work of
    /// copying or merging it.
    fn size(&self) -> usize {
        match self {
            Self::List(element)
            | Self::Map(element)
            | Self::IfObject(element)
            | Self::IfArray(element) => 1 + element.size(),
            Self::Struct { properties, .. } => {
                1 + properties.values().map(Self::size).sum::<usize>()
            }
            _ => 1,
        }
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
            (
                Self::Struct {
                    properties: left,
                    closed: left_closed,
                },
                Self::Struct {
                    properties: right,
                    closed: right_closed,
                },
            ) => Self::Struct {
                properties: union_properties(left, left_closed, right, right_closed),
                closed: left_closed && right_closed,
            },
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
            (
                Self::Struct {
                    properties: left,
                    closed: left_closed,
                },
                Self::Struct {
                    properties: right,
                    closed: right_closed,
                },
            ) => Self::Struct {
                properties: intersect_properties(left, right),
                closed: left_closed || right_closed,
            },
            (Self::IfObject(left), Self::IfObject(right)) => {
                Self::IfObject(Box::new(left.intersection(*right)))
            }
            (Self::IfArray(left), Self::IfArray(right)) => {
                Self::IfArray(Box::new(left.intersection(*right)))
            }
            (Self::IfObject(object), other @ (Self::Struct { .. } | Self::Map(_)))
            | (other @ (Self::Struct { .. } | Self::Map(_)), Self::IfObject(object)) => {
                object.intersection(other)
            }
            (Self::IfArray(array), other @ Self::List(_))
            | (other @ Self::List(_), Self::IfArray(array)) => array.intersection(other),

            (Self::IfObject(_), Self::IfArray(_)) | (Self::IfArray(_), Self::IfObject(_)) => {
                Self::Json
            }

            // The keywords of an object do not apply to a value of another type, nor those of an
            // array.
            (Self::IfObject(_) | Self::IfArray(_), other)
            | (other, Self::IfObject(_) | Self::IfArray(_)) => other,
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

/// Returns the properties of an object valid for one of two structs.
///
/// A property that only one struct declares can hold any value in the other unless that one is
/// closed, so its shape is then [`Shape::Any`].
fn union_properties(
    mut left: BTreeMap<String, Shape>,
    left_closed: bool,
    mut right: BTreeMap<String, Shape>,
    right_closed: bool,
) -> BTreeMap<String, Shape> {
    let names = left
        .keys()
        .chain(right.keys())
        .cloned()
        .collect::<BTreeSet<_>>();

    names
        .into_iter()
        .map(|name| {
            let shape = match (left.remove(&name), right.remove(&name)) {
                (Some(left), Some(right)) => left.union(right),
                (Some(shape), None) if right_closed => shape,
                (None, Some(shape)) if left_closed => shape,
                _ => Shape::Any,
            };
            (name, shape)
        })
        .collect()
}

/// Returns the properties of an object valid for both of two structs.
///
/// The function walks the smaller of the two maps and merges it into the larger one, so a merge
/// costs the size of the smaller struct. The order of the two does not change the result,
/// because [`Shape::intersection`] is symmetric.
fn intersect_properties(
    left: BTreeMap<String, Shape>,
    right: BTreeMap<String, Shape>,
) -> BTreeMap<String, Shape> {
    let (mut larger, smaller) = if left.len() < right.len() {
        (right, left)
    } else {
        (left, right)
    };

    for (name, shape) in smaller {
        let merged = match larger.remove(&name) {
            Some(existing) => existing.intersection(shape),
            None => shape,
        };
        _ = larger.insert(name, merged);
    }
    larger
}

/// A draft of JSON Schema, in the order of their publication.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Draft {
    Draft4,
    Draft6,
    Draft7,
    Draft201909,
    Draft202012,
}

impl Draft {
    /// Returns the draft that a schema's `$schema` selects, as the validator selects it: the
    /// latest draft for a schema without one.
    fn of(schema: &Value) -> Self {
        let dialect = schema.get("$schema").and_then(Value::as_str);

        [
            ("draft-04", Self::Draft4),
            ("draft-06", Self::Draft6),
            ("draft-07", Self::Draft7),
            ("2019-09", Self::Draft201909),
        ]
        .into_iter()
        .find_map(|(name, draft)| {
            dialect
                .is_some_and(|dialect| dialect.contains(name))
                .then_some(draft)
        })
        .unwrap_or(Self::Draft202012)
    }

    /// Returns the keyword that gives a schema a base URI: draft 4 names it `id`.
    fn id_keyword(self) -> &'static str {
        if self == Self::Draft4 { "id" } else { "$id" }
    }
}

/// The keywords whose value is a schema.
const SCHEMA_KEYWORDS: [&str; 12] = [
    "additionalItems",
    "additionalProperties",
    "contains",
    "contentSchema",
    "else",
    "if",
    "items",
    "not",
    "propertyNames",
    "then",
    "unevaluatedItems",
    "unevaluatedProperties",
];

/// The keywords whose value is an array of schemas.
const SCHEMA_LIST_KEYWORDS: [&str; 4] = ["allOf", "anyOf", "oneOf", "prefixItems"];

/// The keywords whose value maps names to schemas.
const SCHEMA_MAP_KEYWORDS: [&str; 6] = [
    "$defs",
    "definitions",
    "dependencies",
    "dependentSchemas",
    "patternProperties",
    "properties",
];

/// Returns the subschemas of a schema: the values of its keywords that are schemas, and not
/// those of keywords such as `default`, `enum` or `examples`, which only look like schemas. A
/// draft 7 `items` array is a list of schemas, and a `dependencies` entry that lists names is
/// not a schema.
fn subschemas<'a>(
    keywords: &'a serde_json::Map<String, Value>,
) -> impl Iterator<Item = &'a Value> + use<'a> {
    let single = SCHEMA_KEYWORDS
        .iter()
        .filter_map(|keyword| keywords.get(*keyword))
        .flat_map(|schema| match schema {
            Value::Array(schemas) => schemas.iter().collect::<Vec<_>>(),
            schema => vec![schema],
        });
    let lists = SCHEMA_LIST_KEYWORDS
        .iter()
        .filter_map(|keyword| keywords.get(*keyword).and_then(Value::as_array))
        .flatten();
    let maps = SCHEMA_MAP_KEYWORDS
        .iter()
        .filter_map(|keyword| keywords.get(*keyword).and_then(Value::as_object))
        .flat_map(serde_json::Map::values);

    single
        .chain(lists)
        .chain(maps)
        .filter(|schema| schema.is_object())
}

/// The most work that the resolver does for one schema. Each subschema that it visits counts
/// one, so a definition counts once for each `$ref` that reaches it, and each shape that it
/// copies or merges counts its size. A schema that reuses a definition in sibling properties,
/// which reuse another, would otherwise declare a number of columns that grows exponentially
/// with its size, and many object alternatives would merge a number of properties that grows
/// with the square of their number.
const MAX_WORK: usize = 100_000;

/// The deepest that the resolver nests while it follows a schema, so that a long chain of
/// references can't exhaust the stack.
const MAX_DEPTH: usize = 128;

/// A limit at which the resolver stops.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Limit {
    /// [`MAX_WORK`].
    Work,

    /// [`MAX_DEPTH`].
    Depth,
}

/// Finds the shape of a part of a schema, following each local `$ref`.
struct Resolver<'a> {
    root: &'a Value,

    /// The draft that the root's `$schema` selects.
    draft: Draft,

    /// The schema resources that the resolver is in, innermost last. A subschema with an `$id`
    /// starts a resource, and a fragment of a `$ref` in it resolves within that resource.
    resources: Vec<&'a Value>,

    /// The references that the resolver is following, each with the resource that it resolves
    /// in, to stop at a recursive one.
    following: Vec<(*const Value, String)>,

    /// The anchors of each schema resource that a `$ref` has searched, by name, so that the
    /// resolver walks a resource for its anchors once.
    anchors: HashMap<*const Value, HashMap<&'a str, &'a Value>>,

    /// The work that the resolver has done, out of [`MAX_WORK`].
    work: usize,

    /// How deep the resolver is, out of [`MAX_DEPTH`].
    depth: usize,

    /// The limit at which the resolver stopped, if it did.
    exceeded: Option<Limit>,

    /// The `$dynamicRef`s and `$recursiveRef`s that the resolver has met, and not followed.
    dynamic_references: usize,
}

impl<'a> Resolver<'a> {
    /// Returns the shape of the values that the schema accepts, or the reason that the resolver
    /// stopped, at [`MAX_WORK`] or [`MAX_DEPTH`]. A `$ref` resolves against `schema`, as the
    /// validator resolves it.
    fn resolve(schema: &'a Value) -> Result<Shape, String> {
        // The resolver starts in the root, so a `$ref` of `#` recurses.
        let mut resolver = Self {
            root: schema,
            draft: Draft::of(schema),
            resources: vec![schema],
            following: vec![(std::ptr::from_ref(schema), String::from("#"))],
            anchors: HashMap::new(),
            work: 0,
            depth: 0,
            exceeded: None,
            dynamic_references: 0,
        };

        let shape = resolver.shape(schema);

        match resolver.exceeded {
            None => Ok(shape),
            Some(Limit::Work) => Err(format!(
                "declaring its columns takes more than {MAX_WORK} units of work: one for each \
                 subschema that it visits, and the size of each shape that it copies or merges"
            )),
            Some(Limit::Depth) => Err(format!(
                "declaring its columns nests more than {MAX_DEPTH} deep"
            )),
        }
    }

    /// Counts `work` more toward [`MAX_WORK`], for the shapes that a conditional, a dependent
    /// schema or an `anyOf` or `oneOf` alternative copies and merges. The intersection of `allOf`
    /// needs no charge, because it walks only the smaller of the two shapes, and the resolver has
    /// already counted each subschema of that shape.
    fn charge(&mut self, work: usize) {
        self.work = self.work.saturating_add(work);
        if self.work > MAX_WORK {
            self.exceeded = self.exceeded.or(Some(Limit::Work));
        }
    }

    fn shape(&mut self, schema: &'a Value) -> Shape {
        self.charge(1);
        if self.depth >= MAX_DEPTH {
            self.exceeded = self.exceeded.or(Some(Limit::Depth));
        }
        if self.exceeded.is_some() {
            return Shape::Json;
        }

        let Value::Object(keywords) = schema else {
            // A boolean schema: `true` accepts any value, and `false` accepts none.
            return Shape::Any;
        };

        // The root is the outermost resource, whatever its `$id`.
        let starts_resource = !std::ptr::eq(schema, self.root) && self.starts_resource(schema);

        // The validator reads the keywords of a resource as the draft that the resource's own
        // `$schema` names, and the resolver reads every keyword as the root's draft. So a
        // resource of another draft is JSON text, which holds any value that the resource
        // accepts. Mixed drafts are rare, and reading each resource as its own draft would change
        // how the resolver finds resources, anchors and the keywords beside a `$ref`.
        if starts_resource && keywords.contains_key("$schema") && Draft::of(schema) != self.draft {
            return Shape::Json;
        }

        self.depth += 1;
        if starts_resource {
            self.resources.push(schema);
        }

        let shape = self.keywords(keywords);

        if starts_resource {
            _ = self.resources.pop();
        }
        self.depth -= 1;

        shape
    }

    fn keywords(&mut self, keywords: &'a serde_json::Map<String, Value>) -> Shape {
        let dynamic_before = self.dynamic_references;
        if self.draft >= Draft::Draft201909
            && ["$dynamicRef", "$recursiveRef"]
                .iter()
                .any(|keyword| keywords.contains_key(*keyword))
        {
            self.dynamic_references += 1;
        }

        let mut shapes = Vec::new();

        if let Some(reference) = keywords.get("$ref").and_then(Value::as_str) {
            let shape = self.reference(reference);

            // Up to draft 7, the keywords beside a `$ref` do not apply.
            if self.draft <= Draft::Draft7 {
                return shape;
            }
            shapes.push(shape);
        }

        if let Some(types) = keywords.get("type") {
            shapes.push(self.types(keywords, types));
        } else if ["properties", "additionalProperties", "patternProperties"]
            .iter()
            .any(|keyword| keywords.contains_key(*keyword))
        {
            shapes.push(Shape::IfObject(Box::new(self.object(keywords))));
        } else if ["items", "prefixItems"]
            .iter()
            .any(|keyword| keywords.contains_key(*keyword))
        {
            shapes.push(Shape::IfArray(Box::new(self.array(keywords))));
        }

        if self.draft >= Draft::Draft6
            && let Some(value) = keywords.get("const")
        {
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

        let mut shape = shapes.into_iter().fold(Shape::Any, Shape::intersection);

        // A conditional branch, and a dependent schema, apply to some values only. So each can
        // add properties, but can't narrow the shape of a value that it does not apply to: the
        // shape is that of a value that either meets the condition and the branch, or does not.
        // A value that meets the condition also meets `if`, whose properties the validator then
        // counts as evaluated, for `unevaluatedProperties`.
        if self.draft >= Draft::Draft7
            && let Some(condition) = keywords.get("if")
        {
            let met = self.shape(condition);
            let then = keywords.get("then").map(|then| self.shape(then));
            let otherwise = keywords.get("else").map(|otherwise| self.shape(otherwise));

            self.charge(2 * shape.size());
            if self.exceeded.is_none() {
                let otherwise = otherwise.map_or_else(
                    || shape.to_owned(),
                    |otherwise| shape.to_owned().intersection(otherwise),
                );
                let then = then
                    .into_iter()
                    .fold(shape.intersection(met), Shape::intersection);
                shape = then.union(otherwise);
            }
        }

        for dependent in self.dependent_schemas(keywords) {
            let dependent = self.shape(dependent);
            self.charge(shape.size());
            if self.exceeded.is_some() {
                break;
            }
            shape = shape.to_owned().intersection(dependent).union(shape);
        }

        // Since draft 2019-09, `unevaluatedProperties` applies to the properties that no other
        // keyword of the schema evaluates, those of `allOf` and the other applicators included.
        if self.draft >= Draft::Draft201909
            && let Some(unevaluated) = keywords.get("unevaluatedProperties")
            && let Shape::Struct { properties, .. } = shape
        {
            // The resolver does not follow a `$dynamicRef` or a `$recursiveRef`, so it can't tell
            // which properties one of them evaluates.
            let follows_every_reference = self.dynamic_references == dynamic_before;
            shape = if unevaluated == &Value::Bool(false) && follows_every_reference {
                Shape::Struct {
                    properties,
                    closed: true,
                }
            } else {
                // A struct holds only the properties that the schema names, so it would drop
                // the other keys. A column of JSON text keeps them.
                Shape::Json
            };
        }

        shape
    }

    /// Returns the schemas that apply to an object when it has a given property: those of
    /// `dependencies` that are schemas, and since draft 2019-09 those of `dependentSchemas`. The
    /// validator applies `dependencies` in every draft, although draft 2019-09 split it in two.
    fn dependent_schemas(
        &self,
        keywords: &'a serde_json::Map<String, Value>,
    ) -> impl Iterator<Item = &'a Value> + use<'a> {
        let dependent_schemas = (self.draft >= Draft::Draft201909)
            .then(|| keywords.get("dependentSchemas"))
            .flatten();

        [keywords.get("dependencies"), dependent_schemas]
            .into_iter()
            .flatten()
            .filter_map(Value::as_object)
            .flat_map(|dependents| dependents.values())
            .filter(|dependent| !dependent.is_array())
    }

    fn union(&mut self, schemas: impl Iterator<Item = &'a Value>) -> Shape {
        let mut union: Option<Shape> = None;

        for schema in schemas {
            let shape = self.shape(schema);
            union = Some(match union {
                None => shape,
                Some(union) => {
                    // A merge of two structs builds a new struct of the properties of both, so
                    // each merge counts the size of both shapes.
                    self.charge(union.size() + shape.size());
                    if self.exceeded.is_some() {
                        return Shape::Json;
                    }
                    Shape::union(union, shape)
                }
            });
        }

        union.unwrap_or(Shape::Any)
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

        match keywords.get("additionalProperties") {
            _ if keywords.contains_key("patternProperties") => Shape::Json,

            Some(additional) if additional == &Value::Bool(false) => Shape::Struct {
                properties,
                closed: true,
            },

            // An object that holds only keys that the schema does not name, each with a value of
            // one schema, is a map.
            Some(additional) if properties.is_empty() => {
                Shape::Map(Box::new(self.shape(additional)))
            }

            // A struct holds only the properties that the schema names, so it would drop the
            // other keys. A column of JSON text keeps them.
            Some(_) => Shape::Json,

            None => Shape::Struct {
                properties,
                closed: false,
            },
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
    /// The resolver follows a fragment within the schema resource that the `$ref` is in. A
    /// reference to another document, one that it is already following, or a pointer through a
    /// nested resource, is JSON text.
    fn reference(&mut self, reference: &str) -> Shape {
        let resource = self.resource();
        let following = (std::ptr::from_ref(resource), reference.to_owned());

        if self.following.contains(&following) {
            debug!(recursive = reference);
            return Shape::Json;
        }

        let Some(target) = self.target(resource, reference) else {
            debug!(unresolved = reference);
            return Shape::Json;
        };

        self.following.push(following);
        let shape = self.shape(target);
        _ = self.following.pop();
        shape
    }

    /// Returns the innermost schema resource that the resolver is in.
    fn resource(&self) -> &'a Value {
        self.resources.last().copied().unwrap_or(self.root)
    }

    fn target(&mut self, resource: &'a Value, reference: &str) -> Option<&'a Value> {
        let fragment = reference.strip_prefix('#')?;

        if fragment.is_empty() {
            Some(resource)
        } else if let Some(pointer) = fragment.strip_prefix('/') {
            self.pointer(resource, pointer)
        } else {
            self.anchor(resource, fragment)
        }
    }

    /// Returns the subschema at the JSON pointer within `resource`, or `None` if the pointer
    /// passes through a nested resource, whose own `$ref`s resolve within it.
    ///
    /// The pointer is the fragment of a URI, so it is percent-encoded. The resolver decodes it
    /// before it splits it into tokens, as the validator does, so that both find the same
    /// subschema. A pointer that does not decode to UTF-8 names nothing.
    fn pointer(&self, resource: &'a Value, pointer: &str) -> Option<&'a Value> {
        let pointer = percent_encoding::percent_decode_str(pointer)
            .decode_utf8()
            .ok()?;
        let mut target = resource;

        for (index, token) in pointer.split('/').enumerate() {
            if index > 0 && self.starts_resource(target) {
                return None;
            }

            let token = token.replace("~1", "/").replace("~0", "~");
            target = match target {
                Value::Object(keywords) => keywords.get(&token)?,
                Value::Array(items) => items.get(token.parse::<usize>().ok()?)?,
                _ => return None,
            };
        }

        Some(target)
    }

    /// Returns the subschema of `resource` that an anchor names `name`: since draft 2019-09
    /// `$anchor`, and in drafts 6 and 7 an `$id` of `#name` (draft 4: `id`). The search does not
    /// enter a nested resource, whose anchors are its own.
    fn anchor(&mut self, resource: &'a Value, name: &str) -> Option<&'a Value> {
        let key = std::ptr::from_ref(resource);
        if !self.anchors.contains_key(&key) {
            let anchors = self.anchors_of(resource);
            _ = self.anchors.insert(key, anchors);
        }
        self.anchors.get(&key)?.get(name).copied()
    }

    /// Returns the subschemas of `resource` that anchors name, by name. The walk counts one
    /// toward [`MAX_WORK`] for each subschema that it visits, and stops at the limit.
    ///
    /// When two subschemas have the same anchor, the first that the walk visits keeps the name.
    fn anchors_of(&mut self, resource: &'a Value) -> HashMap<&'a str, &'a Value> {
        let mut anchors = HashMap::new();
        let mut pending = vec![resource];

        while let Some(schema) = pending.pop() {
            self.charge(1);
            if self.exceeded.is_some() {
                break;
            }

            if let Value::Object(keywords) = schema {
                if let Some(name) = self.anchor_name(keywords) {
                    _ = anchors.entry(name).or_insert(schema);
                }
                pending.extend(subschemas(keywords).filter(|nested| !self.starts_resource(nested)));
            }
        }
        anchors
    }

    /// Returns the name of the anchor that a schema declares, if it declares one.
    fn anchor_name(&self, keywords: &'a serde_json::Map<String, Value>) -> Option<&'a str> {
        if self.draft >= Draft::Draft201909 {
            keywords.get("$anchor").and_then(Value::as_str)
        } else {
            keywords
                .get(self.draft.id_keyword())
                .and_then(Value::as_str)
                .and_then(|id| id.strip_prefix('#'))
        }
    }

    /// Returns whether the subschema has a base URI of its own, and so starts a schema resource.
    ///
    /// Up to draft 7, a `$ref` replaces the keywords beside it, its `$id` included, so a schema
    /// with a `$ref` starts no resource, and the `$ref` resolves in the enclosing one.
    fn starts_resource(&self, schema: &Value) -> bool {
        if self.draft <= Draft::Draft7 && schema.get("$ref").is_some() {
            return false;
        }

        schema
            .get(self.draft.id_keyword())
            .and_then(Value::as_str)
            .is_some_and(|id| !id.starts_with('#'))
    }
}

#[cfg(test)]
mod tests;
