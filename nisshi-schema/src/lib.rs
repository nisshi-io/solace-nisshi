// Copyright (c) Solace Corporation
//
// Contributors outside Solace:
//   Enwei Jiao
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

#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]
//! Schema
//!
//! Schema includes the following:
//! - Validation of Kafka messages with an AVRO, JSON or Protobuf schema

use std::{
    collections::BTreeMap,
    env::{self},
    fmt::{self, Display, Formatter},
    io, mem,
    num::TryFromIntError,
    result,
    str::FromStr,
    string::FromUtf8Error,
    sync::{Arc, LazyLock, Mutex, PoisonError},
    time::{Duration, SystemTime},
};

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
use arrow::{datatypes::DataType, error::ArrowError, record_batch::RecordBatch};

use bytes::Bytes;

#[cfg(any(feature = "iceberg", feature = "delta"))]
use datafusion::error::DataFusionError;

#[cfg(feature = "delta")]
use deltalake::DeltaTableError;

use governor::InsufficientCapacity;

#[cfg(feature = "iceberg")]
use iceberg::spec::DataFileBuilderError;

use jsonschema::ValidationError;
use object_store::{
    DynObjectStore, ObjectStore, ObjectStoreExt, aws::AmazonS3Builder, local::LocalFileSystem,
    memory::InMemory, path::Path,
};
use opentelemetry::{
    InstrumentationScope, KeyValue, global,
    metrics::{Counter, Histogram, Meter},
};
use opentelemetry_semantic_conventions::SCHEMA_URL;

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
use parquet::errors::ParquetError;

use nisshi_sans_io::{ErrorCode, record::inflated::Batch};
use rhai::EvalAltResult;
use serde_json::Value;
use tokio::time::Instant;
use tracing::{debug, instrument, warn};
use tracing_subscriber::filter::ParseError;
use url::Url;

pub mod avro;
pub mod json;
pub mod lake;
pub mod proto;

#[cfg(feature = "delta")]
pub(crate) mod sql;

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
pub(crate) const ARROW_LIST_FIELD_NAME: &str = "element";

/// Error
#[derive(thiserror::Error, Debug)]
pub enum Error {
    Anyhow(#[from] anyhow::Error),

    Api(ErrorCode),

    /// A produce fails with `error_code`, and its response carries `message`, which tells the
    /// producer how to send the batch so that the broker accepts it.
    Rejected {
        error_code: ErrorCode,
        message: String,
    },

    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    Arrow(#[from] ArrowError),

    Avro(Box<apache_avro::Error>),

    /// An Avro record failed to read or write against its schema. This holds
    /// no detail, because the `apache_avro` error raised for a record writes
    /// the record's values into its message.
    AvroRecord,

    /// Holds the kind of the value, not the value, so that logging the error
    /// doesn't log record data.
    AvroToJson(apache_avro::schema::SchemaKind),

    BadDowncast {
        field: String,
    },

    EvalAlt(#[from] Box<EvalAltResult>),

    BuilderExhausted,

    ChronoParse(#[from] chrono::ParseError),

    #[cfg(feature = "iceberg")]
    DataFileBuilder(#[from] DataFileBuilderError),

    #[cfg(any(feature = "iceberg", feature = "delta"))]
    DataFusion(Box<DataFusionError>),

    #[cfg(feature = "delta")]
    DeltaTable(Box<DeltaTableError>),

    /// A batch holds a column with a type that differs from the column's type in the lake's
    /// table. `column` is the column's path, such as `value.score`, and `table` and `batch` are
    /// the two types, in the lake's own names for them.
    ///
    /// An Iceberg table also refuses a batch whose fields differ from its own in name or in
    /// order. Then `table` and `batch` each describe the field that holds the position, as
    /// `name: type`, or are `no field`.
    ColumnTypeMismatch {
        column: String,
        table: String,
        batch: String,
    },

    Downcast,

    /// The Arrow arrays of a batch would hold more than `limit` values, null slots included.
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    TooManyArrowValues {
        limit: usize,
    },

    FromUtf8(#[from] FromUtf8Error),

    #[cfg(feature = "iceberg")]
    Iceberg(Box<::iceberg::Error>),

    /// Holds the kind of the value, not the value, as [`Error::AvroToJson`]
    /// does.
    InvalidValue(apache_avro::schema::SchemaKind),

    /// The JSON schema of a record's key or value does not compile.
    InvalidJsonSchema {
        /// The part of the record that the schema describes: `key` or `value`.
        message_kind: String,
        reason: String,
    },

    InsufficientCapacity(#[from] InsufficientCapacity),

    Io(#[from] io::Error),

    /// Holds the kind of the JSON value, not the value, as
    /// [`Error::AvroToJson`] does.
    JsonToAvro(Box<apache_avro::Schema>, &'static str),

    JsonToAvroFieldNotFound {
        schema: Box<apache_avro::Schema>,
        field: String,
    },

    KafkaSansIo(#[from] nisshi_sans_io::Error),

    Message(String),

    ObjectStore(#[from] object_store::Error),

    /// The registry could not read a topic's schema file. The lookups that waited for the read
    /// return the same error.
    SchemaRead(#[source] Arc<object_store::Error>),

    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    Parquet(#[from] ParquetError),

    ParseFilter(#[from] ParseError),

    ParseUrl(#[from] url::ParseError),

    Poison,

    ProtobufJsonMapping(#[from] protobuf_json_mapping::ParseError),

    ProtobufJsonMappingPrint(#[from] protobuf_json_mapping::PrintError),

    Protobuf(#[from] protobuf::Error),

    ProtobufFileDescriptorMissing(Bytes),

    SchemaValidation,

    SerdeJson(#[from] serde_json::Error),

    #[cfg(any(feature = "iceberg", feature = "delta"))]
    SqlParser(#[from] datafusion::logical_expr::sqlparser::parser::ParserError),

    TopicWithoutSchema(String),

    TryFromInt(#[from] TryFromIntError),

    UnsupportedIcebergCatalogUrl(Url),

    UnsupportedLakeHouseUrl(Url),

    UnsupportedSchemaRegistryUrl(Url),

    /// A record holds a value that its column in the lake can't store. `column` is the column's
    /// path, such as `value.order.amount`. The error holds no part of the value.
    #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
    UnstorableValue {
        column: String,
        reason: Unstorable,
    },

    Uuid(#[from] uuid::Error),
}

/// Why a column can't store a value of a record, without the value.
#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unstorable {
    /// An `integer` column holds an `i64`, and the integer is outside its range, -2^63 through
    /// 2^63 - 1.
    IntegerOutOfRange,

    /// A `number` column holds a float, and the float would round the integer, as it rounds
    /// 2^53 + 1 to 2^53.
    RoundedInteger,

    /// The record writes a number that the JSON parser's 64-bit float changes, positive or
    /// negative: an integer that the float rounds, or a fraction that the float rounds to an
    /// integer. An integer written with an exponent is read as the nearest float instead if its
    /// written magnitude is at least 2^63 and the float is outside the range of an `i64`. The
    /// error's column is the side that holds the number.
    InexactNumber,

    /// The value is a `date-time` or a `date` outside the range that its column holds, or a
    /// string that is not one.
    DateTime,

    /// A record holds a key, a value or an object property that no column holds, on a topic
    /// whose lake holds the only copy of its records. The error's column is the side or the
    /// object that holds it.
    Undeclared,

    /// The value is of a JSON kind, such as `string`, that the column, of the Arrow `column` type,
    /// does not hold.
    Kind {
        column: DataType,
        value: &'static str,
    },
}

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
impl Error {
    /// Returns an [`Error::UnstorableValue`] with an empty column path. [`Error::within`] puts the
    /// name of each enclosing column in front as the error passes out of it.
    pub(crate) fn unstorable(reason: Unstorable) -> Self {
        Self::UnstorableValue {
            column: String::new(),
            reason,
        }
    }

    /// Puts `parent` in front of the column path of an [`Error::UnstorableValue`], as the error
    /// passes out of a nested column. The function leaves any other error as it is.
    pub(crate) fn within(self, parent: &str) -> Self {
        match self {
            Self::UnstorableValue { column, reason } => Self::UnstorableValue {
                column: if column.is_empty() {
                    parent.to_owned()
                } else {
                    format!("{parent}.{column}")
                },
                reason,
            },
            other => other,
        }
    }
}

/// The kind of a JSON value, for an error that must not hold the value.
pub(crate) fn json_kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

#[cfg(any(feature = "iceberg", feature = "delta"))]
impl From<DataFusionError> for Error {
    fn from(value: DataFusionError) -> Self {
        Self::DataFusion(Box::new(value))
    }
}

#[cfg(feature = "iceberg")]
impl From<::iceberg::Error> for Error {
    fn from(value: ::iceberg::Error) -> Self {
        Self::Iceberg(Box::new(value))
    }
}

#[cfg(feature = "delta")]
impl From<DeltaTableError> for Error {
    fn from(value: DeltaTableError) -> Self {
        Self::DeltaTable(Box::new(value))
    }
}

impl From<apache_avro::Error> for Error {
    fn from(value: apache_avro::Error) -> Self {
        Self::Avro(Box::new(value))
    }
}

impl<T> From<PoisonError<T>> for Error {
    fn from(_value: PoisonError<T>) -> Self {
        Self::Poison
    }
}

impl From<ValidationError<'_>> for Error {
    fn from(_value: ValidationError<'_>) -> Self {
        Self::SchemaValidation
    }
}

pub type Result<T, E = Error> = result::Result<T, E>;

/// Validate a Batch with a Schema
pub trait Validator {
    fn validate(&self, batch: &Batch) -> Result<()>;
}

/// Represent a Batch in the Arrow columnar data format
#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
trait AsArrow {
    async fn as_arrow(
        &self,
        topic: &str,
        partition: i32,
        batch: &Batch,
        lake_type: lake::LakeHouseType,
    ) -> Result<RecordBatch>;
}

/// Convert a JSON message into a Kafka record
pub trait AsKafkaRecord {
    fn as_kafka_record(&self, value: &Value) -> Result<nisshi_sans_io::record::Builder>;
}

/// Convert a Batch into a JSON value
pub trait AsJsonValue {
    fn as_json_value(&self, batch: &Batch) -> Result<Value>;
}

/// Generate a record
pub trait Generator {
    fn generate(&self) -> Result<nisshi_sans_io::record::Builder>;
}

// Schema
//
// This is wrapper enumeration of the supported schema types
#[derive(Clone, Debug)]
pub enum Schema {
    Avro(Box<avro::Schema>),
    Json(Arc<json::Schema>),
    Proto(Box<proto::Schema>),
}

#[derive(Clone, Debug)]
struct CachedSchema {
    /// When the registry read the schema, on Tokio's monotonic clock, so that a change to the
    /// wall clock does not change the schema's age.
    loaded_at: Instant,
    schema: Schema,
}

impl CachedSchema {
    fn new(schema: Schema) -> Self {
        Self {
            schema,
            loaded_at: Instant::now(),
        }
    }
}

impl AsKafkaRecord for Schema {
    fn as_kafka_record(&self, value: &Value) -> Result<nisshi_sans_io::record::Builder> {
        match self {
            Self::Avro(schema) => schema.as_kafka_record(value),
            Self::Json(schema) => schema.as_kafka_record(value),
            Self::Proto(schema) => schema.as_kafka_record(value),
        }
    }
}

impl Validator for Schema {
    #[instrument(skip(self, batch), ret)]
    fn validate(&self, batch: &Batch) -> Result<()> {
        match self {
            Self::Avro(schema) => schema.validate(batch),
            Self::Json(schema) => schema.validate(batch),
            Self::Proto(schema) => schema.validate(batch),
        }
    }
}

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
impl Schema {
    /// Converts the batch to the columns of the topic's table in the lake of `lake_type`.
    ///
    /// With `sink`, the lake holds the only copy of the records. A JSON Schema topic's conversion
    /// then refuses a record with a key, a value or a property that the schema has no column
    /// for, instead of leaving it out. The conversion of an Avro or a Protobuf topic ignores
    /// `sink`.
    #[instrument(skip(self, batch))]
    async fn as_arrow_for_lake(
        &self,
        topic: &str,
        partition: i32,
        batch: &Batch,
        lake_type: lake::LakeHouseType,
        sink: bool,
    ) -> Result<RecordBatch> {
        match self {
            Self::Avro(schema) => schema.as_arrow(topic, partition, batch, lake_type).await,
            Self::Json(schema) => {
                schema
                    .as_arrow_for_lake(topic, partition, batch, lake_type, sink)
                    .await
            }
            Self::Proto(schema) => schema.as_arrow(topic, partition, batch, lake_type).await,
        }
    }
}

impl AsJsonValue for Schema {
    #[instrument(skip(self, batch))]
    fn as_json_value(&self, batch: &Batch) -> Result<Value> {
        debug!(?batch);

        match self {
            Self::Avro(schema) => schema.as_json_value(batch),
            Self::Json(schema) => schema.as_json_value(batch),
            Self::Proto(schema) => schema.as_json_value(batch),
        }
    }
}

impl Generator for Schema {
    fn generate(&self) -> Result<nisshi_sans_io::record::Builder> {
        match self {
            Schema::Avro(schema) => schema.generate(),
            Schema::Json(schema) => schema.generate(),
            Schema::Proto(schema) => schema.generate(),
        }
    }
}

type SchemaCache = Arc<Mutex<BTreeMap<String, CachedSchema>>>;

/// A topic's load lock, held by the lookup that reads the topic's schema from the store. It
/// guards the result of the last read made under it.
type SchemaLoad = Arc<tokio::sync::Mutex<Option<LastRead>>>;

/// The load lock of each topic that a lookup is reading or waiting to read.
type SchemaLoads = Arc<Mutex<BTreeMap<String, SchemaLoad>>>;

/// What a read of a topic's schema found, and when it finished, so that a lookup that waited for
/// the read can use what it found: a schema, no schema, or a failed read.
#[derive(Clone, Debug)]
struct LastRead {
    finished: Instant,
    found: result::Result<Option<Schema>, Arc<object_store::Error>>,
}

/// A lookup's hold on its topic's entry in [`SchemaLoads`]. When the last lookup that holds an
/// entry drops it, cancellation included, the entry is removed, so the map keeps only the topics
/// that lookups are using.
struct LoadEntry<'a> {
    loads: &'a Mutex<BTreeMap<String, SchemaLoad>>,
    topic: &'a str,
    load: SchemaLoad,
}

impl<'a> LoadEntry<'a> {
    /// Takes a hold on the entry of `topic`, adding the entry if no lookup holds it.
    fn hold(loads: &'a Mutex<BTreeMap<String, SchemaLoad>>, topic: &'a str) -> Result<Self> {
        let load = Arc::clone(loads.lock()?.entry(topic.to_owned()).or_default());
        Ok(Self { loads, topic, load })
    }
}

impl Drop for LoadEntry<'_> {
    fn drop(&mut self) {
        // Every hold is taken and released under the map's lock, so once this hold is released
        // there, a count of one, the map's own reference, means that no other lookup holds the
        // entry.
        if let Ok(mut loads) = self.loads.lock() {
            drop(mem::take(&mut self.load));

            if loads
                .get(self.topic)
                .is_some_and(|load| Arc::strong_count(load) == 1)
            {
                _ = loads.remove(self.topic);
            }
        }
    }
}

/// Returns a copy of `url` with any password component removed.
///
/// Intended for logging or displaying a connection URL (storage,
/// schema registry, lake location, etc.) without leaking a plaintext
/// password from the userinfo component. Only the password is
/// touched: everything else, including any query parameters, passes
/// through unchanged.
///
/// This does not redact a password passed as a query parameter (e.g.
/// `postgres://user@host/db?password=secret`, which `tokio-postgres`
/// accepts): only the userinfo component is covered. Prefer the
/// userinfo form for any URL that flows through this function.
///
/// `url` itself is never mutated: this clones before redacting, so the
/// value actually used to establish a connection is unaffected.
pub fn redact_url(url: &Url) -> Url {
    let mut redacted = url.clone();

    if redacted.password().is_some() {
        let _ = redacted.set_password(None);
    }

    redacted
}

// Schema Registry
#[derive(Clone, Debug)]
pub struct Registry {
    object_store: Arc<DynObjectStore>,
    schemas: SchemaCache,
    loads: SchemaLoads,
    cache_expiry_after: Option<Duration>,

    /// The lake that the broker writes each validated batch to, which
    /// [`Registry::validate_for_lake`] checks the batch against.
    lake: lake::LakeHouseType,
}

impl FromStr for Registry {
    type Err = Error;

    fn from_str(s: &str) -> result::Result<Self, Self::Err> {
        Url::parse(s)
            .map_err(Into::into)
            .and_then(|location| Builder::try_from(&location))
            .map(Into::into)
    }
}

// Schema Registry builder
#[derive(Clone, Debug)]
pub struct Builder {
    object_store: Arc<DynObjectStore>,
    cache_expiry_after: Option<Duration>,
}

impl TryFrom<&Url> for Builder {
    type Error = Error;

    fn try_from(storage: &Url) -> Result<Self, Self::Error> {
        debug!(storage = %redact_url(storage));

        match storage.scheme() {
            "s3" => {
                let bucket_name = storage.host_str().unwrap_or("schema");

                AmazonS3Builder::from_env()
                    .with_bucket_name(bucket_name)
                    .build()
                    .map_err(Into::into)
                    .map(Self::new)
            }

            "file" => {
                let mut path = env::current_dir().inspect(|current_dir| debug!(?current_dir))?;

                if let Some(domain) = storage.domain() {
                    path.push(domain);
                }

                if let Some(relative) = storage.path().strip_prefix("/") {
                    path.push(relative);
                } else {
                    path.push(storage.path());
                }

                debug!(?path);

                LocalFileSystem::new_with_prefix(path)
                    .map_err(Into::into)
                    .map(Self::new)
            }

            "memory" => Ok(Self::new(InMemory::new())),

            _unsupported => Err(Error::UnsupportedSchemaRegistryUrl(redact_url(storage))),
        }
    }
}

impl From<Builder> for Registry {
    fn from(builder: Builder) -> Self {
        Self {
            object_store: builder.object_store,
            schemas: Arc::new(Mutex::new(BTreeMap::new())),
            loads: Arc::new(Mutex::new(BTreeMap::new())),
            cache_expiry_after: builder.cache_expiry_after,
            lake: lake::LakeHouseType::None,
        }
    }
}

impl Builder {
    pub fn new(object_store: impl ObjectStore) -> Self {
        Self {
            object_store: Arc::new(object_store),
            cache_expiry_after: None,
        }
    }

    /// Sets how long the registry uses a schema it has read before it reads the schema again.
    /// With `None`, the default, it reads each topic's schema once.
    pub fn with_cache_expiry_after(self, cache_expiry_after: Option<Duration>) -> Self {
        Self {
            cache_expiry_after,
            ..self
        }
    }

    pub fn build(self) -> Registry {
        Registry::from(self)
    }
}

pub(crate) static METER: LazyLock<Meter> = LazyLock::new(|| {
    global::meter_with_scope(
        InstrumentationScope::builder(env!("CARGO_PKG_NAME"))
            .with_version(env!("CARGO_PKG_VERSION"))
            .with_schema_url(SCHEMA_URL)
            .build(),
    )
});

static VALIDATION_DURATION: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    METER
        .u64_histogram("registry_validation_duration")
        .with_unit("ms")
        .with_description("The registry validation request latencies in milliseconds")
        .build()
});

static VALIDATION_ERROR: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("registry_validation_error")
        .with_description("The registry validation error count")
        .build()
});

impl Registry {
    pub fn new(object_store: impl ObjectStore) -> Self {
        Builder::new(object_store).build()
    }

    pub fn builder(object_store: impl ObjectStore) -> Builder {
        Builder::new(object_store)
    }

    pub fn builder_try_from_url(url: &Url) -> Result<Builder> {
        Builder::try_from(url)
    }

    /// Returns the registry, sharing its cache, that checks each batch against the columns of
    /// `lake` in [`Registry::validate_for_lake`].
    pub fn with_lake(self, lake: lake::LakeHouseType) -> Self {
        Self { lake, ..self }
    }

    #[instrument(skip(self))]
    pub async fn schema(&self, topic: &str) -> Result<Option<Schema>> {
        if let Some(schema) = self.cached(topic)? {
            return Ok(Some(schema));
        }

        self.load(topic).await
    }

    /// Reads the schema of `topic` under the topic's load lock, so that only one lookup of a
    /// topic reads the store at a time. A lookup that waited uses what the read it waited for
    /// found, so an older read can't replace a newer schema in the cache, and lookups that wait
    /// for a read that finds no schema, or that fails, don't each repeat it.
    async fn load(&self, topic: &str) -> Result<Option<Schema>> {
        let started = Instant::now();
        let entry = LoadEntry::hold(&self.loads, topic)?;
        let mut last_read = entry.load.lock().await;

        if let Some(last_read) = last_read
            .as_ref()
            .filter(|last_read| last_read.finished >= started)
        {
            return last_read.found.clone().map_err(Error::SchemaRead);
        }

        // Another lookup may have cached the schema after this one missed the cache, and then
        // released the topic's last hold, so that this lookup holds a new lock with no last read.
        if let Some(schema) = self.cached(topic)? {
            return Ok(Some(schema));
        }

        let found = match self.read(topic).await {
            Ok(schema) => Ok(schema),
            Err(Error::SchemaRead(read_error)) => Err(read_error),
            Err(error) => return Err(error),
        };

        if let Ok(Some(schema)) = &found {
            _ = self
                .schemas
                .lock()?
                .insert(topic.to_owned(), CachedSchema::new(schema.clone()));
        }

        *last_read = Some(LastRead {
            finished: Instant::now(),
            found: found.clone(),
        });
        found.map_err(Error::SchemaRead)
    }

    /// Returns the cached schema of `topic`, unless it is older than the cache's expiry.
    fn cached(&self, topic: &str) -> Result<Option<Schema>> {
        let Some(cached) = self.schemas.lock()?.get(topic).cloned() else {
            return Ok(None);
        };

        if self
            .cache_expiry_after
            .is_none_or(|cache_expiry_after| cached.loaded_at.elapsed() <= cache_expiry_after)
        {
            Ok(Some(cached.schema))
        } else {
            debug!(cache_expiry = topic);
            Ok(None)
        }
    }

    /// Reads the schema of `topic` from the store, trying Protobuf, then JSON, then Avro. It
    /// moves to the next format only when the store has no file for this one, and returns any
    /// other read error as [`Error::SchemaRead`], so that a failed read never looks like a topic
    /// without a schema.
    async fn read(&self, topic: &str) -> Result<Option<Schema>> {
        if let Some(bytes) = self.read_file(&format!("{topic}.proto")).await? {
            return proto::Schema::try_from(bytes)
                .map(Box::new)
                .map(Schema::Proto)
                .map(Some);
        }

        if let Some(bytes) = self.read_file(&format!("{topic}.json")).await? {
            return json::Schema::try_from(bytes)
                .map(Arc::new)
                .map(Schema::Json)
                .map(Some);
        }

        if let Some(bytes) = self.read_file(&format!("{topic}.avsc")).await? {
            return avro::Schema::try_from(bytes)
                .map(Box::new)
                .map(Schema::Avro)
                .map(Some);
        }

        Ok(None)
    }

    /// Returns the contents of the file at `location`, or `None` when the store has no such file.
    async fn read_file(&self, location: &str) -> Result<Option<Bytes>> {
        match self.object_store.get(&Path::from(location)).await {
            Ok(get_result) => get_result
                .bytes()
                .await
                .map(Some)
                .map_err(|error| Error::SchemaRead(Arc::new(error))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(Error::SchemaRead(Arc::new(error))),
        }
    }

    /// Validates the records of `batch` against the schema of `topic`. A topic without a schema
    /// passes. When the registry can't read the schema, this returns
    /// [`Error::Api`]`(`[`ErrorCode::KafkaStorageError`]`)`, a retriable error.
    #[instrument(skip(self, batch))]
    pub async fn validate(&self, topic: &str, batch: &Batch) -> Result<()> {
        let Some(schema) = self
            .schema(topic)
            .await
            .map_err(|error| Self::produce_lookup_error(topic, error))?
        else {
            debug!(no_schema_for_topic = %topic);
            return Ok(());
        };

        Self::validate_with(topic, &schema, batch)
    }

    /// Validates the batch as [`Registry::validate`] does, and then checks that the lake of
    /// [`Registry::with_lake`] can store it, before storage reserves the batch's offsets. The
    /// lake writes the batch after storage has reserved them, so a batch that it refused there
    /// would leave them empty, and, merged with other producers' batches, would fail theirs too.
    ///
    /// The check converts a JSON Schema topic's batch to the lake's columns. It returns
    /// [`Error::Api`] with:
    ///
    /// - `INVALID_RECORD` for a value that its column can't store, such as an integer outside the
    ///   range of `i64`, and, on a topic whose lake holds the only copy of its records (`sink`),
    ///   for a key, value or property that no column holds;
    /// - `INVALID_RECORD` for a batch whose columns would hold too many values, as
    ///   [`Error::Rejected`] with a message that says to send fewer records in each batch, or, for
    ///   a batch of one record, that the record or the topic's schema has to change. The Java
    ///   producer splits a batch that fails with `MESSAGE_TOO_LARGE` only to fit its
    ///   `batch.size`, so a batch within it would come back whole until the producer's delivery
    ///   timeout, and Kafka's producers do not retry `INVALID_RECORD`.
    ///
    /// A sink topic without a schema, on a broker with a lake, is `INVALID_RECORD` too, as
    /// [`Error::Rejected`] with a message that names the topic. A broker
    /// without a lake, and a topic of another schema type, only validate.
    #[instrument(skip(self, batch))]
    pub async fn validate_for_lake(&self, topic: &str, batch: &Batch, sink: bool) -> Result<()> {
        let Some(schema) = self
            .schema(topic)
            .await
            .map_err(|error| Self::produce_lookup_error(topic, error))?
        else {
            debug!(no_schema_for_topic = %topic);

            // The lake converts a sink topic's batch through its schema, so the registry
            // refuses the batch here instead of after storage has reserved its offsets.
            return if sink && self.lake != lake::LakeHouseType::None {
                warn!(%topic, "a lake sink topic has no schema");
                Err(Error::Rejected {
                    error_code: ErrorCode::InvalidRecord,
                    message: format!(
                        "The topic {topic} keeps its records only in the lake, which converts \
                         them through the topic's schema, and the registry has no schema for it."
                    ),
                })
            } else {
                Ok(())
            };
        };

        Self::validate_with(topic, &schema, batch)?;

        #[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
        if let Schema::Json(schema) = &schema
            && self.lake != lake::LakeHouseType::None
        {
            schema
                .check_lake(batch, self.lake, sink)
                .await
                .inspect_err(|err| warn!(%topic, ?err))
                .map_err(|err| match err {
                    Error::UnstorableValue { .. } => Error::Api(ErrorCode::InvalidRecord),
                    Error::TooManyArrowValues { limit } if batch.records.len() == 1 => {
                        Error::Rejected {
                            error_code: ErrorCode::InvalidRecord,
                            message: format!(
                                "The record's columns in the lake would hold more than {limit} \
                                 values, so no batch can hold the record. Change the record, or \
                                 the topic's schema, so that its columns hold fewer values."
                            ),
                        }
                    }
                    Error::TooManyArrowValues { limit } => Error::Rejected {
                        error_code: ErrorCode::InvalidRecord,
                        message: format!(
                            "The batch's columns in the lake would hold more than {limit} values. \
                             Send fewer records in each batch, with a smaller batch.size."
                        ),
                    },
                    other => other,
                })?;
        }

        #[cfg(not(any(feature = "parquet", feature = "iceberg", feature = "delta")))]
        let _ = (sink, self.lake);

        Ok(())
    }

    /// Returns the error that the validation of a produced batch for `topic` answers when the
    /// lookup of the topic's schema fails with `error`. A failed read is
    /// [`Error::Api`]`(`[`ErrorCode::KafkaStorageError`]`)`, which a producer retries, instead of
    /// [`Error::SchemaRead`], which it would not.
    fn produce_lookup_error(topic: &str, error: Error) -> Error {
        match error {
            Error::SchemaRead(read_error) => {
                warn!(topic, ?read_error, "schema read failed");
                Error::Api(ErrorCode::KafkaStorageError)
            }
            error => error,
        }
    }

    fn validate_with(topic: &str, schema: &Schema, batch: &Batch) -> Result<()> {
        let validation_start = SystemTime::now();

        schema
            .validate(batch)
            .inspect(|_| {
                VALIDATION_DURATION.record(
                    validation_start
                        .elapsed()
                        .map_or(0, |duration| duration.as_millis() as u64),
                    &[KeyValue::new("topic", topic.to_owned())],
                )
            })
            .inspect_err(|err| {
                VALIDATION_ERROR.add(
                    1,
                    &[
                        KeyValue::new("topic", topic.to_owned()),
                        KeyValue::new("reason", err.to_string()),
                    ],
                )
            })
    }
}

#[cfg(any(feature = "parquet", feature = "iceberg", feature = "delta"))]
impl Registry {
    /// Returns the batch in the columns of the lake of `lake_type`, converted through the topic's
    /// schema.
    ///
    /// With `sink`, the lake holds the only copy of the records. So a JSON Schema topic's
    /// conversion refuses a record with a key, a value or a property that the schema has no
    /// column for, as [`Registry::validate_for_lake`] does, instead of leaving it out. The lake
    /// writes a batch some time after its validation, and the topic's schema can change in
    /// between.
    #[instrument(skip(self, batch))]
    async fn as_arrow_for_lake(
        &self,
        topic: &str,
        partition: i32,
        batch: &Batch,
        lake_type: lake::LakeHouseType,
        sink: bool,
    ) -> Result<RecordBatch> {
        let start = SystemTime::now();

        let schema = self
            .schema(topic)
            .await
            .and_then(|schema| schema.ok_or(Error::TopicWithoutSchema(topic.to_owned())))?;

        schema
            .as_arrow_for_lake(topic, partition, batch, lake_type, sink)
            .await
            .inspect(|_| {
                lake::AS_ARROW_DURATION.record(
                    start
                        .elapsed()
                        .map_or(0, |duration| duration.as_millis() as u64),
                    &[KeyValue::new("topic", topic.to_owned())],
                )
            })
            .inspect_err(|err| debug!(?err))
    }
}

#[cfg(test)]
mod tests;
