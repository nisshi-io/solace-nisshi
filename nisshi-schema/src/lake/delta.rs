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

use std::{
    collections::HashMap,
    marker::PhantomData,
    num::NonZeroU32,
    sync::{Arc, LazyLock, Mutex},
    time::{Duration, SystemTime},
};

use crate::{
    ARROW_LIST_FIELD_NAME, Error, METER, Registry, Result,
    lake::LakeHouseType,
    sql::{GeneratedExpr, parse_generated_expr, validate_generated_column_name},
};
use arrow::{
    array::RecordBatch,
    datatypes::{Field, Schema as ArrowSchema},
};
use async_trait::async_trait;
use datafusion::{
    functions::core::expr_ext::FieldAccessor as _,
    prelude::{Expr, SessionContext, cast, ident},
};
use deltalake::{
    DeltaTable, DeltaTableBuilder, ObjectStoreError, aws,
    kernel::{DataType as DeltaDataType, StructField, engine::arrow_conversion::TryFromArrow},
    logstore::{commit_uri_from_version, object_store::ObjectStoreExt as _},
    operations::{create::CreateBuilder, optimize::OptimizeType, write::WriteBuilder},
    protocol::SaveMode,
    writer::{DeltaWriter, RecordBatchWriter},
};
use governor::{
    DefaultDirectRateLimiter, Jitter, Quota, RateLimiter, clock::QuantaInstant,
    middleware::NoOpMiddleware,
};
use nisshi_sans_io::{
    describe_configs_response::DescribeConfigsResult, record::inflated::Batch, topic_config,
};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram},
};
use parquet::file::properties::WriterProperties;
use tracing::{debug, instrument, warn};
use url::Url;

use super::{House, LakeHouse, is_sink, nested_column};

#[derive(Clone, Debug, Default)]
pub struct Builder<L = PhantomData<Url>, R = PhantomData<Registry>> {
    location: L,
    schema_registry: R,
    database: Option<String>,
    records_per_second: Option<u32>,
}

impl<L, R> Builder<L, R> {
    pub fn location(self, location: Url) -> Builder<Url, R> {
        Builder {
            location,
            schema_registry: self.schema_registry,
            database: self.database,
            records_per_second: self.records_per_second,
        }
    }

    pub fn schema_registry(self, schema_registry: Registry) -> Builder<L, Registry> {
        Builder {
            location: self.location,
            schema_registry,
            database: self.database,
            records_per_second: self.records_per_second,
        }
    }

    pub fn database(self, database: Option<String>) -> Self {
        Self { database, ..self }
    }

    pub fn records_per_second(self, records_per_second: Option<u32>) -> Self {
        Self {
            records_per_second,
            ..self
        }
    }
}

impl Builder<Url, Registry> {
    pub fn build(self) -> Result<House> {
        Delta::try_from(self).map(House::Delta)
    }
}

static RECORD_BATCH_ROWS: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_record_batch_rows")
        .with_description("The row count of records written in a batch")
        .build()
});

static WRITE_DURATION: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    METER
        .u64_histogram("deltalake_write_duration")
        .with_unit("ms")
        .with_description("The Delta Lake write latencies in milliseconds")
        .build()
});

static FLUSH_AND_COMMIT_DURATION: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    METER
        .u64_histogram("deltalake_flush_and_commit_duration")
        .with_unit("ms")
        .with_description("Delta Lake record batch flush and commit latency in milliseconds")
        .build()
});

static WRITE_WITH_DATAFUSION_DURATION: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    METER
        .u64_histogram("deltalake_write_with_datafusion_duration")
        .with_unit("ms")
        .with_description("The Delta Lake write with datafusion latencies in milliseconds")
        .build()
});

static RATE_LIMIT_DURATION: LazyLock<Histogram<u64>> = LazyLock::new(|| {
    METER
        .u64_histogram("deltalake_rate_limit_duration")
        .with_unit("ms")
        .with_description("Delta Lake Rate limit latencies in milliseconds")
        .build()
});

static OPTIMIZE_NUM_FILES_ADDED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_optimize_num_files_added")
        .with_description("Number of optimized files added")
        .build()
});

static OPTIMIZE_NUM_FILES_REMOVED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_optimize_num_files_removed")
        .with_description("Number of unoptimized files removed")
        .build()
});

static OPTIMIZE_PARTITIONS_OPTIMIZED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_optimize_partitions_optimized")
        .with_description("Number of partitions that had at least one file optimized")
        .build()
});

static OPTIMIZE_NUM_BATCHES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_optimize_num_batches")
        .with_description("The number of batches written")
        .build()
});

static OPTIMIZE_TOTAL_CONSIDERED_FILES: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_optimize_total_considered_files")
        .with_description("How many files were considered during optimization. Not every file considered is optimized")
        .build()
});

static OPTIMIZE_TOTAL_FILES_SKIPPED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    METER
        .u64_counter("deltalake_optimize_total_files_skipped")
        .with_description("How many files were considered for optimization but were skipped")
        .build()
});

#[derive(Clone, Debug)]
pub struct Delta {
    location: Url,
    schema_registry: Registry,
    tables: Arc<Mutex<HashMap<String, Table>>>,
    database: String,
    rate_limiter: Option<Arc<DefaultDirectRateLimiter<NoOpMiddleware<QuantaInstant>>>>,
}

#[derive(Clone, Debug)]
struct Table {
    config: Config,
    delta_table: DeltaTable,
    /// The ETag of the commit file of `delta_table`'s version, read when this broker wrote or
    /// loaded that version. A replaced table has a different file at that version, or none.
    commit_tag: Option<String>,
}

#[derive(Clone, Debug)]
struct Config(Vec<(String, String)>);

impl From<DescribeConfigsResult> for Config {
    fn from(config: DescribeConfigsResult) -> Self {
        Self(config.configs.map_or(vec![], |configs| {
            topic_config::resolve(
                configs
                    .iter()
                    .filter_map(|config| Some((config.name.as_str(), config.value.as_deref()?))),
            )
            .into_iter()
            .map(|(name, value)| (name.into_owned(), value.to_owned()))
            .collect::<Vec<(String, String)>>()
        }))
    }
}

impl Config {
    fn as_columns(&self, name: &str) -> Vec<String> {
        self.0
            .iter()
            .flat_map(|(key, value)| {
                if key == name {
                    value
                        .split(",")
                        .map(str::trim)
                        .map(String::from)
                        .collect::<Vec<_>>()
                        .into_iter()
                } else {
                    vec![].into_iter()
                }
            })
            .collect::<Vec<_>>()
    }

    fn partition(&self) -> Vec<String> {
        self.as_columns(topic_config::LAKE_PARTITION)
    }

    fn z_order(&self) -> Vec<String> {
        self.as_columns(topic_config::LAKE_Z_ORDER)
    }

    /// Returns the validated set of `nisshi.lake.generate.*` entries: each
    /// pairs a safe column name (the config key suffix) with its parsed
    /// target type and source column path (the config value).
    ///
    /// Topic configuration can currently be set by any connected client
    /// (a separate, known authorization gap), so both the key and the
    /// value are untrusted here. This is the trust boundary for the
    /// generated-column feature: every other consumer of "generate"
    /// entries (the Arrow/Delta schema built by `generated_fields`/
    /// `generated`, and the columns computed in `write_with_datafusion`)
    /// is derived from this single validated list, so they can never
    /// disagree on which columns exist, and neither ever sees a raw,
    /// unvalidated value. An entry that fails validation is dropped
    /// rather than failing the whole write, matching the historical
    /// behaviour of this method, so an unrelated bogus key does not take
    /// down writes for an otherwise-valid topic configuration.
    fn generated_entries(&self) -> Vec<(String, GeneratedExpr)> {
        self.0
            .iter()
            .filter_map(|(name, value)| {
                name.strip_prefix(topic_config::LAKE_GENERATE_PREFIX)
                    .and_then(|suffix| {
                        validate_generated_column_name(suffix)
                            .and_then(|()| parse_generated_expr(value))
                            .map(|generated| (suffix.to_owned(), generated))
                            .inspect_err(|err| warn!(?err, name = suffix, ?value))
                            .ok()
                    })
            })
            .inspect(|generated| debug!(?generated))
            .collect::<Vec<_>>()
    }

    fn generated_fields(&self) -> Vec<Arc<Field>> {
        self.generated_entries()
            .into_iter()
            // Create as a regular nullable column without generation
            // expression. The values will be computed by
            // write_with_datafusion.
            .map(|(name, generated)| Arc::new(Field::new(name, generated.data_type, true)))
            .collect()
    }

    fn generated(&self) -> Result<Vec<StructField>> {
        self.generated_fields()
            .iter()
            .map(|field| StructField::try_from_arrow(field.as_ref()).map_err(Into::into))
            .collect::<Result<Vec<_>>>()
    }

    fn is_normalized(&self) -> bool {
        self.0
            .iter()
            .find_map(|(name, value)| {
                (name == topic_config::LAKE_NORMALIZE)
                    .then(|| value.parse().ok().unwrap_or_default())
            })
            .unwrap_or(false)
    }

    fn normalize_separator(&self) -> &str {
        self.0
            .iter()
            .find(|(name, _)| name == topic_config::LAKE_NORMALIZE_SEPARATOR)
            .map(|(_, value)| value.as_str())
            .unwrap_or(".")
    }
}

impl Delta {
    fn table_uri(&self, name: &str) -> String {
        format!("{}/{}.{name}", self.location, self.database)
    }

    async fn create_initialized_table(
        &self,
        name: &str,
        schema: &ArrowSchema,
        config: Config,
    ) -> Result<DeltaTable> {
        debug!(?name, ?schema);

        let columns = schema
            .fields()
            .iter()
            .inspect(|field| debug!(?field))
            .map(|field| StructField::try_from_arrow(field.as_ref()).map_err(Into::into))
            .inspect(|struct_field| debug!(?struct_field))
            .collect::<Result<Vec<_>>>()
            .inspect(|columns| debug!(?columns))
            .inspect_err(|err| debug!(?err))?;

        // Validate partition columns exist in schema before creating table
        let generated_columns = config.generated()?;
        let all_column_names: std::collections::HashSet<_> = columns
            .iter()
            .chain(generated_columns.iter())
            .map(|c| c.name.as_str())
            .collect();

        for partition_col in config.partition() {
            if !all_column_names.contains(partition_col.as_str()) {
                return Err(Error::DeltaTable(Box::new(
                    deltalake::errors::DeltaTableError::Generic(format!(
                        "Partition column {} not found in schema",
                        partition_col
                    )),
                )));
            }
        }

        let table_url = Url::parse(&self.table_uri(name))?;

        let table = match CreateBuilder::new()
            .with_location(table_url.to_string())
            .with_save_mode(SaveMode::Ignore)
            .with_columns(columns.into_iter().chain(generated_columns))
            .with_partition_columns(config.partition())
            .await
            .inspect(|table| debug!(?table))
            .inspect_err(|err| debug!(?err))
        {
            Err(deltalake::DeltaTableError::VersionAlreadyExists(_)) => {
                if let Some(table) = self.tables.lock().map(|guard| guard.get(name).cloned())? {
                    return Ok(table.delta_table);
                }

                let mut table = DeltaTableBuilder::from_url(table_url)?.build()?;
                table
                    .load()
                    .await
                    .inspect(|table| debug!(?table))
                    .inspect_err(|err| debug!(?err))
                    .and(Ok(table))
            }

            otherwise => otherwise,
        }?;

        self.tables.lock().map(|mut guard| {
            _ = guard
                .entry(name.to_owned())
                .and_modify(|existing| {
                    if table.version() > existing.delta_table.version() {
                        existing.delta_table = table.to_owned()
                    } else {
                        warn!(
                            name,
                            existing = existing.delta_table.version(),
                            current = table.version()
                        );
                    }
                })
                .or_insert(Table {
                    delta_table: table.clone(),
                    config,
                    commit_tag: None,
                });
        })?;

        Ok(table)
    }

    async fn write_with_datafusion(
        &self,
        name: &str,
        table: DeltaTable,
        batches: impl Iterator<Item = RecordBatch>,
        config: &Config,
    ) -> Result<()> {
        let start = SystemTime::now();

        // Compute generated columns using DataFusion's programmatic
        // expression builder rather than building and executing SQL
        // text: `generated_entries()` has already validated every
        // "nisshi.lake.generate.*" name and value (topic configuration is
        // untrusted input - see `Config::generated_entries`), and the
        // expressions below are assembled only from those validated
        // atoms (column path segments and a fixed `cast` target type),
        // never from a raw, unvalidated string.
        let generated_entries = config.generated_entries();
        let batches_with_generated: Vec<RecordBatch> = if generated_entries.is_empty() {
            batches.collect()
        } else {
            let ctx = SessionContext::new();
            let mut result_batches = Vec::new();

            for batch in batches {
                // Use `ident` (an exact, unqualified column reference)
                // rather than `col`, which parses its argument as a
                // qualified SQL name: it would split a field name
                // containing a literal `.` (e.g. produced by
                // `nisshi.lake.normalize` with the default separator)
                // into a spurious table-qualified reference, and it
                // lower-cases unquoted names, silently corrupting any
                // mixed-case field name.
                let mut exprs: Vec<Expr> = batch
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| ident(field.name().as_str()))
                    .collect();

                for (column_name, generated) in &generated_entries {
                    let (first, rest) = generated.path.split_first().ok_or_else(|| {
                        Error::Message(String::from("empty generated column path"))
                    })?;

                    let source = rest.iter().fold(ident(first.as_str()), |expr, segment| {
                        expr.field(segment.as_str())
                    });

                    exprs
                        .push(cast(source, generated.data_type.clone()).alias(column_name.clone()));
                }

                let df = ctx.read_batch(batch)?.select(exprs)?;
                let computed_batches = df.collect().await?;
                result_batches.extend(computed_batches);
            }

            result_batches
        };

        // Write using WriteBuilder
        let snapshot = table.snapshot().ok().map(|s| s.snapshot().clone());
        let table = WriteBuilder::new(table.log_store(), snapshot)
            .with_input_batches(batches_with_generated)
            .await
            .inspect_err(|err| debug!(?err))
            .inspect(|table| {
                WRITE_WITH_DATAFUSION_DURATION.record(
                    start
                        .elapsed()
                        .map_or(0, |duration| duration.as_millis() as u64),
                    &[KeyValue::new("table_uri", table.table_url().to_string())],
                )
            })?;

        self.tables.lock().map(|mut guard| {
            _ = guard.entry(name.to_string()).and_modify(|existing| {
                if table.version() > existing.delta_table.version() {
                    existing.delta_table = table.to_owned();
                } else {
                    warn!(
                        name,
                        existing = existing.delta_table.version(),
                        current = table.version()
                    );
                }
            });
        })?;

        Ok(())
    }

    async fn rate_limit(&self, table_uri: String, n_ready: NonZeroU32) -> Result<()> {
        if let Some(ref rate_limiter) = self.rate_limiter {
            let start = SystemTime::now();

            let attributes = [KeyValue::new("table_uri", table_uri)];

            rate_limiter
                .until_n_ready_with_jitter(n_ready, Jitter::up_to(Duration::from_millis(50)))
                .await
                .inspect(|_| {
                    RATE_LIMIT_DURATION.record(
                        start
                            .elapsed()
                            .map_or(0, |duration| duration.as_millis() as u64),
                        &attributes,
                    )
                })
                .map_err(Into::into)
        } else {
            Ok(())
        }
    }

    async fn write(&self, name: &str, mut table: DeltaTable, batch: RecordBatch) -> Result<()> {
        let properties = [KeyValue::new("table_uri", table.table_url().to_string())];

        if let Some(num_rows) = NonZeroU32::new(batch.num_rows() as u32) {
            self.rate_limit(table.table_url().to_string(), num_rows)
                .await?;
        }

        let num_rows = batch.num_rows() as u64;

        let mut writer = RecordBatchWriter::for_table(&table)
            .map(|batch_writer| batch_writer.with_writer_properties(WriterProperties::default()))
            .inspect_err(|err| debug!(?err))?;

        {
            let start = SystemTime::now();

            writer
                .write(batch)
                .await
                .inspect_err(|err| debug!(?err))
                .inspect(|_| {
                    RECORD_BATCH_ROWS.add(num_rows, &properties);

                    WRITE_DURATION.record(
                        start
                            .elapsed()
                            .map_or(0, |duration| duration.as_millis() as u64),
                        &properties,
                    )
                })?
        }

        {
            let start = SystemTime::now();

            _ = writer
                .flush_and_commit(&mut table)
                .await
                .inspect_err(|err| debug!(?err))
                .inspect(|_| {
                    FLUSH_AND_COMMIT_DURATION.record(
                        start
                            .elapsed()
                            .map_or(0, |duration| duration.as_millis() as u64),
                        &[KeyValue::new("table", table.table_url().to_string())],
                    )
                })?;
        }

        let commit_tag = Self::commit_tag(&table)
            .await
            .inspect_err(|error| warn!(?error, name))
            .unwrap_or_default();

        self.tables.lock().map(|mut guard| {
            _ = guard.entry(name.to_string()).and_modify(|existing| {
                if table.version() > existing.delta_table.version() {
                    existing.delta_table = table;
                    existing.commit_tag = commit_tag;
                } else {
                    warn!(
                        name,
                        existing = existing.delta_table.version(),
                        current = table.version()
                    );
                }
            });
        })?;

        Ok(())
    }

    async fn z_order(&self, name: &str) -> Result<()> {
        debug!(%name);

        let Some(table) = self.tables.lock().map(|guard| guard.get(name).cloned())? else {
            return Ok(());
        };

        self.optimize(name, OptimizeType::ZOrder(table.config.z_order()))
            .await
    }

    async fn compact(&self, name: &str) -> Result<()> {
        self.optimize(name, OptimizeType::Compact).await
    }

    async fn optimize(&self, name: &str, optimize_type: OptimizeType) -> Result<()> {
        debug!(%name, ?optimize_type);

        let optimize_type_label = KeyValue::new(
            "optimize_type",
            match optimize_type {
                OptimizeType::Compact => "compact",
                OptimizeType::ZOrder(..) => "z_order",
            },
        );

        let (table, metrics) = self
            .load_table(name)
            .await?
            .optimize()
            .with_type(optimize_type)
            .await?;

        let properties = [
            KeyValue::new("table_uri", table.table_url().to_string()),
            optimize_type_label,
        ];

        OPTIMIZE_NUM_FILES_ADDED.add(metrics.num_files_added, &properties);
        OPTIMIZE_NUM_FILES_REMOVED.add(metrics.num_files_removed, &properties);
        OPTIMIZE_PARTITIONS_OPTIMIZED.add(metrics.partitions_optimized, &properties);
        OPTIMIZE_NUM_BATCHES.add(metrics.num_batches, &properties);
        OPTIMIZE_TOTAL_CONSIDERED_FILES.add(metrics.total_considered_files as u64, &properties);
        OPTIMIZE_TOTAL_FILES_SKIPPED.add(metrics.total_files_skipped as u64, &properties);

        Ok(())
    }

    /// Returns the table with a column added for each field of `expected` that it lacks, after
    /// checking that each column that both hold has the same type in each.
    ///
    /// Returns [`Error::ColumnTypeMismatch`] for the first column or nested field whose types
    /// differ. A field that only the table holds is not a mismatch.
    async fn migrate_schema(
        &self,
        table: DeltaTable,
        expected: &ArrowSchema,
    ) -> Result<DeltaTable> {
        let existing = table.snapshot()?.schema();

        let mut additional = Vec::new();
        for field in expected.fields() {
            let field = StructField::try_from_arrow(field.as_ref())?;
            match existing.field(field.name()) {
                Some(column) => {
                    check_column_type(field.name(), column.data_type(), field.data_type())?
                }
                None => {
                    debug!(additional = field.name);
                    additional.push(field);
                }
            }
        }

        if additional.is_empty() {
            Ok(table)
        } else {
            table
                .add_columns()
                .with_fields(additional)
                .await
                .map_err(Into::into)
        }
    }

    /// Loads the latest version of the table at the topic's location, without the cache.
    async fn load_table(&self, name: &str) -> Result<DeltaTable> {
        let table_url = Url::parse(&self.table_uri(name))?;
        let mut table = DeltaTableBuilder::from_url(table_url)?.build()?;
        table.load().await.inspect_err(|err| debug!(?err))?;
        Ok(table)
    }

    /// Returns the cached table brought up to date, so that the check sees a schema that another
    /// writer changed, and sees a table that an operator replaced.
    ///
    /// A replaced table's versions start again from 0, so its log may hold a commit at the cached
    /// version that the cached table never read. The commit file at the cached version then has a
    /// different ETag, or is missing, and the table is loaded again from its location. Otherwise
    /// the cached table reads only the commits made since its version. A store then makes two
    /// HEAD requests, this one and the one that records its own commit's ETag, and one LIST of the
    /// log, more than the write itself, where a load would read every commit since the table's
    /// last checkpoint.
    async fn refresh(&self, name: &str, cached: Table) -> Result<DeltaTable> {
        let current = Self::commit_tag(&cached.delta_table).await?;

        if cached.commit_tag.is_some() && cached.commit_tag == current {
            let mut table = cached.delta_table;

            match table.update_incremental(None).await {
                Ok(()) => return Ok(table),
                Err(error) => debug!(?error, name, "the cached table is loaded again"),
            }
        } else {
            debug!(name, recorded = ?cached.commit_tag, ?current, "the cached table is loaded again");
        }

        let table = self.load_table(name).await?;
        let commit_tag = Self::commit_tag(&table).await?;

        self.tables.lock().map(|mut guard| {
            if let Some(existing) = guard.get_mut(name) {
                existing.delta_table = table.clone();
                existing.commit_tag = commit_tag;
            }
        })?;

        Ok(table)
    }

    /// Returns the ETag of the commit file of `table`'s version, or `None` when the table has no
    /// version, the file is missing, or the store gives no ETag.
    async fn commit_tag(table: &DeltaTable) -> Result<Option<String>> {
        let Some(version) = table.version() else {
            return Ok(None);
        };

        match table
            .log_store()
            .object_store(None)
            .head(&commit_uri_from_version(Some(version)))
            .await
        {
            Ok(meta) => Ok(meta.e_tag),
            Err(ObjectStoreError::NotFound { .. }) => Ok(None),
            Err(error) => Err(deltalake::DeltaTableError::from(error).into()),
        }
    }

    /// Drops the cached table of the topic, so that the next store loads the table again.
    fn forget(&self, name: &str) -> Result<()> {
        self.tables
            .lock()
            .map(|mut guard| _ = guard.remove(name))
            .map_err(Into::into)
    }
}

#[async_trait]
impl LakeHouse for Delta {
    #[instrument(skip(self, inflated, config), ret)]
    async fn store(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        inflated: &Batch,
        config: DescribeConfigsResult,
    ) -> Result<()> {
        let sink = is_sink(&config);
        let config = Config::from(config);
        debug!(?config);

        let record_batch = self
            .schema_registry
            .as_arrow_for_lake(topic, partition, inflated, LakeHouseType::Delta, sink)
            .await?;

        let record_batch = if config.is_normalized() {
            record_batch.normalize(config.normalize_separator(), None)?
        } else {
            record_batch
        };

        debug!(%topic, partition, offset, rows = record_batch.num_rows(), columns = record_batch.num_columns(), ?config);

        let cached = self.tables.lock().map(|guard| guard.get(topic).cloned())?;

        // The write with generated columns commits on the table at its location now, so the
        // check runs on that table, and the write then uses the table that the check passed.
        // Updating the cached table would keep its schema if an operator replaced the table,
        // because the new table's versions start again from 0. A plain write uses the cached
        // table, brought up to date by `refresh`.
        let table = match cached {
            Some(cached) if config.generated_fields().is_empty() => {
                self.refresh(topic, cached).await?
            }
            Some(_) => self.load_table(topic).await?,
            None => {
                let table = self
                    .create_initialized_table(topic, record_batch.schema().as_ref(), config.clone())
                    .await?;

                if config.generated_fields().is_empty() {
                    table
                } else {
                    self.load_table(topic).await?
                }
            }
        };

        // The table also holds the generated columns, which the write computes from the batch,
        // so their types take part in the check.
        let expected = ArrowSchema::new(
            record_batch
                .schema()
                .fields()
                .iter()
                .cloned()
                .chain(config.generated_fields())
                .collect::<Vec<_>>(),
        );

        // A mismatch drops the cached table, so that a table that an operator replaces after the
        // mismatch takes the next batch.
        let table = match self.migrate_schema(table, &expected).await {
            Err(err @ Error::ColumnTypeMismatch { .. }) => {
                // The mismatch explains the failure, so a failure to drop the table is only logged.
                if let Err(forget) = self.forget(topic) {
                    warn!(?forget, topic);
                }
                return Err(err);
            }
            otherwise => otherwise?,
        };

        let written = if config.generated_fields().is_empty() {
            self.write(topic, table, record_batch).await
        } else {
            self.write_with_datafusion(topic, table, [record_batch].into_iter(), &config)
                .await
                .inspect_err(|err| debug!(?err))
        };

        // A failed write drops the cached table, because Delta refuses a commit on the cached
        // version when another writer changed the table's schema after `refresh`. The next store
        // then loads the table from its location and checks the batch against its schema.
        if written.is_err()
            && let Err(forget) = self.forget(topic)
        {
            warn!(?forget, topic);
        }

        written
    }

    #[instrument(skip(self), ret)]
    async fn maintain(&self) -> Result<()> {
        debug!(?self);

        let names = self
            .tables
            .lock()
            .map(|guard| guard.keys().map(|name| name.to_owned()).collect::<Vec<_>>())
            .inspect(|names| debug!(?names))
            .inspect_err(|err| debug!(?err))?;

        for name in names {
            debug!(name);

            self.compact(&name).await?;
            self.z_order(&name).await?;
        }

        Ok(())
    }

    #[instrument(skip(self), ret)]
    async fn lake_type(&self) -> Result<LakeHouseType> {
        Ok(LakeHouseType::Delta)
    }
}

/// Returns [`Error::ColumnTypeMismatch`] if the table's type for the column at `column` differs
/// from the batch's type, comparing each nested field that both types hold.
///
/// Primitive types must be equal: a `long` column refuses an `integer` batch, although it could
/// hold its values.
fn check_column_type(column: &str, table: &DeltaDataType, batch: &DeltaDataType) -> Result<()> {
    match (table, batch) {
        (DeltaDataType::Struct(table), DeltaDataType::Struct(batch)) => {
            for field in batch.fields() {
                if let Some(existing) = table.field(field.name()) {
                    check_column_type(
                        &nested_column(column, field.name()),
                        existing.data_type(),
                        field.data_type(),
                    )?;
                }
            }
            Ok(())
        }

        (DeltaDataType::Array(table), DeltaDataType::Array(batch)) => check_column_type(
            &nested_column(column, ARROW_LIST_FIELD_NAME),
            table.element_type(),
            batch.element_type(),
        ),

        (DeltaDataType::Map(table), DeltaDataType::Map(batch)) => {
            check_column_type(
                &nested_column(column, "key"),
                table.key_type(),
                batch.key_type(),
            )?;
            check_column_type(
                &nested_column(column, "value"),
                table.value_type(),
                batch.value_type(),
            )
        }

        (table, batch) if table == batch => Ok(()),

        (table, batch) => Err(Error::ColumnTypeMismatch {
            column: column.to_owned(),
            table: table.to_string(),
            batch: batch.to_string(),
        }),
    }
}

impl TryFrom<Builder<Url, Registry>> for Delta {
    type Error = Error;

    fn try_from(value: Builder<Url, Registry>) -> Result<Self, Self::Error> {
        aws::register_handlers(None);

        Ok(Self {
            location: value.location,
            schema_registry: value.schema_registry,
            database: value.database.unwrap_or(String::from("nisshi")),
            tables: Arc::new(Mutex::new(HashMap::new())),
            rate_limiter: value
                .records_per_second
                .and_then(NonZeroU32::new)
                .map(Quota::per_second)
                .map(RateLimiter::direct)
                .map(Arc::new)
                .inspect(|rate_limiter| debug!(?rate_limiter)),
        })
    }
}

#[cfg(test)]
mod tests;
