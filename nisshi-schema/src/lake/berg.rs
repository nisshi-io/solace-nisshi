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
    env::vars,
    marker::PhantomData,
    sync::{Arc, Mutex},
};

use crate::{
    ARROW_LIST_FIELD_NAME, Error, Registry, Result,
    lake::{LakeHouse, LakeHouseType},
};
use async_trait::async_trait;
use iceberg::memory::MemoryCatalogBuilder;
use iceberg::{
    Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent,
    arrow::FieldMatchMode,
    io::{
        S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
        S3_SESSION_TOKEN,
    },
    spec::{DataFileFormat, NestedFieldRef, Schema, StructType, Type},
    table::Table,
    transaction::{ApplyTransactionAction, Transaction},
    writer::{
        IcebergWriter, IcebergWriterBuilder,
        base_writer::data_file_writer::DataFileWriterBuilder,
        file_writer::{
            ParquetWriterBuilder,
            location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator},
            rolling_writer::RollingFileWriterBuilder,
        },
    },
};
use iceberg_catalog_rest::{
    REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder,
};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use nisshi_sans_io::{describe_configs_response::DescribeConfigsResult, record::inflated::Batch};
use parquet::file::properties::WriterProperties;
use tracing::{debug, error};
use url::Url;
use uuid::Uuid;

use super::{House, is_sink, nested_column};

fn env_mapping(k: &str) -> Option<&str> {
    match k {
        "AWS_ACCESS_KEY_ID" => Some(S3_ACCESS_KEY_ID),
        "AWS_SECRET_ACCESS_KEY" => Some(S3_SECRET_ACCESS_KEY),
        "AWS_SESSION_TOKEN" => Some(S3_SESSION_TOKEN),
        "AWS_DEFAULT_REGION" => Some(S3_REGION),
        "AWS_ENDPOINT" => Some(S3_ENDPOINT),
        _ => None,
    }
}

/// Parses an env var the same way `object_store`'s own `ConfigValue<bool>`
/// does, so `AWS_VIRTUAL_HOSTED_STYLE_REQUEST` means the same thing here as
/// it does for nisshi's own S3 clients.
fn env_var_is_truthy(name: &str) -> bool {
    vars().find(|(k, _)| k == name).is_some_and(|(_, v)| {
        matches!(
            v.to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes" | "y"
        )
    })
}

pub fn env_s3_props() -> impl Iterator<Item = (String, String)> {
    vars().filter_map(|(k, v)| env_mapping(k.as_str()).map(|k| (k.to_owned(), v)))
}

#[derive(Clone, Debug, Default)]
pub struct Builder<C = PhantomData<Url>, L = PhantomData<Url>, R = PhantomData<Registry>> {
    location: L,
    catalog: C,
    schema_registry: R,
    namespace: Option<String>,
    warehouse: Option<String>,
}

impl<C, L, R> Builder<C, L, R> {
    pub fn location(self, location: Url) -> Builder<C, Url, R> {
        Builder {
            location,
            catalog: self.catalog,
            schema_registry: self.schema_registry,
            namespace: self.namespace,
            warehouse: self.warehouse,
        }
    }

    pub fn catalog(self, catalog: Url) -> Builder<Url, L, R> {
        Builder {
            location: self.location,
            catalog,
            schema_registry: self.schema_registry,
            namespace: self.namespace,
            warehouse: self.warehouse,
        }
    }

    pub fn schema_registry(self, schema_registry: Registry) -> Builder<C, L, Registry> {
        Builder {
            catalog: self.catalog,
            location: self.location,
            schema_registry,
            namespace: self.namespace,
            warehouse: self.warehouse,
        }
    }

    pub fn namespace(self, namespace: Option<String>) -> Self {
        Self { namespace, ..self }
    }

    pub fn warehouse(self, warehouse: Option<String>) -> Self {
        Self { warehouse, ..self }
    }
}

impl Builder<Url, Url, Registry> {
    pub async fn build(self) -> Result<House> {
        Iceberg::new(self).await.map(House::Iceberg)
    }
}

#[derive(Clone, Debug)]
pub struct Iceberg {
    catalog: Arc<dyn Catalog>,
    namespace: String,
    tables: Arc<Mutex<HashMap<String, Table>>>,
    schema_registry: Registry,
}

impl Iceberg {
    async fn new(value: Builder<Url, Url, Registry>) -> Result<Self> {
        let catalog = iceberg_catalog(&value.catalog, value.warehouse.clone()).await?;
        Ok(Self {
            catalog,
            namespace: value.namespace.unwrap_or(String::from("nisshi")),
            tables: Arc::new(Mutex::new(HashMap::new())),
            schema_registry: value.schema_registry,
        })
    }
}

/// Builds the [`Catalog`] for `catalog`'s scheme (`http(s)` -> REST,
/// `memory` -> in-process). `pub` so integration tests can build the same
/// catalog nisshi itself uses (storage factory, path-style pin and all)
/// instead of re-deriving their own `RestCatalogBuilder` call and risking
/// drift between the two.
pub async fn iceberg_catalog(catalog: &Url, warehouse: Option<String>) -> Result<Arc<dyn Catalog>> {
    debug!(catalog = %crate::redact_url(catalog), ?warehouse);

    match (catalog.scheme(), catalog.path()) {
        ("http" | "https", "/") | ("http" | "https", _) => {
            let uri = if catalog.path() == "/" {
                format!(
                    "{}://{}:{}",
                    catalog.scheme(),
                    catalog.host_str().unwrap_or("localhost"),
                    catalog.port().unwrap_or(80)
                )
            } else {
                catalog.to_string()
            };

            let mut props: HashMap<String, String> = env_s3_props().collect();
            _ = props.insert(REST_CATALOG_PROP_URI.to_string(), uri);
            if let Some(wh) = warehouse {
                _ = props.insert(REST_CATALOG_PROP_WAREHOUSE.to_string(), wh);
            }
            // iceberg-storage-opendal defaults to virtual-host-style S3
            // addressing. The storage built into iceberg 0.8 used
            // path-style, so keep path-style as the default rather than
            // change addressing as a side effect of this upgrade. This is
            // a client prop, and iceberg-catalog-rest 0.10 applies client
            // props last in both create_table and load_table, so it wins
            // over catalog server and per-table config, not the other way
            // around. An endpoint that only accepts virtual-host addressing
            // (S3 Express directory buckets, access points, some
            // S3-compatible stores) needs a way to opt out, so honour the
            // same env var nisshi's own object_store S3 clients already
            // read via `from_env()`.
            if !env_var_is_truthy("AWS_VIRTUAL_HOSTED_STYLE_REQUEST") {
                _ = props
                    .entry(S3_PATH_STYLE_ACCESS.to_string())
                    .or_insert_with(|| "true".to_string());
            }

            // iceberg 0.10 no longer bundles storage backends into the
            // catalog; it needs an explicit factory. Resolve by URL scheme
            // (s3, file, memory) the way iceberg 0.8's FileIO::from_path
            // did, rather than hardcoding S3 and breaking file:// and
            // other non-S3 warehouse locations.
            let catalog = RestCatalogBuilder::default()
                .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
                .load("rest", props)
                .await
                .map_err(|e| Error::Iceberg(Box::new(e)))?;

            Ok(Arc::new(catalog) as Arc<dyn Catalog>)
        }

        ("memory", _) => {
            let catalog = MemoryCatalogBuilder::default()
                .load("memory", HashMap::new())
                .await
                .map_err(|e| Error::Iceberg(Box::new(e)))?;
            Ok(Arc::new(catalog) as Arc<dyn Catalog>)
        }

        (_otherwise, _) => Err(Error::UnsupportedIcebergCatalogUrl(crate::redact_url(
            catalog,
        ))),
    }
}

impl Iceberg {
    async fn create_namespace(&self) -> Result<NamespaceIdent> {
        let namespace_ident = NamespaceIdent::new(self.namespace.clone());
        debug!(%namespace_ident);

        if !self
            .catalog
            .namespace_exists(&namespace_ident)
            .await
            .inspect(|namespace| debug!(?namespace))
            .inspect_err(|err| debug!(?err))?
        {
            match self
                .catalog
                .create_namespace(&namespace_ident, HashMap::new())
                .await
            {
                Ok(namespace) => debug!(?namespace),

                Err(err) => {
                    // The create error is logged before the check below, because a failed
                    // check returns its own error instead.
                    debug!(?err);

                    // Produces to different partitions store concurrently, so the first
                    // produces each try to create the namespace. A produce that loses that race
                    // uses the namespace that the winner created, instead of failing.
                    if !self.catalog.namespace_exists(&namespace_ident).await? {
                        return Err(err.into());
                    }
                }
            }
        }

        Ok(namespace_ident)
    }

    async fn load_or_create_table(&self, name: &str, schema: Schema) -> Result<Table> {
        // The function loads a cached table from the catalog again, instead of using the cached
        // copy, because an operator can replace or alter the table, and a commit then adds the
        // files written with the cached copy's schema to the new table without an error. The
        // cache saves only the checks that the namespace and the table exist.
        let cached = self.tables.lock().map(|guard| guard.get(name).cloned())?;
        if let Some(cached) = cached {
            match self.catalog.load_table(cached.identifier()).await {
                Ok(table) => {
                    _ = self
                        .tables
                        .lock()
                        .map(|mut guard| guard.insert(name.to_owned(), table.clone()))?;
                    return Ok(table);
                }
                // A failed load takes the path of an uncached table, which creates a dropped
                // table again.
                Err(err) => debug!(?err),
            }
        }

        let namespace_ident = self.create_namespace().await?;
        let table_ident = TableIdent::new(namespace_ident.clone(), name.into());

        let table = if self.catalog.table_exists(&table_ident).await? {
            self.catalog
                .load_table(&table_ident)
                .await
                .inspect_err(|err| debug!(?err))?
        } else {
            match self
                .catalog
                .create_table(
                    &namespace_ident,
                    TableCreation::builder()
                        .name(name.into())
                        .schema(schema.clone())
                        .build(),
                )
                .await
            {
                Ok(table) => {
                    debug!(?table);
                    table
                }

                Err(err) => {
                    // The create error is logged before the check below, because a failed
                    // check returns its own error instead.
                    debug!(?err);

                    // Produces to different partitions of a topic store concurrently, so the
                    // first produces to a new topic each try to create its table. A produce that
                    // loses that race loads the table that the winner created, instead of
                    // failing.
                    if !self.catalog.table_exists(&table_ident).await? {
                        return Err(err.into());
                    }

                    self.catalog
                        .load_table(&table_ident)
                        .await
                        .inspect_err(|err| debug!(?err))?
                }
            }
        };

        _ = self
            .tables
            .lock()
            .map(|mut guard| guard.insert(name.to_owned(), table.clone()))?;

        Ok(table)
    }
}

/// Returns [`Error::ColumnTypeMismatch`] unless the table and the batch hold the same columns, in
/// the same order, each of the same type.
///
/// Iceberg's writer takes the table's schema, and pairs the batch's fields with the table's by
/// their position, not by their name. So the table refuses a batch whose fields differ from its
/// own in name or in order, at any level, as well as in type: a renamed field would otherwise
/// store its values in the column of the field that the table holds at that position. The broker
/// does not evolve an Iceberg table's schema. Field ids and whether a field is required take no
/// part in the comparison.
fn check_column_types(table: &StructType, batch: &StructType) -> Result<()> {
    check_fields(None, table, batch)
}

/// Returns [`Error::ColumnTypeMismatch`] for the first position at which the structs of the
/// table and of the batch hold fields of different names or types. `parent` is the path of the
/// struct, or `None` for the table's top level.
fn check_fields(parent: Option<&str>, table: &StructType, batch: &StructType) -> Result<()> {
    let (table_fields, batch_fields) = (table.fields(), batch.fields());
    for position in 0..table_fields.len().max(batch_fields.len()) {
        match (table_fields.get(position), batch_fields.get(position)) {
            (Some(existing), Some(field)) if existing.name == field.name => check_column_type(
                &field_path(parent, &field.name),
                &existing.field_type,
                &field.field_type,
            )?,

            (existing, field) => {
                return Err(Error::ColumnTypeMismatch {
                    column: field
                        .or(existing)
                        .map_or_else(String::new, |field| field_path(parent, &field.name)),
                    table: described_field(existing),
                    batch: described_field(field),
                });
            }
        }
    }
    Ok(())
}

/// Returns the path of the field `name` of the struct at `parent`, or `name` alone for a field of
/// the table's top level.
fn field_path(parent: Option<&str>, name: &str) -> String {
    parent.map_or_else(|| name.to_owned(), |parent| nested_column(parent, name))
}

/// Returns the field's name and type, as a [`Error::ColumnTypeMismatch`] describes it, or
/// "no field" for a position that the struct does not reach.
fn described_field(field: Option<&NestedFieldRef>) -> String {
    field.map_or_else(
        || String::from("no field"),
        |field| format!("{}: {}", field.name, field.field_type),
    )
}

/// Returns [`Error::ColumnTypeMismatch`] if the table's type for the column at `column` differs
/// from the batch's type, comparing each nested field that both types hold.
///
/// Primitive types must be equal: a `long` column refuses an `int` batch, although it could hold
/// its values.
fn check_column_type(column: &str, table: &Type, batch: &Type) -> Result<()> {
    match (table, batch) {
        (Type::Struct(table), Type::Struct(batch)) => check_fields(Some(column), table, batch),

        (Type::List(table), Type::List(batch)) => check_column_type(
            &nested_column(column, ARROW_LIST_FIELD_NAME),
            &table.element_field.field_type,
            &batch.element_field.field_type,
        ),

        (Type::Map(table), Type::Map(batch)) => {
            check_column_type(
                &nested_column(column, "key"),
                &table.key_field.field_type,
                &batch.key_field.field_type,
            )?;
            check_column_type(
                &nested_column(column, "value"),
                &table.value_field.field_type,
                &batch.value_field.field_type,
            )
        }

        (Type::Primitive(table_type), Type::Primitive(batch_type)) if table_type == batch_type => {
            Ok(())
        }

        (table, batch) => Err(Error::ColumnTypeMismatch {
            column: column.to_owned(),
            table: table.to_string(),
            batch: batch.to_string(),
        }),
    }
}

#[async_trait]
impl LakeHouse for Iceberg {
    async fn store(
        &self,
        topic: &str,
        partition: i32,
        offset: i64,
        inflated: &Batch,
        config: DescribeConfigsResult,
    ) -> Result<()> {
        let record_batch = self
            .schema_registry
            .as_arrow_for_lake(
                topic,
                partition,
                inflated,
                LakeHouseType::Iceberg,
                is_sink(&config),
            )
            .await?;

        debug!(num_rows = record_batch.num_rows());

        debug!(schema = ?record_batch.schema());

        let schema = Schema::try_from(record_batch.schema().as_ref())
            .inspect(|schema| {
                for field in schema.as_struct().fields() {
                    debug!(?field);
                }
            })
            .inspect_err(|err| debug!(?err))?;

        let table = self
            .load_or_create_table(topic, schema.clone())
            .await
            .inspect(|table| {
                for field in table.metadata().current_schema().as_struct().fields() {
                    debug!(?field);
                }
            })
            .inspect_err(|err| debug!(?err))?;

        check_column_types(
            table.metadata().current_schema().as_struct(),
            schema.as_struct(),
        )?;

        // The check has matched each of the batch's fields with the table's field of the same
        // name, so the writer matches them by name too. The writer matches fields only to count
        // each column's NaN values for the data file's statistics. If the writer matches by field
        // id, its default, that count fails with `Field id {} not found in struct array` when
        // the table's ids differ from the batch's, as they do after a column is dropped and added
        // again.
        let parquet_writer_builder = ParquetWriterBuilder::new_with_match_mode(
            WriterProperties::default(),
            table.metadata().current_schema().clone(),
            FieldMatchMode::Name,
        );

        let rolling_writer_builder = RollingFileWriterBuilder::new_with_default_file_size(
            parquet_writer_builder,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())?,
            DefaultFileNameGenerator::new(
                topic.to_owned(),
                Some(format!("{partition:0>10}-{offset:0>20}")),
                DataFileFormat::Parquet,
            ),
        );

        let mut data_file_writer = DataFileWriterBuilder::new(rolling_writer_builder)
            .build(None)
            .await
            .inspect_err(|err| error!(?err))?;

        data_file_writer
            .write(record_batch)
            .await
            .inspect_err(|err| debug!(?err))?;

        let data_files = data_file_writer
            .close()
            .await
            .inspect(|data_files| debug!(data_files = data_files.len()))
            .inspect_err(|err| debug!(?err))?;

        let commit_uuid = Uuid::now_v7();
        debug!(%commit_uuid);

        let tx = Transaction::new(&table);

        let tx = tx
            .fast_append()
            .set_commit_uuid(commit_uuid)
            .add_data_files(data_files)
            .apply(tx)
            .inspect_err(|err| debug!(?err))?;

        tx.commit(self.catalog.as_ref())
            .await
            .inspect_err(|err| debug!(?err))
            .map_err(Into::into)
            .and(Ok(()))
    }

    async fn maintain(&self) -> Result<()> {
        Ok(())
    }

    async fn lake_type(&self) -> Result<LakeHouseType> {
        Ok(LakeHouseType::Iceberg)
    }
}

#[cfg(test)]
mod tests;
