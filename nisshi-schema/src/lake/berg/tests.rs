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

use super::*;
use dotenv::dotenv;
use iceberg::spec::{NestedField, PrimitiveType, Type};
use iceberg::{
    ErrorKind, Namespace, TableCommit,
    memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalog},
};
use rand::{distr::Alphanumeric, prelude::*, rng};
use std::{
    assert_matches,
    env::var,
    fs::File,
    marker::PhantomData,
    str::FromStr as _,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};
use tracing::subscriber::DefaultGuard;
use tracing_subscriber::EnvFilter;

pub(crate) fn alphanumeric_string(length: usize) -> String {
    rng()
        .sample_iter(&Alphanumeric)
        .take(length)
        .map(char::from)
        .collect()
}

fn init_tracing() -> Result<DefaultGuard> {
    Ok(tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_level(true)
            .with_line_number(true)
            .with_thread_names(false)
            .with_env_filter(
                EnvFilter::from_default_env()
                    .add_directive(format!("{}=debug", env!("CARGO_CRATE_NAME")).parse()?),
            )
            .with_writer(
                thread::current()
                    .name()
                    .ok_or(Error::Message(String::from("unnamed thread")))
                    .and_then(|name| {
                        File::create(format!("../logs/{}/{name}.log", env!("CARGO_PKG_NAME"),))
                            .map_err(Into::into)
                    })
                    .map(Arc::new)?,
            )
            .finish(),
    ))
}

impl Iceberg {
    /// Removes the lake's namespace and purges each of its tables, so that
    /// a test leaves no namespace in the catalog.
    async fn drop_namespace(&self) -> Result<()> {
        let namespace = NamespaceIdent::new(self.namespace.clone());
        for table in self.catalog.list_tables(&namespace).await? {
            self.catalog.purge_table(&table).await?;
        }
        self.catalog
            .drop_namespace(&namespace)
            .await
            .map_err(Into::into)
    }
}

#[tokio::test]
async fn create_namespace() -> Result<()> {
    _ = dotenv().ok();
    let _guard = init_tracing()?;

    let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
    let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
    let warehouse = var("ICEBERG_WAREHOUSE").ok();
    let namespace = alphanumeric_string(5);
    debug!(catalog_uri, location_uri, ?warehouse, namespace);

    let schema_registry = Registry::from_str("memory://")?;

    let lake = Iceberg::new(
        Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
            .location(Url::parse(location_uri)?)
            .catalog(Url::parse(catalog_uri)?)
            .warehouse(warehouse.clone())
            .schema_registry(schema_registry)
            .namespace(Some(namespace.clone())),
    )
    .await?;

    let ident = lake.create_namespace().await?;
    lake.drop_namespace().await?;
    assert_eq!(namespace, ident.to_url_string());

    Ok(())
}

#[tokio::test]
async fn create_duplicate_namespace() -> Result<()> {
    _ = dotenv().ok();
    let _guard = init_tracing()?;

    let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
    let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
    let warehouse = var("ICEBERG_WAREHOUSE").ok();
    let namespace = alphanumeric_string(5);
    debug!(catalog_uri, location_uri, ?warehouse, namespace);

    let schema_registry = Registry::from_str("memory://")?;

    {
        let lake = Iceberg::new(
            Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                .location(Url::parse(location_uri)?)
                .catalog(Url::parse(catalog_uri)?)
                .warehouse(warehouse.clone())
                .schema_registry(schema_registry.clone())
                .namespace(Some(namespace.clone())),
        )
        .await?;

        let ident = lake.create_namespace().await?;
        assert_eq!(namespace, ident.to_url_string());
    }

    {
        let lake = Iceberg::new(
            Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                .location(Url::parse(location_uri)?)
                .catalog(Url::parse(catalog_uri)?)
                .warehouse(warehouse)
                .schema_registry(schema_registry)
                .namespace(Some(namespace.clone())),
        )
        .await?;

        let ident = lake.create_namespace().await?;
        lake.drop_namespace().await?;
        assert_eq!(namespace, ident.to_url_string());
    }

    Ok(())
}

#[tokio::test]
async fn create_table() -> Result<()> {
    _ = dotenv().ok();
    let _guard = init_tracing()?;

    let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
    let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
    let warehouse = var("ICEBERG_WAREHOUSE").ok();
    let namespace = alphanumeric_string(5);

    debug!(catalog_uri, location_uri, ?warehouse, namespace);

    let schema_registry = Registry::from_str("memory://")?;

    let lake_house = Iceberg::new(
        Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
            .location(Url::parse(location_uri)?)
            .catalog(Url::parse(catalog_uri)?)
            .namespace(Some(namespace.clone()))
            .schema_registry(schema_registry)
            .warehouse(warehouse.clone()),
    )
    .await?;

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
        ])
        .with_schema_id(1)
        .with_identifier_field_ids(vec![2])
        .build()?;

    let table_name = alphanumeric_string(5);

    let table = lake_house.load_or_create_table(&table_name, schema).await?;
    lake_house.drop_namespace().await?;
    assert_eq!(table_name, table.identifier().name());
    assert_eq!(namespace, table.identifier().namespace().to_url_string());

    Ok(())
}

#[tokio::test]
async fn create_duplicate_table() -> Result<()> {
    _ = dotenv().ok();
    let _guard = init_tracing()?;

    let catalog_uri = &var("ICEBERG_CATALOG").unwrap_or("http://localhost:8181".into())[..];
    let location_uri = &var("DATA_LAKE").unwrap_or("s3://lake".into())[..];
    let warehouse = var("ICEBERG_WAREHOUSE").ok();
    let namespace = alphanumeric_string(5);
    let table_name = alphanumeric_string(5);

    debug!(catalog_uri, location_uri, ?warehouse, namespace, table_name);

    let schema_registry = Registry::from_str("memory://")?;

    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "foo", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(2, "bar", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(3, "baz", Type::Primitive(PrimitiveType::Boolean)).into(),
        ])
        .with_schema_id(1)
        .with_identifier_field_ids(vec![2])
        .build()?;

    {
        let lake_house = Iceberg::new(
            Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                .location(Url::parse(location_uri)?)
                .catalog(Url::parse(catalog_uri)?)
                .warehouse(warehouse.clone())
                .schema_registry(schema_registry.clone())
                .namespace(Some(namespace.clone())),
        )
        .await?;

        let table = lake_house
            .load_or_create_table(&table_name, schema.clone())
            .await?;
        assert_eq!(table_name, table.identifier().name());
        assert_eq!(namespace, table.identifier().namespace().to_url_string());
    }

    {
        let lake_house = Iceberg::new(
            Builder::<PhantomData<Url>, PhantomData<Url>, PhantomData<Registry>>::default()
                .location(Url::parse(location_uri)?)
                .catalog(Url::parse(catalog_uri)?)
                .namespace(Some(namespace.clone()))
                .schema_registry(schema_registry)
                .warehouse(warehouse),
        )
        .await?;

        let table = lake_house.load_or_create_table(&table_name, schema).await?;
        lake_house.drop_namespace().await?;
        assert_eq!(table_name, table.identifier().name());
        assert_eq!(namespace, table.identifier().namespace().to_url_string());
    }

    Ok(())
}

#[test]
fn url_parse() -> Result<()> {
    let uri = Url::parse("http://localhost:8181")?;
    assert_eq!("http://localhost:8181/", uri.as_str());
    assert_eq!("http", uri.scheme());
    assert!(uri.has_host());
    assert_eq!(Some("localhost"), uri.host_str());
    assert_eq!(Some(8181), uri.port());
    assert_eq!("/", uri.path());

    let uri = Url::parse("http://localhost:8181/catalog")?;
    assert_eq!("http://localhost:8181/catalog", uri.as_str());
    assert_eq!("http", uri.scheme());
    assert!(uri.has_host());
    assert_eq!(Some("localhost"), uri.host_str());
    assert_eq!(Some(8181), uri.port());
    assert_eq!("/catalog", uri.path());

    Ok(())
}

/// Returns an empty in-memory catalog, with its warehouse in memory.
async fn memory_catalog() -> Result<MemoryCatalog> {
    MemoryCatalogBuilder::default()
        .load(
            "memory",
            HashMap::from([(
                MEMORY_CATALOG_WAREHOUSE.to_owned(),
                String::from("memory://warehouse"),
            )]),
        )
        .await
        .map_err(Into::into)
}

/// A catalog whose existence checks answer `false` for a set number of calls, and then ask
/// its memory catalog. A missed check acts as a check that runs just before another produce
/// creates the namespace or the table, so a test can lose a create race on demand.
#[derive(Debug)]
struct CatalogWithMissedChecks {
    memory: MemoryCatalog,
    namespace_checks_to_miss: AtomicUsize,
    table_checks_to_miss: AtomicUsize,
}

impl CatalogWithMissedChecks {
    async fn new(namespace_checks_to_miss: usize, table_checks_to_miss: usize) -> Result<Self> {
        Ok(Self {
            memory: memory_catalog().await?,
            namespace_checks_to_miss: AtomicUsize::new(namespace_checks_to_miss),
            table_checks_to_miss: AtomicUsize::new(table_checks_to_miss),
        })
    }
}

/// Returns whether the next check misses, and counts it against `checks_to_miss`.
fn check_misses(checks_to_miss: &AtomicUsize) -> bool {
    checks_to_miss
        .try_update(Ordering::SeqCst, Ordering::SeqCst, |count| {
            count.checked_sub(1)
        })
        .is_ok()
}

#[async_trait]
impl Catalog for CatalogWithMissedChecks {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.memory.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.memory.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.memory.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        if check_misses(&self.namespace_checks_to_miss) {
            Ok(false)
        } else {
            self.memory.namespace_exists(namespace).await
        }
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.memory.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.memory.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.memory.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.memory.create_table(namespace, creation).await
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.memory.load_table(table).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.memory.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.memory.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        if check_misses(&self.table_checks_to_miss) {
            Ok(false)
        } else {
            self.memory.table_exists(table).await
        }
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.memory.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.memory.register_table(table, metadata_location).await
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.memory.update_table(commit).await
    }
}

fn race_lake(catalog: CatalogWithMissedChecks, namespace: &str) -> Result<Iceberg> {
    Ok(Iceberg {
        catalog: Arc::new(catalog),
        namespace: namespace.to_owned(),
        tables: Arc::default(),
        schema_registry: Registry::from_str("memory://")?,
    })
}

fn race_table_creation(name: &str) -> Result<TableCreation> {
    Ok(TableCreation::builder()
        .name(name.to_owned())
        .schema(race_schema()?)
        .build())
}

fn race_schema() -> Result<Schema> {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "bar", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .with_schema_id(1)
        .build()
        .map_err(Into::into)
}

#[tokio::test]
async fn create_namespace_uses_the_namespace_that_won_a_create_race() -> Result<()> {
    let namespace = alphanumeric_string(5);
    let namespace_ident = NamespaceIdent::new(namespace.clone());

    let catalog = CatalogWithMissedChecks::new(1, 0).await?;
    _ = catalog
        .memory
        .create_namespace(&namespace_ident, HashMap::new())
        .await?;

    let lake = race_lake(catalog, &namespace)?;

    assert_eq!(namespace_ident, lake.create_namespace().await?);

    Ok(())
}

#[tokio::test]
async fn load_or_create_table_loads_the_table_that_won_a_create_race() -> Result<()> {
    let namespace = alphanumeric_string(5);
    let namespace_ident = NamespaceIdent::new(namespace.clone());
    let table_name = alphanumeric_string(5);

    let catalog = CatalogWithMissedChecks::new(0, 1).await?;
    _ = catalog
        .memory
        .create_namespace(&namespace_ident, HashMap::new())
        .await?;
    let winner = catalog
        .memory
        .create_table(&namespace_ident, race_table_creation(&table_name)?)
        .await?;

    let lake = race_lake(catalog, &namespace)?;

    let table = lake
        .load_or_create_table(&table_name, race_schema()?)
        .await?;
    assert_eq!(winner.identifier(), table.identifier());
    assert_eq!(winner.metadata_location(), table.metadata_location());

    Ok(())
}

#[tokio::test]
async fn load_or_create_table_returns_the_create_error_when_the_table_is_missing() -> Result<()> {
    let namespace = alphanumeric_string(5);
    let namespace_ident = NamespaceIdent::new(namespace.clone());
    let table_name = alphanumeric_string(5);

    // Both table checks miss, so the table that makes the create fail stays hidden.
    let catalog = CatalogWithMissedChecks::new(0, 2).await?;
    _ = catalog
        .memory
        .create_namespace(&namespace_ident, HashMap::new())
        .await?;
    _ = catalog
        .memory
        .create_table(&namespace_ident, race_table_creation(&table_name)?)
        .await?;

    let lake = race_lake(catalog, &namespace)?;

    assert_matches!(
        lake.load_or_create_table(&table_name, race_schema()?).await,
        Err(Error::Iceberg(err)) if err.kind() == ErrorKind::TableAlreadyExists
    );

    Ok(())
}

mod sink;
mod table_check;
