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

//! Cases that store JSON values of a JSON Schema topic in a lake, and the check that each lake
//! runs on them.
//!
//! A case is one or more versions of the schema of a topic's value, each with the batches of
//! values that a producer sends, and the [`Expected`] outcome of storing them in order:
//!
//! - the validation of a batch fails with `INVALID_RECORD`, so the lake never sees it;
//! - the lake refuses a batch whose column types differ from the table's, and keeps the rows of
//!   the batches before it;
//! - the lake stores every batch, and the table holds the expected column type and rows.
//!
//! The `delta` and `berg` test targets each run every case through [`json_schema_cases`], so both
//! lakes give one expected result. Each module holds the cases of one page of the [JSON Schema
//! reference], and each case's doc comment says what it checks. The column type that each keyword
//! gives is in the table of `docs/data-lake.md`.
//!
//! [JSON Schema reference]: https://json-schema.org/understanding-json-schema/reference

pub(crate) mod annotations;
pub(crate) mod array;
pub(crate) mod between_batches;
pub(crate) mod composition;
pub(crate) mod conditionals;
pub(crate) mod enum_const;
pub(crate) mod formats;
pub(crate) mod numeric;
pub(crate) mod object;
pub(crate) mod string;
pub(crate) mod structuring;
pub(crate) mod types;

use std::{assert_matches, sync::Arc};

use arrow::{
    array::RecordBatch,
    datatypes::{DataType, Field, Fields},
    util::{display::FormatOptions, pretty::pretty_format_batches_with_options},
};
use bytes::Bytes;
use nisshi_sans_io::{
    ErrorCode,
    record::{Record, inflated::Batch},
};
use nisshi_schema::{Error, Registry, Result};

use super::ProducedVersion;
use object_store::{ObjectStoreExt as _, PutPayload, memory::InMemory, path::Path};
use serde_json::{Value, json};

/// The query that reads a case's table, named `t`, in the order that the records were produced.
///
/// Each record of a case has its own timestamp, one second after the record before it, so that
/// the order does not depend on how the lake lays out its files.
pub(crate) const SELECT_VALUES: &str = "select value from t order by meta.timestamp";

const BASE_TIMESTAMP: i64 = 1_234_567_890 * 1_000;
const MILLIS_PER_SECOND: i64 = 1_000;

/// What a lake holds after it stores a case's batches.
#[derive(Debug)]
pub(crate) struct Stored {
    /// The data type of the `value` column in the table's schema, as the lake records it.
    ///
    /// A query can read a column as another type: DataFusion reads a string column as
    /// `Utf8View`. So this type comes from the table's schema, not from a query.
    pub(crate) value_type: DataType,

    /// The rows of [`SELECT_VALUES`].
    pub(crate) rows: Vec<RecordBatch>,

    /// The error of the store that the lake refused, if any. The lake stores no batch after it,
    /// and [`Stored::rows`] holds what the table kept.
    pub(crate) refused: Option<Error>,
}

/// The schemas that a topic's value has, one after another, the batches of values that a
/// producer sends with each, and what the lake must do with them.
pub(crate) struct Case {
    pub(crate) versions: Vec<Version>,
    pub(crate) expected: Expected,
}

/// One schema of a topic's value, and the batches of values that a producer sends while the topic
/// has it.
pub(crate) struct Version {
    pub(crate) value_schema: Value,
    pub(crate) batches: Vec<Vec<Value>>,
}

/// The outcome of storing a case's batches in order.
pub(crate) enum Expected {
    /// The table's `value` column has this Arrow data type, and [`SELECT_VALUES`] formats as these
    /// lines, with a null as `NULL`.
    Stored {
        data_type: &'static str,
        rows: &'static [&'static str],
    },

    /// The store of a batch fails, because its type for the column at `column` differs from the
    /// table's. `table` and `batch` are the two types, in the names that both lakes give them,
    /// and the table keeps the rows of the batches before it, which [`SELECT_VALUES`] formats as
    /// `rows`.
    ColumnTypeMismatch {
        column: &'static str,
        table: &'static str,
        batch: &'static str,
        rows: &'static [&'static str],
    },

    /// The validation of a batch fails with `INVALID_RECORD`, so a produce of it fails, and the
    /// lake never sees it.
    InvalidRecord,
}

impl Case {
    /// Returns a case whose topic keeps one schema for its value.
    pub(crate) fn new(value_schema: Value, batches: Vec<Vec<Value>>, expected: Expected) -> Self {
        Self {
            versions: vec![Version {
                value_schema,
                batches,
            }],
            expected,
        }
    }

    /// Returns the batches of each version, with a registry for the version's schema. Each record
    /// has a timestamp one second after the record before it, across all versions.
    async fn produced_versions(&self, topic: &str) -> Result<Vec<ProducedVersion>> {
        let mut next_timestamp = BASE_TIMESTAMP;
        let mut produced = Vec::new();

        for version in &self.versions {
            let mut batches = Vec::new();
            for values in &version.batches {
                let base_timestamp = next_timestamp;
                let mut batch = Batch::builder().base_timestamp(base_timestamp);
                for value in values {
                    batch = batch.record(
                        Record::builder()
                            .timestamp_delta(next_timestamp - base_timestamp)
                            .value(serde_json::to_vec(value).map(Bytes::from)?.into()),
                    );
                    next_timestamp += MILLIS_PER_SECOND;
                }
                batches.push(batch.build()?);
            }

            produced.push(ProducedVersion {
                registry: version.registry(topic).await?,
                batches,
            });
        }

        Ok(produced)
    }
}

impl Version {
    async fn registry(&self, topic: &str) -> Result<Registry> {
        let schema = json!({
            "type": "object",
            "properties": { "value": self.value_schema }
        });

        let object_store = InMemory::new();
        _ = object_store
            .put(
                &Path::from(format!("{topic}.json")),
                serde_json::to_vec(&schema)
                    .map(Bytes::from)
                    .map(PutPayload::from)?,
            )
            .await?;
        Ok(Registry::new(object_store))
    }
}

/// Validates each batch of the case against its schema, stores the batches in order with
/// `store_and_select`, and checks what the lake does.
///
/// `store_and_select` stores the batches of each version through a lake house of its own, as a
/// broker that restarts with the version's schema does, all in one table for the topic. It
/// registers that table as `t`, and returns what the table holds.
pub(crate) async fn check(
    store_and_select: impl AsyncFnOnce(&str, Vec<ProducedVersion>) -> Result<Stored>,
    topic: &str,
    case: Case,
) -> Result<()> {
    let versions = case.produced_versions(topic).await?;

    let mut validation = Ok(());
    for version in &versions {
        for batch in &version.batches {
            validation = validation.and(version.registry.validate(topic, batch).await);
        }
    }

    if let Expected::InvalidRecord = case.expected {
        assert_matches!(validation, Err(Error::Api(ErrorCode::InvalidRecord)));
        return Ok(());
    }
    validation?;

    let stored = store_and_select(topic, versions).await;

    match case.expected {
        Expected::Stored { data_type, rows } => {
            let stored = stored?;
            if let Some(refused) = stored.refused {
                return Err(refused);
            }
            let stored_rows =
                pretty_format_batches_with_options(&stored.rows, &format_options())?.to_string();

            pretty_assertions::assert_eq!(
                without_metadata(&stored.value_type).to_string(),
                data_type
            );
            pretty_assertions::assert_eq!(stored_rows.trim().lines().collect::<Vec<_>>(), rows);
        }

        Expected::ColumnTypeMismatch {
            column,
            table,
            batch,
            rows,
        } => {
            let stored = stored?;
            assert_matches!(
                stored.refused,
                Some(Error::ColumnTypeMismatch {
                    column: ref mismatched,
                    table: ref table_type,
                    batch: ref batch_type,
                }) if mismatched == column
                    && lake_neutral(table_type) == table
                    && lake_neutral(batch_type) == batch
            );

            let stored_rows =
                pretty_format_batches_with_options(&stored.rows, &format_options())?.to_string();
            pretty_assertions::assert_eq!(stored_rows.trim().lines().collect::<Vec<_>>(), rows);
        }

        Expected::InvalidRecord => unreachable!("the check returns after the validation"),
    }

    Ok(())
}

/// Returns the name of a lake's type in the name that both lakes give it: Iceberg names a UTC
/// timestamp `timestamptz`, and Delta names it `timestamp`.
fn lake_neutral(name: &str) -> &str {
    if name == "timestamptz" {
        "timestamp"
    } else {
        name
    }
}

/// Returns how a case formats its rows: a null as `NULL`, so that it differs from an empty string
/// or list, which Arrow otherwise also formats as nothing.
fn format_options() -> FormatOptions<'static> {
    FormatOptions::new().with_null("NULL")
}

/// Returns the data type with the metadata of each nested field removed, and with `UTC` as the
/// name of the UTC time zone.
///
/// The metadata holds the field ids, which depend on how many fields the table has before the
/// `value` column, so a case compares names and types only. Iceberg names UTC `+00:00` and Delta
/// names it `UTC`, so a case expects one name for both.
fn without_metadata(data_type: &DataType) -> DataType {
    let field = |field: &Field| {
        Field::new(
            field.name(),
            without_metadata(field.data_type()),
            field.is_nullable(),
        )
    };

    match data_type {
        DataType::List(element) => DataType::List(Arc::new(field(element))),
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|nested| field(nested))
                .collect::<Fields>(),
        ),
        DataType::Map(entries, sorted) => DataType::Map(Arc::new(field(entries)), *sorted),
        DataType::Timestamp(unit, Some(zone)) if zone.as_ref() == "+00:00" => {
            DataType::Timestamp(*unit, Some(Arc::from("UTC")))
        }
        other => other.to_owned(),
    }
}

/// Defines a test module for each module of cases, with a test for each case, that runs the case
/// through the given function.
///
/// The function stores the batches of a case in one lake, as [`check`] describes. Each lake's
/// test target calls this macro once, so every lake runs every case.
#[macro_export]
macro_rules! json_schema_cases {
    ($store_and_select:ident) => {
        $crate::json_schema_cases!(
            @module $store_and_select;
            annotations;
            annotations_leave_the_column_type_unchanged,
            encoded_content_is_a_string,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            array;
            array_without_an_item_that_matches_contains_is_invalid,
            array_without_items_is_a_list_of_json_text,
            integer_and_string_items_are_json_text,
            item_beyond_a_closed_tuple_is_invalid,
            item_count_limits_leave_a_list_a_list,
            item_that_breaks_items_is_invalid,
            items_declare_a_list,
            items_that_contains_constrains_are_json_text,
            items_that_contains_counts_are_json_text,
            items_without_a_type_accept_any_value,
            list_of_lists_is_a_nested_list,
            repeated_item_is_invalid_under_unique_items,
            tuple_closed_by_items_false_is_json_text,
            tuple_closed_by_unevaluated_items_is_json_text,
            tuple_is_json_text,
            unique_items_leave_a_list_a_list,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            between_batches;
            integer_items_that_become_numbers,
            integer_map_values_that_become_numbers,
            integer_property_that_becomes_a_number,
            integers_then_floats_in_a_number_property,
            null_then_string_in_a_nullable_property,
            optional_property_left_out_then_present,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            composition;
            all_of_a_string_and_a_length_is_a_string,
            all_of_branch_of_pattern_properties_is_json_text,
            all_of_objects_is_a_struct_of_their_properties,
            any_of_a_string_or_a_number_is_json_text,
            any_of_branches_that_allow_other_properties,
            any_of_branches_that_forbid_other_properties,
            not_is_json_text,
            one_of_a_type_or_null_is_that_type,
            one_of_numbers_is_a_float,
            unevaluated_properties_beside_all_of,
            value_that_breaks_every_any_of_schema_is_invalid,
            value_that_breaks_one_all_of_schema_is_invalid,
            value_that_matches_not_is_invalid,
            value_that_matches_two_one_of_schemas_is_invalid,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            conditionals;
            dependent_required_leaves_the_struct_as_declared,
            dependent_schema_adds_its_properties_as_json_text,
            dependent_schema_narrows_only_the_values_with_its_property,
            then_and_else_add_their_properties_to_the_struct,
            then_narrows_only_the_values_that_meet_the_condition,
            value_that_breaks_the_branch_that_applies_is_invalid,
            value_without_its_dependent_required_property_is_invalid,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            enum_const;
            const_string_is_a_string,
            enum_of_mixed_types_is_json_text,
            enum_of_strings_is_a_string,
            value_other_than_the_const,
            value_outside_the_enum,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            formats;
            date_is_a_date_column,
            date_time_is_a_timestamp_in_utc,
            date_time_or_any_string_is_a_string,
            date_time_that_is_not_one_is_invalid,
            email_that_is_not_an_email_is_invalid,
            nullable_date_time_holds_a_null,
            other_formats_are_strings,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            numeric;
            multiple_of_leaves_a_float_column,
            number_at_the_exclusive_maximum_is_invalid,
            number_that_is_not_a_multiple_is_invalid,
            range_leaves_a_float_column,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            object;
            additional_properties_alone_are_a_map,
            additional_properties_beside_properties_are_json_text,
            additional_properties_false_keeps_the_struct,
            forbidden_additional_property_is_invalid,
            pattern_properties_are_json_text,
            pattern_property_of_the_wrong_type_is_invalid,
            properties_declare_a_struct,
            properties_without_a_type_accept_any_value,
            property_count_limits_leave_a_map_a_map,
            property_left_out_is_a_null,
            property_name_that_breaks_the_pattern_is_invalid,
            property_names_alone_are_json_text,
            property_of_the_wrong_type_is_invalid,
            required_property_left_out_is_invalid,
            undeclared_property_is_dropped,
            unevaluated_properties_false_keeps_the_properties_of_all_of,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            string;
            length_limits_leave_a_string_a_string,
            pattern_leaves_a_string_a_string,
            string_shorter_than_min_length_is_invalid,
            string_that_breaks_the_pattern_is_invalid,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            structuring;
            draft_4_ignores_const,
            draft_7_ref_to_definitions_is_the_definition,
            draft_7_tuple_is_json_text,
            recursive_ref_is_json_text_where_it_recurses,
            ref_to_an_anchor_is_the_anchored_schema,
            ref_to_defs_is_the_definition,
            ref_within_a_nested_resource_names_its_own_definition,
        );

        $crate::json_schema_cases!(
            @module $store_and_select;
            types;
            array_of_strings_is_a_list_of_strings,
            booleans_are_a_boolean_column,
            empty_schema_is_json_text,
            float_in_an_integer_property_is_invalid,
            integer_and_float_in_a_number_property_are_floats,
            integer_with_a_zero_fraction_is_an_integer,
            integers_are_an_integer_column,
            list_in_an_object_is_a_list_field,
            null_differs_from_an_empty_value,
            nullable_integer_holds_a_null,
            nullable_object_holds_a_null,
            nullable_property_that_is_only_null_or_left_out,
            numbers_with_fractions_are_a_float_column,
            object_is_a_struct,
            objects_in_an_array_are_a_list_of_structs,
            property_that_is_always_null_is_json_text,
            schema_true_is_json_text,
            string_in_a_boolean_property_is_invalid,
            string_in_a_number_property_is_invalid,
            string_or_number_is_json_text,
            strings_are_a_string_column,
        );
    };

    (@module $store_and_select:ident; $module:ident; $($case:ident),* $(,)?) => {
        mod $module {
            $(
                #[tokio::test]
                async fn $case() -> nisshi_schema::Result<()> {
                    _ = dotenv::dotenv().ok();
                    let _guard = $crate::common::init_tracing()?;
                    let topic = $crate::common::alphanumeric_string(8);
                    $crate::common::json_schema::check(
                        super::$store_and_select,
                        &topic,
                        $crate::common::json_schema::$module::$case(),
                    )
                    .await
                }
            )*
        }
    };
}
