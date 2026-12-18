# Data lake

A broker started with the `iceberg`, `delta` or `parquet` subcommand writes each record of a
topic that has a [schema](schema-registry.md) to a table or a file for that topic, as well as
to the topic. [Commands](commands.md#broker) shows how to start such a broker. The broker only
adds rows to a table. It does not update or delete them.

- [Where the broker writes](#where-the-broker-writes)
- [Column types of a JSON Schema topic](#column-types-of-a-json-schema-topic)
- [Removing records from a topic](#removing-records-from-a-topic)
- [Removing data from a table](#removing-data-from-a-table)

## Where the broker writes

| Format | Table or file |
| --- | --- |
| Apache Iceberg | The table named after the topic, in the namespace `--namespace` (default `nisshi`), in the catalog `--catalog`. |
| Delta Lake | The table at `<location>/<database>.<topic>`, where `<location>` is `--location` and `<database>` is `--database` (default `nisshi`). The broker does not register the table in a catalog, so a query engine reads it by its path. |
| Apache Parquet | One file for each batch of records, under `<location>/<topic>/<partition>/`, where `<location>` is `--location` and `<partition>` is the partition number, padded with zeros. For an `s3://` location, `<location>` is the bucket alone: the broker ignores the location's path. |

Each row has a `meta` column with the record's partition (`meta.partition`) and a timestamp
(`meta.timestamp`). The type of `meta.timestamp` depends on the topic's schema:

- Avro and Protocol Buffers: the record's timestamp, in microseconds, as a timestamp without a
  time zone.
- JSON Schema: the record's timestamp, in microseconds, in UTC: Apache Iceberg's
  `timestamptz` and Delta Lake's `timestamp`.

## Column types of a JSON Schema topic

The broker takes the type of each column from the topic's schema, not from the values of a batch,
so every batch of a topic has the same columns. A table has a `key` column if the schema has a
`key` property, and a `value` column if it has a `value` property.

| Schema | Column |
| --- | --- |
| `boolean`, `integer`, `number`, `string` | Boolean, 64-bit integer, 64-bit float, string |
| `string` with `format` `date-time` | Timestamp in microseconds, in UTC. The broker converts an offset to UTC and drops any digits after the microsecond. |
| `string` with `format` `date` | Date |
| `string` with any other `format` | String |
| A string, Boolean or numeric `const`, or an `enum` whose values one of those types holds | That type: a string, boolean, 64-bit integer or 64-bit float. An `enum` of integers and numbers is a float. |
| A type and `null`, in a type list or in `oneOf` or `anyOf` | The type, which holds a JSON `null` as a null |
| `object` with `properties` | Struct of the declared properties. The table does not store a property that the schema does not declare. |
| `object` with only `additionalProperties` | Map from string keys to the values' type |
| `array` with `items` | List of the items' type |
| `array` without `items` | List of each item's JSON text |
| `allOf` | The type that all of its schemas share. For objects, a struct of the properties of each. |
| `anyOf` or `oneOf` of types that one type holds | That type, for example a float for an integer or a number |
| `then` and `else`, a dependent schema | A type that holds the value of either branch. If only one branch declares a property and the other allows any value for it, the property's column holds JSON text. A `then` without an `else` allows any value, unless the object forbids other properties. |
| `$ref` to `#`, `#/$defs/...`, `#/definitions/...` or an `$anchor` | The referenced schema's type. Where a `$ref` refers to a schema that it is part of, the column holds JSON text from there down. |
| Any other schema | String of the value's JSON text |

A property gets its type from any keyword that gives one, such as a `$ref` or an `allOf`, so it
needs no `type` of its own. A schema has no single type, and its column holds JSON text, when it
is any of these:

- an empty schema, `true`, `false`, or `null` alone
- `not`
- a type list, `anyOf` or `oneOf` of types that no one type holds, such as a string or a number
- an object property that one `anyOf` or `oneOf` branch declares, where another branch allows
  other properties
- a tuple: `prefixItems`, or a draft 7 `items` array
- an object with `patternProperties`, also in an `allOf` branch without a `type`
- an object with neither `properties` nor `additionalProperties`
- an object with `additionalProperties` or `unevaluatedProperties` other than `false` beside
  `properties`, or `unevaluatedProperties` beside a `$dynamicRef` or a `$recursiveRef`
- a keyword of one type without that `type`, such as `properties` without `"type": "object"`
  or `items` without `"type": "array"`, because the schema then admits a value of any other type
- a schema with no keyword that gives a type
- a `$ref` to another file, or through a nested schema with an `$id` of its own
- a nested schema with an `$id` of its own and a `$schema` that names another draft than the
  root's

The broker reads each keyword as the schema's draft (`$schema`, default 2020-12) defines it:

- `const` from draft 6, and `if`, `then` and `else` from draft 7
- `dependentSchemas` and `unevaluatedProperties` from draft 2019-09, and a schema in
  `dependencies` in every draft
- up to draft 7, a `$ref` replaces the keywords beside it

A produce to the topic fails, although the batch is valid for the schema, when the batch holds:

- a number that the broker's 64-bit float changes, positive or negative, in any column: an
  integer that the float rounds, such as `9007199254740993.0`, `9007199254740993e0` or
  `18446744073709551617`, or a fraction that the float rounds to an integer, such as
  `4503599627370496.1` or `1.00000000000000001`. The broker reads a number as a 64-bit float,
  unless the number is an integer written without a fraction or an exponent in the range of a
  64-bit integer. It checks every number of the record, also one in a property that no column
  stores. An integer written with an exponent whose magnitude is at least 2^63, such as `1e23`
  or `6.02e23`, is not refused if its float is outside the range of a signed 64-bit integer:
  the broker reads it as the nearest float, as it reads `0.1`.
- an integer outside the range of a signed 64-bit integer, -2^63 through 2^63 - 1, in an
  `integer` column. Neither lake has an unsigned 64-bit type.
- an integer written without a fraction or an exponent that a 64-bit float would round, in a
  `number` column, such as 2^53 + 1.
- more than 13,107,200 values in the batch's Arrow columns. Each record's metadata takes six.
  Each struct, list and map takes one, and so does each declared field, item, map key and map
  value in it. A column of JSON text takes one, whatever the text holds. A property that the
  schema does not declare takes none, and a declared one that a record leaves out takes one null,
  as does each field nested in it. A batch of small records, with a schema of many properties,
  would otherwise take far more memory than the batch.

The broker checks each batch on its own, before it reserves the batch's offsets and before it
merges the batch with other producers' batches, so a batch that it refuses takes no offsets and
fails no other producer. It answers each of these with `INVALID_RECORD`, which a producer does
not retry. For a batch with too many values, the response's error message says to send fewer
records in each batch: lower the producer's `batch.size`. If the batch holds one record, the
message says instead that no batch can hold the record, and that the record or the topic's
schema has to change. The broker does not answer `MESSAGE_TOO_LARGE`, because the Java producer
splits a batch that fails with it only to fit `batch.size`, so it sends a batch that already fits
again unchanged until its delivery timeout. The broker's log names the column of a refused value,
such as `value.order.amount`, and the reason. For a number that the float changes, the log names
only `key` or `value`, not the property, because the broker checks the numbers in the record's
text before it reads any column, and the error that it logs holds no part of the record.

On S3, Google Cloud Storage and memory, the broker can merge the batches that producers without
idempotence, such as a producer with `enable.idempotence=false`, send to one partition at the
same time. The lake then converts the merged batch at once, and two batches that each fit can
together hold more than 13,107,200 values. The lake write of the merged batch then fails after the
broker has reserved its offsets. Each producer in the merged batch gets `UNKNOWN_SERVER_ERROR`,
which a producer does not retry, the broker stores none of the records, in the topic or in the
lake, and the reserved offsets stay empty. A smaller `batch.size` makes this less likely. The
PostgreSQL and libSQL engines do not merge batches.

A `number` column stores any other number as the nearest 64-bit float, as it stores `0.1` or
`6.02e23`, and an `integer` column stores an integer written with a fraction or an exponent,
such as `1e18`.

A table keeps the column types of the schema that created it. If a later schema gives a column
another type, each produce to the topic fails with `UNKNOWN_SERVER_ERROR`, and the broker's log
names the column and both types. An Apache Iceberg table also refuses a batch whose fields differ
from its own in name or in order. The broker never changes a column's type. It adds a column to a
Delta Lake table for a new top-level property.

Apache Parquet has no table, and the broker checks nothing against earlier files: each batch is a
file with the column types of its own schema. Files of different types can then share a topic's
directory, and a reader that merges their schemas may fail.

### Limits on declaring columns

The broker declares a topic's columns from its schema the first time that a produce to the topic
needs them, and it stops at two limits: 100,000 units of work, and a nesting depth of 128. On a
broker that writes a lake, a schema past either limit fails, with `UNKNOWN_SERVER_ERROR`, every
produce to a topic that validates its records, and the broker logs the reason. Every topic
validates, except one that sets `nisshi.schema.validation` to `false` without `nisshi.lake.sink`.
The broker does not write such a topic to the lake, so it does not declare the topic's columns,
and each produce to the topic succeeds. The broker logs a warning, once, that it does not write
the topic to the lake. A broker without a lake does not declare columns, so it only validates the
records.

The log names the limit that the schema reached:

- **Work.** Each subschema that the broker visits counts one, so a definition counts once for
  each `$ref` that reaches it, also through other definitions. The first `$ref` to an anchor in a
  schema resource visits every subschema of that resource. Each property shape that the
  broker copies or merges counts one as well: for `if`, `then` and `else`, for each dependent
  schema, and for each `anyOf` or `oneOf` alternative that it merges with the ones before it. A
  schema of a few hundred subschemas can reach the limit this way.
- **Depth.** Each subschema nested in another, and each `$ref` that the broker follows, counts one
  level.

To bring a schema within the limits, reuse fewer definitions inside other reused definitions, or
use fewer object alternatives and conditionals.

### Upgrading from a broker that took types from the values

An earlier version of the broker took a JSON Schema topic's column types from each batch's values,
and stored `meta.timestamp` as a string. Its table refuses the batches of this version, so each
produce to the topic fails. Write the topic to a new destination instead:

1. Choose a new destination: a new `--namespace` for Apache Iceberg, a new `--database` or
   `--location` for Delta Lake, or, for Apache Parquet, a `--location` in another S3 bucket or
   another local directory. The Parquet writer uses only the bucket of an `s3://` location, and
   starts each file's name at the topic, so a new path in the same bucket puts the new files
   among the old ones.
   The option applies to every topic that the broker writes.
2. Upgrade every broker that writes the topic, and point each at the new destination at the same
   time. A broker of the earlier version has no check, and would write its own types into the new
   table.
3. Keep the old table until you have copied its rows into the new one, or no longer need them,
   and checked the result.

Don't drop the old table to reuse its name. On a topic with `nisshi.lake.sink`, and on any topic
after retention has removed its records, the table holds the only copy of the records.

## Removing records from a topic

DeleteRecords, retention (`retention.ms` and `retention.bytes`) and compaction remove records
from the Kafka log only. The table keeps its rows. Only the PostgreSQL and SQLite engines apply
retention and compaction, as [Topic configuration](compatibility.md#topic-configuration)
describes.

A topic with `nisshi.lake.sink=true` stores its records only in the table, so the table holds
the only copy of them. The broker refuses, with `INVALID_RECORD`, a record of a JSON Schema
topic that the table would not hold whole: a key or a value that the schema has no `key` or
`value` property for, or an object property that its struct column does not declare. A struct
column must declare every property that a producer sends. A map column and a JSON text column
keep every key of their object, so the broker accepts any key there.

## Removing data from a table

The broker does not delete rows or files from a table. It does not expire Apache Iceberg
snapshots, and it does not vacuum a Delta Lake table. To remove data from a table, run the
table format's own commands in your query engine, outside Nisshi. To remove the rows that
retention removed from a topic, select them with a condition on `meta.timestamp`.

Both table formats remove data in two steps. A delete removes the rows from the table's current
version, and the old data files stay in storage, so that a query can still read an earlier
version of the table. A second command deletes those files.

### Apache Iceberg

1. Remove the rows with [`DELETE FROM`][iceberg-delete], through the catalog that the broker
   writes to, for example `DELETE FROM nisshi.<topic> WHERE <condition>` in Apache Spark.
2. Delete the old data files with the [`expire_snapshots`][iceberg-expire] procedure. It expires
   the snapshots older than its `older_than` argument (default: 5 days ago), keeps the last
   `retain_last` snapshots (default: 1), and deletes each data file that no remaining snapshot
   references.
3. Optionally, delete the files that no table metadata references, such as the files of a failed
   write, with the [`remove_orphan_files`][iceberg-orphan] procedure. By default it deletes only
   files older than 3 days.

### Delta Lake

1. Remove the rows with [`DELETE FROM`][delta-delete], by the table's path. For a broker started
   with `delta --location s3://lake`, run
   ``DELETE FROM delta.`s3://lake/nisshi.<topic>` WHERE <condition>`` in Apache Spark. The
   broker adds `/` between `--location` and the table name, so with a `--location` that ends in
   `/` the path has `//` in it. DuckDB 2.0 reads Delta Lake tables, and
   [does not support][duckdb-delta] `DELETE` on them.
2. Delete the old data files with [`VACUUM`][delta-vacuum]. It deletes the files that the table
   no longer references and that are older than the table's `delta.deletedFileRetentionDuration`
   (default: 7 days). Delta Lake does not run `VACUUM` by itself.

On the PostgreSQL, memory, S3 and Google Cloud Storage engines, the broker runs Delta Lake's
`OPTIMIZE` in its maintenance run. The SQLite engine does not. `OPTIMIZE` rewrites a table's
files, and the files that it replaces also stay in storage until `VACUUM` deletes them.

### Apache Parquet

The Parquet files belong to no table. Delete or rewrite the files under `--location` with your
storage's own tools.

[duckdb-delta]: https://duckdb.org/docs/2.0/core_extensions/delta.html#limitations
[delta-delete]: https://docs.delta.io/delta-update/#delete-from-a-table
[delta-vacuum]: https://docs.delta.io/delta-utility/#remove-files-no-longer-referenced-by-a-delta-table
[iceberg-delete]: https://iceberg.apache.org/docs/latest/spark-writes/#delete-from
[iceberg-expire]: https://iceberg.apache.org/docs/latest/spark-procedures/#expire_snapshots
[iceberg-orphan]: https://iceberg.apache.org/docs/latest/spark-procedures/#remove_orphan_files
