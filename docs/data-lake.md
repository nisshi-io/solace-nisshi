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
| Apache Parquet | One file for each batch of records, under `<location>/<topic>/<partition>/`, where `<location>` is `--location` and `<partition>` is the partition number, padded with zeros. |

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
| `string` with any other `format`, or an `enum` or `const` of strings | String |
| A type and `null`, in a type list or in `oneOf` or `anyOf` | The type |
| `object` with `properties` | Struct of the declared properties. The table does not store a property that the schema does not declare. |
| `object` with only `additionalProperties` | Map from string keys to the values' type |
| `array` with `items` | List of the items' type |
| `allOf` | The type that all of its schemas share. For objects, a struct of the properties of each. |
| `anyOf` or `oneOf` of types that one type holds | That type, for example a float for an integer or a number |
| `dependentSchemas`, `then`, `else` | Their properties, added to the struct |
| `$ref` to `#`, `#/$defs/...`, `#/definitions/...` or an `$anchor` | The referenced schema's type |
| Any other schema | String of the value's JSON text |

A schema has no single type, and its column holds JSON text, when it is any of these:

- an empty schema, `true`, or `null` alone
- `not`
- a type list, `anyOf` or `oneOf` of types that no one type holds, such as a string or a number
- a tuple: `prefixItems`, or a draft 7 `items` array
- an object with `patternProperties`
- an object with neither `properties` nor `additionalProperties`
- an object with `additionalProperties` or `unevaluatedProperties` other than `false` beside
  `properties`
- a property without a `type`, `enum` or `const`
- a `$ref` to itself or to another file

A produce to the topic fails, although the batch is valid for the schema, when the batch holds:

- an integer outside the range of a signed 64-bit integer, in an `integer` column. Neither lake
  has an unsigned 64-bit type.
- an integer written with a fraction or an exponent, such as `9007199254740993.0` or `1e18`,
  from 2^53 up, in an `integer` column. The broker reads such a number as a 64-bit float, which
  holds every integer below 2^53 exactly, but can't show whether a larger one was rounded. Write a
  large integer without a fraction or an exponent.
- an integer written without a fraction or an exponent that a 64-bit float would round, in a
  `number` column, such as 2^53 + 1.
- more than 13,107,200 values in all. Each object, array and map is a value, and so is each
  property, item, map key and map value in it. A property that a record leaves out is a null
  value, and so is each property nested in it. Each record's metadata is six values. A batch of
  small records, with a schema of many properties, would otherwise take far more memory than the
  batch.

The broker checks these before it reserves the batch's offsets, and before it merges the batch
with other producers' batches, so a refused batch takes no offsets and fails no other producer.
It answers a batch with one of these values with `INVALID_RECORD`, and a batch with too many
values with `MESSAGE_TOO_LARGE`. The Java producer splits a batch that fails with
`MESSAGE_TOO_LARGE`, and sends each half again. The broker's log names the column of a refused
value, such as `value.order.amount`, and the reason.

A `number` column stores any other number as the nearest 64-bit float, as it stores `0.1`: a
number written with a fraction or an exponent, such as `9007199254740993.0`, which it stores as
2^53, and an integer beyond the range of a 64-bit integer.

A table keeps the column types of the schema that created it. If a later schema gives a column
another type, each produce to the topic fails, and the broker's debug log names the column. The
broker does not migrate a table: drop the table, or write to a new one. A table that an earlier
version of the broker wrote for a JSON Schema topic took its types from the values, so it fails
the same way.

## Removing records from a topic

DeleteRecords, retention (`retention.ms` and `retention.bytes`) and compaction remove records
from the Kafka log only. The table keeps its rows. Only the PostgreSQL and SQLite engines apply
retention and compaction, as [Topic configuration](compatibility.md#topic-configuration)
describes.

A topic with `nisshi.lake.sink=true` stores its records only in the table, so the table holds
the only copy of them. The broker refuses, with `INVALID_RECORD`, a record of a JSON Schema
topic that the table would not hold whole: a key or a value that the schema has no `key` or
`value` property for, or an object property that the schema does not declare. Declare every
property, or set `additionalProperties` to `false`, on such a topic.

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
