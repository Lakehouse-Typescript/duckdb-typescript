# SQL and compatibility

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Queries](#queries) · [Catalog and writes](#catalog-and-writes) · [Files and storage](#files-and-storage) · [Compatibility checks](#compatibility-checks)

DuckDB TypeScript targets embedded analytics on Node.js. This guide describes the implemented subset and the boundaries of the reference checks.

## Queries

| Area | Supported forms |
| --- | --- |
| Sources | Tables, views, CTEs, recursive CTEs, subqueries, `VALUES`, `range`, `generate_series`, `unnest` and file scans |
| Projections | `FROM` first, `* EXCLUDE`, `* REPLACE`, `* RENAME`, star patterns with `LIKE`, `ILIKE`, `GLOB` or `SIMILAR TO`, `COLUMNS` with patterns, lists or wildcards, aliases, `DISTINCT` and `DISTINCT ON` |
| Joins | Inner, cross, outer, semi, anti, `USING`, `NATURAL JOIN`, `ASOF JOIN` and `ASOF LEFT JOIN` with an inequality and optional equality keys |
| Aggregation | `GROUP BY ALL`, `HAVING`, `FILTER`, distinct aggregates, ordered lists and strings, `arg_min`, `arg_max`, median and statistics |
| Windows | Ranking, offsets, aggregates, partitions, ordering, frames and `QUALIFY` |
| Combining results | `UNION`, `UNION ALL BY NAME`, `INTERSECT`, `EXCEPT`, `ORDER BY ALL`, `LIMIT`, top-level percentage limits and `OFFSET` |
| Reshaping | Standalone `PIVOT` on one field with optional `IN` values, named aggregates and grouping fields. Standalone `UNPIVOT` on an explicit field list |
| Expressions | Arithmetic, comparisons, SQL null logic, `CASE`, `IF`, `CAST`, `TRY_CAST`, text, date parts, date differences, list operations, lambdas, structs, JSON extraction and scalar macros |

```sql
CREATE TABLE sales AS
SELECT * FROM (VALUES
  ('Paris', 2025, 8), ('Paris', 2026, 11), ('Oslo', 2026, 12)
) t(city, yr, amount);

PIVOT sales ON yr USING sum(amount) GROUP BY city ORDER BY city;

SELECT city, yr, amount
FROM sales
QUALIFY row_number() OVER (PARTITION BY city ORDER BY amount DESC) = 1
ORDER BY city;
```

The pivot returns a row per city with columns `2025` and `2026`. The window query returns the largest sale per city.

You can reuse an earlier expression in the same projection, as in
`SELECT price * qty AS subtotal, subtotal + tax AS total FROM orders`.
An input field named `subtotal` takes priority. To reuse the result of a volatile
function such as `random()`, compute it once in a subquery and reference the
projected field in the outer query. This keeps each displayed value consistent
with its filters and calculations. In an explicit select list, `GROUP BY ALL`
uses input-dependent expressions as keys and evaluates standalone values such
as `random()` for each output row.

Use `arbitrary(status ORDER BY ts DESC)` for the latest status, including a
recorded `NULL`. Use `any_value(status ORDER BY ts DESC)` for the latest
non-null status. Both accept `FILTER` and also work over ordered window frames.

For a grouped report, `arg_max(owner, ts ORDER BY position DESC)` picks the
owner at the latest timestamp, using the largest source position to break ties.
`arg_min` picks the earliest timestamp. Both use rows with a known owner and
timestamp. Use `arg_max_null` or `arg_min_null` to include an unassigned owner.

`count_if(predicate)` and `countif(predicate)` count true values. A group with
only false and null predicates returns zero if at least one is false. Empty
groups and groups of entirely null predicates return `NULL`. Use a boolean
condition such as `amount > 0` for numeric inputs.

`date_diff` and `datediff` count boundaries through microseconds, including
before 1970. For example, the last microsecond of 1969 and midnight on
1 January 1970 are one microsecond apart and cross one day boundary. Give at
least one endpoint a type such as `DATE` or `TIMESTAMP`. For two `TIME` values,
use clock units from hours through microseconds.

Give each pivot key an alias to keep report columns stable. SQL `NULL` and the text
`'null'` each get their own total. This query returns `missing = 125` and `literal = 225`.

```sql
PIVOT (VALUES (NULL, 125), ('null', 225)) AS orders(channel, cents)
ON channel IN (NULL AS missing, 'null' AS literal)
USING sum(cents);
```

Generated names use suffixes such as `_1` and `_2` for collisions. With several measures,
use `USING sum(cents) AS paid, count(*) AS orders` for labels such as `missing_paid`.
You can use signed numbers, dates and timezone-free timestamps as keys. A `VALUES`
column containing both `DECIMAL` and `DOUBLE` keys uses `DOUBLE` labels, so `2.50`
and `1e-7` appear as `2.5` and `1e-07`. Give each `IN` value one entry.

Use a constant pattern to select fields by name. For example, `SELECT * ILIKE 'net%' FROM sales` picks up both `net_usd` and `Net_EUR`. Put `NOT` before the pattern operator to select the other fields. Use `SELECT * EXCLUDE notes RENAME customer_id AS id FROM sales` to change the output names in place. A direct `COLUMNS(* RENAME customer_id AS id)` projection also preserves the field order.

Use `COLUMNS` to apply one expression to several fields. This query produces `total_net` and `total_tax` with values 30 and 6.

```sql
SELECT sum(COLUMNS('^amount_(.*)')) AS "total_\1"
FROM (VALUES (10,2), (20,4)) t(amount_net, amount_tax);
```

Column patterns use JavaScript regular expressions. Percentage limits round the row count down before applying the offset. Simple column selections from stored tables use the current snapshot's exact count so ordered limits can select the top rows directly. Filtered and grouped queries evaluate once to count the result.

With `USING` and `NATURAL JOIN`, each shared key appears once in `SELECT *`. For example, after `orders FULL JOIN shipments USING (id)`, `id` identifies rows from either table. Use `orders.id` and `shipments.id` to see the original keys separately.

### Integer arithmetic

Addition, subtraction, multiplication and signed negation check the result
against the expression's integer type. A small integer literal in a `SELECT`
or `VALUES` column uses `INTEGER`. In arithmetic, a literal that fits the
other operand takes its type. A write that exceeds the range keeps
every original row intact. Choose a wider type before the operation when the
result needs more room. For example, `SELECT 2147483647::BIGINT + 1` returns
`2147483648`.

Use `CAST` or `TRY_CAST` to read decimal, scientific, hexadecimal and binary
text as integers. Decimal text rounds ties away from zero, so `'1.5'::INTEGER`
returns `2` and `'-1.5'::INTEGER` returns `-2`. A separator can sit between
digits, as in `'0xFF_FF'::BIGINT`. For a column of mixed inputs,
`TRY_CAST(raw_id AS UBIGINT)` keeps valid IDs exact and returns `NULL` for
each invalid or out-of-range value.

Integer columns apply the same conversions in `INSERT` and `UPDATE`. Decimal
values round ties away from zero and floating-point values round ties to even.
For example, writing `2.5` stores `3`, while writing `2.5::DOUBLE` stores `2`.
An `INSERT SELECT` computes the source expression before rounding the result.
Typed literals such as `INTEGER '1e2'` and `UINT8 '0xFF'` also work.

Integer sums use a widened accumulator. The Arrow representation for `HUGEINT` is a scale-zero Decimal256 with at least 39 digits. The row API converts those values to integers, including within lists and structs.

For integer inputs, `//` and `divide(a, b)` truncate toward zero. The remainder
from `%` has the sign of the dividend. These operations preserve `HUGEINT`
results, including integer sums. For example, `SELECT sum(i) // 2, sum(i) / 2
FROM range(6) t(i)` returns `7` and `7.5`.

`HUGEINT` stores signed 128-bit values from −2¹²⁷ through 2¹²⁷ − 1. Table writes check the range before publishing a batch. Previous rows stay intact until the check passes. Use `TRY_CAST(raw_id AS HUGEINT)` to turn out-of-range input into `NULL` while keeping valid IDs.

## Catalog and writes

- Create schemas, regular and temporary tables, tables from queries, views and scalar SQL macros. Use `CREATE OR REPLACE`, `IF NOT EXISTS` and `DROP` for lifecycle operations.
- Insert by position or name, use `DEFAULT` in individual values and assignments, update rows, delete rows and truncate tables. Use `RETURNING` with columns and scalar expressions to get one result per affected row.
- Filter `UPDATE` and `DELETE` with `IN`, `NOT IN` and correlated `EXISTS` or `NOT EXISTS` subqueries. Use scalar queries and correlated aggregates in `SET`. Each statement reads the original rows and reports the affected count or the requested `RETURNING` columns.
- Enforce `NOT NULL`, single or composite primary keys, unique keys and scalar `CHECK` constraints. `INSERT OR IGNORE` and `ON CONFLICT DO NOTHING` skip conflicting keys. [Choose a conflict target](GUIDE.md#replay-a-batch) with `ON CONFLICT (tenant, id) DO NOTHING`. `INSERT OR REPLACE` works with a single conflict key.
- Replay batches against the primary and unique keys in the current snapshot. Appends reuse those indexes and evaluate row checks on incoming data. With `INSERT OR REPLACE`, the first row for each key supplies the new values and existing rows keep omitted columns.
- Inspect user objects with `SHOW TABLES`, `DESCRIBE`, `PRAGMA table_info`, `duckdb_tables()`, `duckdb_columns()`, `duckdb_views()`, `duckdb_schemas()` and selected `information_schema` fields.
- Use `EXPLAIN` and `EXPLAIN ANALYZE` to inspect the shared planner's operators. Register TypeScript functions with `registerFunction` and the exported `udf`, `asyncUdf` and `udaf` builders.

## Files and storage

| Format | Read | Write |
| --- | --- | --- |
| CSV | `read_csv`, `read_csv_auto`, `csv_scan`, `union_by_name`, `filename`, `all_varchar`, `sample_size`, header and delimiter options, null text and quoted newlines | `COPY ... TO` with header, delimiter, null text and compression options |
| JSON | `read_json`, `read_json_auto`, `read_ndjson`, object arrays and line-delimited objects | Line-delimited objects |
| Parquet | `read_parquet` and `parquet_scan` with paths, lists, globs, `union_by_name` and `filename` | `COPY ... TO` with codec, compression level and row group size |
| Arrow IPC | `read_arrow` and `registerArrow` | `COPY ... TO` and `toArrow` |
| Iceberg | `iceberg_scan` on a local table or metadata JSON, with snapshot and timestamp selection | Use `iceberg-typescript` |
| Delta Lake | `delta_scan` on a local table, with version and timestamp selection | Use `delta-typescript` |
| DuckLake | [`registerDuckLake`](GUIDE.md#join-ducklake-and-paimon-snapshots) with a pinned table | Use `ducklake-typescript` |
| Paimon | [`registerPaimon`](GUIDE.md#join-ducklake-and-paimon-snapshots) with a table handle | Use `paimon-typescript` |
| Avro | `read_avro` | Use a Parquet or Arrow export for interchange |

File paths also work directly in `FROM 'events.parquet'`. For predictable CSV imports, the default is a header and a comma delimiter. Set `header=false` for a file starting with data and `delim='|'` for pipe-separated values.

CSV inference samples up to 20,480 data rows per file. Padded codes such as
`001` and explicit prefixes such as `+44` keep their original text. Choose
`sample_size=-1` to include every row when inferring types, or
`all_varchar=true` to read every field as text with the selected null rules.
The reader reuses up to 1 MiB of decoded sample data and can reread longer samples.

For [evolving CSV exports](GUIDE.md#combine-csv-exports), set `union_by_name=true`.
The first spelling of each field becomes its output name. Missing fields hold
`NULL`. Use `filename=true` or a custom name such as `filename='origin'` for
the source path. Headerless columns now start at `column0` (previously
`column_1`), with zero padding for wide files. Repeated headers get a numeric
suffix, so a header of `a,b,a` yields `a,b,a_1`.

`read_json` and `read_json_auto` detect an array of objects or one object per line in each file. For example, `SELECT * FROM read_json_auto('logs/*.json*')` can combine `today.json` with `yesterday.json.gz`. The same syntax works with path lists and registered stores. For a known layout, set `format='array'` or `format='newline_delimited'` to skip detection.

JSON scans sample 20,480 records by default. Use `sample_size=-1` to include every record when inferring types, or supply a positive row count. A field of plain integers uses `BIGINT` or, for wider values, signed `HUGEINT`. This keeps adjacent 64-bit identifiers distinct during joins, grouping and `COPY`. The JavaScript API returns large integers as `bigint`. Fields with fractions or exponent notation in the sample use `DOUBLE`. Quote identifiers that need a text representation, such as codes with leading zeros.

Use `.dtsdb` for the local snapshot format and Parquet or Arrow for interchange with native DuckDB. The snapshot model suits databases that fit in memory. A commit rewrites the snapshot, so batch related writes inside a transaction. Conflict detection works at table granularity. Each file supports a single local writer, with additional in-process connections through `connect()`.

## Compatibility checks

Run `npm run test:reference` in the checkout to compare both engines. The script compares result values after converting safe bigint values to numbers and reading decimals as numbers. The queries include empty inputs, nulls, multiple group counts, window frames and sizes around 2,048 rows. A second sequence compares labels and values across table creation, inserts, updates, deletes, commits and rollbacks. It checks that both engines reject duplicate keys and failed `CHECK` constraints. The reference checks also compare integer overflow at signed and unsigned limits. Separate tests cover exact decimal strings and large integers. The file comparison reads native Snappy Parquet and writes Zstandard Parquet for native DuckDB to read.

The scope is SQL results and file exchange. Column labels, physical types, optimizer plans, error text, decimal precision rules and advanced syntax can vary across engines. The TypeScript API has its own connection and result types. Native database storage, extension loading, the complete DuckDB Node API, foreign key enforcement and general schema migrations belong to the native DuckDB workflow.
