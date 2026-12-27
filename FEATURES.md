# SQL and compatibility

DuckDB TypeScript targets embedded analytics on Node.js. This guide describes the implemented subset and the boundaries of the reference checks.

## Queries

| Area | Supported forms |
| --- | --- |
| Sources | Tables, views, CTEs, recursive CTEs, subqueries, `VALUES`, `range`, `generate_series`, `unnest` and file scans |
| Projections | `FROM` first, `* EXCLUDE`, `* REPLACE`, `COLUMNS` with patterns, lists or wildcards, aliases, `DISTINCT` and `DISTINCT ON` |
| Joins | Inner, cross, outer, semi, anti, `ASOF JOIN` and `ASOF LEFT JOIN` with an inequality and optional equality keys |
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

Use `COLUMNS` to apply one expression to several fields. This query produces `total_net` and `total_tax` with values 30 and 6.

```sql
SELECT sum(COLUMNS('^amount_(.*)')) AS "total_\1"
FROM (VALUES (10,2), (20,4)) t(amount_net, amount_tax);
```

Column patterns use JavaScript regular expressions. Percentage limits materialize the input once, round the row count down and then apply the offset. Integer sums use a widened accumulator. The Arrow representation for `HUGEINT` is a scale-zero Decimal256 with at least 39 digits. The row API converts those values to integers, including within lists and structs.

## Catalog and writes

- Create schemas, regular and temporary tables, tables from queries, views and scalar SQL macros. Use `CREATE OR REPLACE`, `IF NOT EXISTS` and `DROP` for lifecycle operations.
- Insert by position or name, use `DEFAULT` in individual values and assignments, update rows, delete rows, truncate tables and project affected rows with `RETURNING`.
- Enforce `NOT NULL`, single or composite primary keys, unique keys and scalar `CHECK` constraints. `INSERT OR IGNORE` and `ON CONFLICT DO NOTHING` skip conflicting keys. `INSERT OR REPLACE` works with a single conflict key.
- Inspect user objects with `SHOW TABLES`, `DESCRIBE`, `PRAGMA table_info`, `duckdb_tables()`, `duckdb_columns()`, `duckdb_views()`, `duckdb_schemas()` and selected `information_schema` fields.
- Use `EXPLAIN` and `EXPLAIN ANALYZE` to inspect the shared planner's operators. Register TypeScript functions with `registerFunction` and the exported `udf`, `asyncUdf` and `udaf` builders.

## Files and storage

| Format | Read | Write |
| --- | --- | --- |
| CSV | `read_csv`, `read_csv_auto`, header and delimiter options, null text and quoted newlines | `COPY ... TO` with header, delimiter, null text and compression options |
| JSON | `read_json`, `read_json_auto`, `read_ndjson`, object arrays and line-delimited objects | Line-delimited objects |
| Parquet | `read_parquet` and `parquet_scan` with file paths, lists and globs | `COPY ... TO` with codec, compression level and row group size |
| Arrow IPC | `read_arrow` and `registerArrow` | `COPY ... TO` and `toArrow` |
| Avro | `read_avro` | Use a Parquet or Arrow export for interchange |

File paths also work directly in `FROM 'events.parquet'`. For predictable CSV imports, the default is a header and a comma delimiter. Set `header=false` for a file starting with data and `delim='|'` for pipe-separated values.

Use `.dtsdb` for the local snapshot format and Parquet or Arrow for interchange with native DuckDB. The snapshot model suits databases that fit in memory. A commit rewrites the snapshot, so batch related writes inside a transaction. Conflict detection works at table granularity. Each file supports a single local writer, with additional in-process connections through `connect()`.

## Compatibility checks

Run `npm run test:reference` in the checkout to compare both engines. The script compares result values after converting safe bigint values to numbers and reading decimals as numbers. The queries include empty inputs, nulls, multiple group counts, window frames and sizes around 2,048 rows. A second sequence compares labels and values across table creation, inserts, updates, deletes, commits and rollbacks. It checks that both engines reject duplicate keys and failed `CHECK` constraints. Separate tests cover exact decimal strings and large integers. The file comparison reads native Snappy Parquet and writes Zstandard Parquet for native DuckDB to read.

The scope is SQL results and file exchange. Column labels, physical types, optimizer plans, error text, decimal precision rules and advanced syntax can vary across engines. The TypeScript API has its own connection and result types. Native database storage, extension loading, the complete DuckDB Node API, foreign key enforcement and general schema migrations belong to the native DuckDB workflow.
