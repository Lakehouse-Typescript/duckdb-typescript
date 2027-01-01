# DuckDB SQL, file formats and transactions

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Features](FEATURES.md)

[Files](#files) · [Transactions](#transactions) · [SQL shell](#shell) · [Development](#development)

Use the [orders example](README.md#quick-start) for the prepared statement and Arrow snippets below.

## Querying

| Method | Result |
| --- | --- |
| `db.query(sql, params?, options?)` | A `QueryResult` with `rows`, `columns`, `rowCount` and `rowsChanged` |
| `db.sql` | SQL string and parameters, or a template tag that binds each expression as a value |
| `db.all(sql, params?)` | An array of row objects |
| `db.get(sql, params?)` | The first row or `undefined` |
| `db.exec(sql, params?)` | Completion of the statement or script |
| `db.prepare(sql)` | A reusable parsed statement with `query`, `run`, `all`, `get` and `close` |
| `db.stream(sql, params?, options?)` | An async iterator over rows |
| `db.batches(sql, params?, options?)` | An async iterator over Arrow record batches with independent buffers |
| `db.toArrow(sql, params?)` | A `Uint8Array` containing an Arrow IPC stream |

Bind values with `?` or numbered `$1` parameters and an array, or `$name` parameters and an object. A query with several statements returns the last result. Use a single statement for parameters.

Use `bigint` for integers outside JavaScript's safe range. Fractional numbers bind as decimals through 76 decimal places. Smaller fractions that require more places bind as `DOUBLE`, including `Number.MIN_VALUE`.

In SQL, exponent literals such as `1e-7` and `1.5E+308` use `DOUBLE`. Use a plain literal such as `1.50` for a fixed-scale decimal. A mixed comparison uses `DOUBLE`, while a direct `INSERT` converts each row to its destination column type.

For JSON extraction, bind an integer to select an array element or a string to select a key or path. For example, `-1` selects the last item and `'1'` selects the object key named `1`.

To try a prepared statement, place this block inside the quick start's `try` block, just after `db.register`.

```ts
const byCity = await db.prepare<{ city: string; amount: number }>(
  'SELECT city, amount FROM orders WHERE city = $city ORDER BY amount'
);
try {
  console.log(await byCity.all({ city: 'Oslo' }));
} finally {
  await byCity.close();
}
```

`register(name, rows, schema?)` creates a connection-local table. An explicit schema such as `{ id: DataType.Int32, note: DataType.Utf8 }` gives an empty table its column types. Use `append(name, rows)` for a batch of objects with matching keys. It writes by column name and returns the number of inserted rows.

### Exchange Arrow data

`registerArrow(name, data, options?)` accepts an Arrow IPC file or stream as a byte array. It also accepts an async iterable of stream chunks. Pass a signal to stop a pending read and release the input. A replacement table becomes visible once registration completes.

Run this inside the quick start’s `try` block to copy the orders through Arrow IPC. You can supply bytes from another Arrow producer in place of `db.toArrow()`.

```ts
const ipc = await db.toArrow('SELECT * FROM orders');
const signal = AbortSignal.timeout(5_000);
await db.registerArrow('orders_copy', ipc, { signal });
console.log(await db.get('SELECT count(*) AS n FROM orders_copy')); // { n: 3 }
```

## Files

### Combine CSV exports

An older file has the columns `sku,price,qty`. A newer file puts `qty` first
and adds `tax`. Read both by name and keep the file path for each line.
The query uses the original SKU spelling, including leading zeros.

```ts
const lines = await db.all(`
  SELECT sku, price * qty AS subtotal, subtotal + coalesce(tax, 0) AS total, origin
  FROM read_csv(?, union_by_name=true, filename='origin', sample_size=-1)
  ORDER BY sku, origin
`, [['orders-1.csv', 'orders-2.csv.gz']]);
```

For an order with `sku=001`, `price=100` and `qty=2`, the first file returns
`'001'` and a total of `200`. The same order with `tax=10` returns `210`.
For a text-only import, use `all_varchar=true` and cast the arithmetic
columns to the types you want.

### Read and write Parquet

With the quick start's `orders` table still registered, write it to Parquet and stream the totals back from disk.

```ts
await db.exec('COPY orders TO ? (FORMAT PARQUET, COMPRESSION ZSTD)', ['orders.parquet']);
for await (const row of db.stream(
  'SELECT city, sum(amount) AS total FROM read_parquet(?) GROUP BY ALL ORDER BY city',
  ['orders.parquet']
)) {
  console.log(row);
}
```

To combine Parquet exports from different dates, pass `union_by_name=true`.
Columns follow the order in which they first appear. The scan matches names
case-insensitively and fills missing fields with null. This also applies to
structs inside lists and maps. Add `filename=true`
for the file path or use a custom name to keep a physical `filename` column.

```ts
const rows = await db.all(
  "SELECT id, city, source_file FROM read_parquet(?, union_by_name=true, filename='source_file') ORDER BY id",
  ['orders/*.parquet']
);
```

Both `read_parquet` and `parquet_scan` accept local paths, registered store
URLs, globs and lists. Repeated paths contribute rows for each occurrence.
The scan plans each file from its metadata and reads projected columns on demand.

Run `node examples/parquet.mjs` for a self-contained [Parquet example](examples/parquet.mjs). It writes 10,000 readings to a temporary file. The window function ranks each sensor’s rows by descending ID, and `QUALIFY` keeps the latest reading for each sensor.

| Sensor | Latest ID | Reading |
| ---: | ---: | ---: |
| 0 | 9999 | 29997 |
| 1 | 9997 | 29991 |
| 2 | 9998 | 29994 |

Use `{ externalAccess: false }` to restrict SQL to the database and registered data. Use trusted SQL and bind input values.

**Database files.** `DuckDB.open('shop.dtsdb')` opens or creates a package-specific snapshot. By default each commit writes a checksummed replacement containing Arrow IPC streams, table definitions, views and macros. The file holds a complete database that loads into memory. A local writer owns a sidecar lock until close. `{ readOnly: true }` opens the last committed snapshot for reading. For native DuckDB databases, use DuckDB to export tables to Parquet, then read those files here. The two database formats are separate.

Writers resolve symbolic links to the same database and take one local
lock. Open hard-linked files with `{ readOnly: true }`. Close the writer before
restoring a backup. If the lock owner or database file changes while the writer
is open, reopen the database and review its current rows before retrying.
Recovery checks the owner of any interrupted lock takeover.

**Incremental commits.** Choose `await DuckDB.open('shop.dtsdb', { persistence: 'incremental' })`
for frequent changes to a small part of a database. Each commit compares the
serialized snapshot in memory and appends the changed 4 KiB pages to a
checksummed journal in the same file. A local 50,000-row ledger test wrote
7,150 bytes for a one-row update to an 802,725-byte file. The size depends on
the Arrow layout. A change that shifts many pages can approach a full write.
Unchanged tables reuse their encoded Arrow streams. A large unchanged
prefix can also reuse its checksum state. Allow memory for the previous and
current encoded snapshots. Each snapshot
and journal record fits in a 32-bit length field.

Readers open the latest complete commit. A writer trims an interrupted final
record before accepting new commits. Complete records require matching
checksums. The writer periodically compacts the journal by atomically replacing
it with one full record. Existing files retain their format on reopen. Pass
`persistence: 'snapshot'` or `persistence: 'incremental'` to convert the file on
the next successful change. Use snapshot mode to share files with older releases.

### Query Iceberg and Delta Lake

Install the optional readers for the tables you query.

```sh
npm install iceberg-typescript delta-typescript
```

Join local tables directly and bind the table paths as parameters.

```ts
const rows = await db.all(
  `SELECT o.id, c.name
   FROM iceberg_scan(?) o JOIN delta_scan(?) c ON o.customer_id = c.id
   WHERE o.id >= ? ORDER BY o.id LIMIT 20`,
  ['./warehouse/orders', './warehouse/customers', 100]
);
```

Each scan opens a fixed snapshot at query time. The Iceberg reader also accepts a
`.metadata.json` path. Use `iceberg_scan(?, snapshot_from_id = ?)` with a bigint
snapshot ID or `delta_scan(?, version = ?)` with a log version for historical
queries. For time travel, pass `snapshot_from_timestamp` to Iceberg or `timestamp`
to Delta with a JavaScript Date or ISO timestamp. Unzoned timestamps use UTC.

The planner sends selected columns, safe limits and supported filters to the
table reader. These include integer, date, Boolean and text comparisons, IN lists
and null checks. The reader applies table deletes and can skip files using
partition values or statistics. SQL rechecks predicates for null semantics.
Use `EXPLAIN` to see `projection` and `partial_filters` in the logical plan.

The scans support scalar numbers, decimals, strings, binary data, dates, times,
timestamps, structs, lists and maps. Use the corresponding table library for
specialized types such as Variant and for writes. Set `externalAccess: false` to
restrict access to database tables and registered data.

### Join DuckLake and Paimon snapshots

Bind handles from `ducklake-typescript` and `paimon-typescript` to an open
connection. The [orders example](examples/snapshots.mjs) runs two reports
and refreshes shipment status between them.

```ts
const orders = await lake.pinTable('orders', { snapshot: orderVersion });
const shipments = await openTable('./warehouse/shipments', { tag: 'month-end' });
await db.registerDuckLake('orders', orders);
await db.registerPaimon('shipments', shipments);
const rows = await db.all(
  'SELECT id, amount, status FROM orders JOIN shipments USING (id) ORDER BY id'
);
```

Registration reads the schema. Scans start when SQL requests rows and pass
the selected columns, compatible equality filters, safe limits and cancellation
signal to each reader. SQL rechecks the filters. You can also join the handles
with Arrow data, local tables, Iceberg and Delta scans.

Each handle selects its own version. Choose the versions together for a
point-in-time report. Keep the lake and storage open and retain both snapshots
during the queries. Register a new handle under the same name to advance that
table. The bindings are read-only, temporary and local to the connection.
`DROP TABLE shipments` releases the binding and leaves the source intact.

## Query Parquet on S3

Register a bucket on an open database. Every connection to that database can
read the bucket, including prepared statements and transactions.

```ts
import { open, openDalStore } from 'duckdb-typescript';
import { Operator } from 'opendal-typescript';

const operator = Operator.fromUri('s3://warehouse', { region: 'us-east-1' });
const db = await open();
try {
  db.registerStore('s3://warehouse', openDalStore(operator));
  const rows = await db.all('SELECT id FROM read_parquet(?) LIMIT 5', ['s3://warehouse/events/*.parquet']);
  console.table(rows);
} finally {
  await db.close();
  await operator.close();
}
```

Install `opendal-typescript` and `@aws-sdk/client-s3` for the [S3 example](examples/s3.ts).
Use your AWS credential chain and run `node examples/s3.ts warehouse events/a.parquet us-east-1`.
The read-only adapter uses range requests and passes the query signal to OpenDAL.
The caller owns the operator. Use `db.unregisterStore('s3://warehouse')` to remove the
binding for future statements. Register a DataFusion `FileStore` directly for a
custom backend, or pass a function that takes an AbortSignal and returns a store.
`COPY TO` writes local files.

## Transactions

`db.connect()` opens another connection to the same database. A transaction reads a stable snapshot and sees its own writes. A successful callback commits all its changes. Throwing rolls them back.

```ts
import { DuckDB } from 'duckdb-typescript';

const db = await DuckDB.open('shop.dtsdb');
try {
  await db.exec(`CREATE TABLE IF NOT EXISTS stock (
    product VARCHAR PRIMARY KEY,
    quantity INTEGER CHECK (quantity >= 0)
  )`);
  await db.transaction(async tx => {
    await tx.exec("INSERT OR IGNORE INTO stock VALUES ('tea', 12)");
    await tx.exec("UPDATE stock SET quantity = quantity - 1 WHERE product = 'tea'");
  });
  console.log(await db.all('FROM stock ORDER BY product'));
} finally {
  await db.close();
}
```

Individual statements in a script commit as they succeed. Use `BEGIN`, `COMMIT` and `ROLLBACK` for explicit transaction control. Writers on separate tables can commit independently. Two overlapping transactions writing the same table produce a `DuckDBError` with code `CONFLICT` for the later commit. Retry the complete transaction against a fresh snapshot. File exports take effect separately from catalog transactions.

After a SQL error or a failed `append()`, use `ROLLBACK` and begin a fresh transaction to retry the complete operation. This includes batches with missing or mismatched column names. A `COMMIT` on an aborted transaction rolls it back and reports `TRANSACTION`. In a callback, await each operation before returning. A query or append error rolls back the callback's writes even when the callback catches the error.

### Replay a batch

Use a primary key or unique constraint to identify a previously imported row.
Here each tenant can have its own order 42. Run the insert twice to see the
first call return two rows and the second return an empty result.

```sql
CREATE TABLE orders (
  tenant VARCHAR, id BIGINT, receipt VARCHAR UNIQUE, PRIMARY KEY (tenant, id)
);
INSERT INTO orders VALUES ('east', 42, 'e42'), ('west', 42, 'w42')
  ON CONFLICT (tenant, id) DO NOTHING
  RETURNING tenant, id;
```

Supply every column of the chosen key in any order. The first occurrence
of each new key wins. A new order that reuses an existing receipt raises
a constraint error and rolls back the statement. Use `ON CONFLICT DO NOTHING`
to skip conflicts on any unique key.

For a table with one conflict key, use `INSERT OR REPLACE` to update
matching rows and append new ones. The first occurrence of a key in the
batch wins. A matching row keeps its omitted columns, and a new row uses
their defaults. Checks run on the selected rows after those values are
filled in. The index locates each match so unchanged Arrow batches stay
shared with readers. Use `ORDER BY` for a specific result order.

## Values and execution options

| Option | Default | Other choices |
| --- | --- | --- |
| `integers` | `'auto'` uses numbers for safe integers and bigint for wider values | `'bigint'` returns 64-bit and 128-bit integers as bigint |
| `decimals` | `'string'` preserves digits and scale | `'number'` converts to JavaScript floating point |
| `dates` | `'date'` returns JavaScript dates | `'string'` preserves timestamp precision as text |
| `timeZone` | `'UTC'` | An IANA zone such as `'Europe/Berlin'` |
| `threads` | `1` | A positive worker count for eligible parallel operations |
| `memoryLimit` | The planner uses available memory | A query memory budget such as `'256M'` |
| `externalAccess` | `true` | `false` disables SQL file scans and exports |
| `readOnly` | `false` | `true` keeps permanent data read-only |

DuckDB's plain `TIMESTAMP` now uses microseconds (six fractional digits).
For queries that relied on nine digits, use `TIMESTAMP_NS` at ingestion and
set `dates: 'string'` when reading rows in JavaScript. For example,
`SELECT TIMESTAMP_NS '2001-01-01 01:02:03.123456789' AS event_time` returns
`2001-01-01T01:02:03.123456789` as text with that option. Arrow results
retain the timestamp unit. Cast to `TIMESTAMP_S` or `TIMESTAMP_MS` to round
to whole seconds or milliseconds, with ties rounded away from the Unix epoch.

Pass options as the second argument to `DuckDB.open(':memory:', options)`. Lists become arrays, structs become objects, maps become `Map` values and blobs become `Uint8Array` values. `JSON.stringify(result)` converts bigint to decimal text, binary to base64 and dates to ISO text. Duplicate result names receive suffixes such as `:1`.

Pass `{ signal: controller.signal }` as the third argument to `query`, `stream` or `batches` to cancel work. `connection.interrupt()` interrupts active work on that connection. Closing the database closes its connections and releases the writer lock.

## Shell

```sh
duckdb-ts -json -c 'FROM range(3)'
duckdb-ts sales.dtsdb -f load.sql -c 'SHOW TABLES'
duckdb-ts sales.dtsdb -readonly -csv -c 'FROM orders ORDER BY orderId'
```

Start `duckdb-ts` in a terminal for an interactive session. End SQL with a semicolon. Use `.tables`, `.schema orders`, `.mode json`, `.headers off` and `.quit`. The shell also accepts piped SQL.

## Guides

[Files](#files) · [Transactions](#transactions) · [Shell](#shell)

## Development

```sh
npm ci
npm run typecheck
npm test
npm run test:package
```

The package check installs a tarball in a temporary project, compiles a strict TypeScript consumer and runs both examples, a CommonJS query and the CLI. The optional reference suite runs locally with the official DuckDB Node API.

```sh
npm install --no-save @duckdb/node-api
npm run test:reference
```

The reference suite compares ordered cell values for SQL examples and generated queries across batch boundaries. It also checks writes, rollbacks and constraint failures, then exchanges Parquet files in both directions. See [FEATURES.md](FEATURES.md) for the scope of the comparison.
