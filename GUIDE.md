# DuckDB SQL, file formats and transactions

[Quick start](README.md) · [Files](#files) · [Transactions](#transactions) · [SQL shell](#shell) · [Development](#development)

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

Run `node examples/parquet.mjs` for a self-contained [Parquet example](examples/parquet.mjs). It writes 10,000 readings to a temporary file. The window function ranks each sensor’s rows by descending ID, and `QUALIFY` keeps the latest reading for each sensor.

| Sensor | Latest ID | Reading |
| ---: | ---: | ---: |
| 0 | 9999 | 29997 |
| 1 | 9997 | 29991 |
| 2 | 9998 | 29994 |

Use `{ externalAccess: false }` to restrict SQL to the database and registered data. Use trusted SQL and bind input values.

**Database files.** `DuckDB.open('shop.dtsdb')` opens or creates a package-specific snapshot. Each commit writes a checksummed replacement containing Arrow IPC streams, table definitions, views and macros. The file holds a complete database that loads into memory. A local writer owns a sidecar lock until close. `{ readOnly: true }` opens the last committed snapshot for reading. For native DuckDB databases, use DuckDB to export tables to Parquet, then read those files here. The two database formats are separate.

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
