# DuckDB TypeScript - Query Parquet, CSV and JSON with SQL in Node.js

Query JavaScript objects and Parquet, CSV, JSON or Arrow data with DuckDB-style SQL. Run a query from the Node.js API or the SQL shell. This independent TypeScript implementation uses [DataFusion](https://www.npmjs.com/package/datafusion-typescript) for query planning and columnar execution.

Node.js 22.18+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/duckdb-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/duckdb-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Try both interfaces from the repository root. The [orders example](examples/orders.ts) groups sales by city in TypeScript. The last command runs a query in the shell.

```sh
npm ci
npm run build
node examples/orders.ts
node dist/cli.js -json -c "SELECT sum(i) AS total FROM range(10) t(i)"
```

Oslo’s two orders add up to `26`. Paris has one order for `21`. The shell sums the integers 0–9 and prints `[{"total":45}]`.

### Filter orders by amount

Save this as `sales.mts` in the repository root and run `node sales.mts`. Start with `minimum = 10` to reproduce the totals above.

```ts
import { DuckDB } from 'duckdb-typescript';

const db = await DuckDB.open();
try {
  await db.register('orders', [
    { orderId: 1, city: 'Oslo', amount: 12 },
    { orderId: 2, city: 'Paris', amount: 21 },
    { orderId: 3, city: 'Oslo', amount: 14 },
  ]);

  type Total = { city: string; total: number };
  const minimum = 10;
  const report = await db.sql<Total>`
    SELECT city, sum(amount) AS total
    FROM orders
    WHERE amount >= ${minimum}
    GROUP BY ALL
    ORDER BY total DESC
  `;
  console.log(report.rows);
} finally {
  await db.close();
}
```

Change `minimum` to `14` and run the file again. Only the larger Oslo order qualifies, so Oslo’s total drops to `14` and Paris stays at `21`. The SQL template binds `minimum` as a query parameter.

Read `report.columns` to inspect column names, types and nullability. To use the package in another project, install the archive produced by `npm pack`.

## Command line

After `npm run build`, use `node dist/cli.js --help` for options or `node dist/cli.js --version` to check the version. The installed command is `duckdb-ts`.

Try `node dist/cli.js -json -c "SELECT count(*) AS rows_seen FROM range(10)"`. Compare the count of `10` with the sum of `45` above. To keep the column names when moving the result into a DataFrame, follow the [query example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#keep-query-columns).

[Iceberg and Delta Lake](GUIDE.md#query-iceberg-and-delta-lake) · [DuckLake and Paimon](GUIDE.md#join-ducklake-and-paimon-snapshots) · [SQL guide](GUIDE.md) · [Arrow exchange](GUIDE.md#exchange-arrow-data) · [Examples](examples) · [Development](GUIDE.md#development)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/orders.ts). The city totals are 26 for Oslo and 21 for Paris.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `duckdb-ts`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `duckdb-ts` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/duckdb-ts" --version
```
