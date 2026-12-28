# DuckDB TypeScript — Embedded analytical SQL for Node.js

Run DuckDB-style SQL over JavaScript objects, Parquet, CSV, JSON and Arrow. This independent TypeScript implementation uses [DataFusion](https://www.npmjs.com/package/datafusion-typescript) for query planning and columnar execution. Use the embedded API or start a SQL shell.

Node.js 22.18+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/duckdb-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/duckdb-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From the checkout, build the package and run the [orders example](examples/orders.ts).

```sh
npm ci
npm run build
node examples/orders.ts
node dist/cli.js -json -c "SELECT sum(i) AS total FROM range(10) t(i)"
```

The shell prints `[{"total":45}]`. The orders example groups sales by city and returns Oslo with 26 and Paris with 21. To try a different threshold, save the following as `sales.mts` and run `node sales.mts`.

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

The template binds `minimum` as a query parameter. To inspect column names, types and nullability, read `report.columns`. For a separate project, install the archive produced by `npm pack`.

[Iceberg and Delta Lake](GUIDE.md#query-iceberg-and-delta-lake) · [SQL guide](GUIDE.md) · [Arrow exchange](GUIDE.md#exchange-arrow-data) · [Examples](examples) · [Development](GUIDE.md#development)
