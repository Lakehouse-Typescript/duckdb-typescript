// Run `npm run demo` from the repository root.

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
