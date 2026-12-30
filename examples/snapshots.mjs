import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open } from 'duckdb-typescript';
import { DuckLake } from 'ducklake-typescript';
import { createTable, MemoryStorage, s } from 'paimon-typescript';

const dir = await mkdtemp(join(tmpdir(), 'order-report-'));
const db = await open();
const lake = await DuckLake.open(join(dir, 'sales.sqlite'));
try {
  await lake.createTable('orders', [
    { name: 'id', type: 'int64', nullable: false },
    { name: 'amount', type: 'decimal(12,2)' },
  ]);
  const first = await lake.append('orders', [{ id: 7n, amount: '12.50' }]);
  const shipments = await createTable(new MemoryStorage(), {
    id: s.bigint(), status: s.string(),
  }, { primaryKey: ['id'], bucket: 1 });
  const placed = await shipments.upsert([{ id: 7n, status: 'placed' }]);
  await db.registerDuckLake('orders', await lake.pinTable('orders', { snapshot: first.id }));
  await db.registerPaimon('shipments', placed);
  const report = 'SELECT id, amount, status FROM orders JOIN shipments USING (id) ORDER BY id';

  const sent = await placed.upsert([{ id: 7n, status: 'sent' }]);
  console.log(await db.all(report)); // [{ id: 7, amount: '12.50', status: 'placed' }]
  await db.registerPaimon('shipments', sent);
  console.log(await db.all(report)); // [{ id: 7, amount: '12.50', status: 'sent' }]
} finally {
  await db.close();
  await lake.close();
  await rm(dir, { recursive: true, force: true });
}
