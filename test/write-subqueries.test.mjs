import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

async function orders(t, options = {}) {
  const db = await open(':memory:', options);
  t.after(() => db.close());
  await db.exec(`CREATE TABLE Orders(orderId INT PRIMARY KEY, amount INT CHECK(amount >= 0));
    INSERT INTO orders VALUES (1,10), (2,20), (3,30);
    CREATE TABLE corrections(orderid INT, revised INT);
    INSERT INTO corrections VALUES (2,21), (2,22), (NULL,70)`);
  return db;
}

test('IN applies a correction once per matching row and NOT IN respects nulls', async t => {
  const db = await orders(t, { integers: 'bigint' });
  const update = await db.prepare('UPDATE orders SET amount=amount+? WHERE orderid IN (SELECT orderid FROM corrections)');
  t.after(() => update.close());
  const result = await update.query([5]);
  assert.equal(result.rowsChanged, 1);
  assert.deepEqual(result.rows, [{ Count: 1n }]);
  assert.deepEqual(await db.all('DELETE FROM orders WHERE orderid NOT IN (SELECT orderid FROM corrections)'), [{ Count: 0n }]);
  assert.deepEqual(await db.all('FROM orders ORDER BY orderid'), [
    { orderId: 1, amount: 10 }, { orderId: 2, amount: 25 }, { orderId: 3, amount: 30 },
  ]);
  await db.exec('DELETE FROM corrections');
  assert.equal((await update.query([1])).rowsChanged, 0);
  assert.equal((await db.query('DELETE FROM orders WHERE orderid NOT IN (SELECT orderid FROM corrections)')).rowsChanged, 3);
});

test('correlated writes resolve mixed-case fields and return the same rows as plain writes', async t => {
  const db = await orders(t);
  const update = `UPDATE Orders AS o
    SET amount=(SELECT max(c.revised) FROM corrections c WHERE c.orderid=o.orderid)
    WHERE EXISTS (SELECT 1 FROM corrections c WHERE c.orderid=o.orderid)`;
  const remove = `DELETE FROM Orders AS o
    WHERE NOT EXISTS (SELECT 1 FROM corrections c WHERE c.orderid=o.orderid)`;
  await db.exec('BEGIN');
  assert.deepEqual(await db.all(update + ' RETURNING o.orderid, o.amount'), [{ orderId: 2, amount: 22 }]);
  const removed = await db.query(remove + ' RETURNING o.*');
  assert.equal(removed.rowsChanged, 2);
  assert.deepEqual(removed.rows.sort((a, b) => a.orderId - b.orderId), [{ orderId: 1, amount: 10 }, { orderId: 3, amount: 30 }]);
  await db.exec('ROLLBACK');
  assert.equal((await db.query(update)).rowsChanged, 1);
  assert.equal((await db.query(remove)).rowsChanged, 2);
  assert.deepEqual(await db.all('FROM orders'), [{ orderId: 2, amount: 22 }]);
});

test('self-reads see the original columns and values on every row', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE SCHEMA sales; CREATE TABLE sales.ids(id INT); INSERT INTO sales.ids VALUES (1), (2), (3)');
  await db.exec(`UPDATE sales.ids SET id=sales.ids.id+(SELECT max(id) FROM sales.ids)
    WHERE NOT EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name LIKE '__target_%')`);
  assert.deepEqual(await db.all('DELETE FROM sales.ids WHERE sales.ids.id IN (SELECT * FROM sales.ids WHERE id=5) RETURNING *'), [{ id: 5 }]);
  assert.deepEqual(await db.all('FROM sales.ids ORDER BY id'), [{ id: 4 }, { id: 6 }]);
  assert.deepEqual(await db.all('SELECT table_name FROM duckdb_tables()'), [{ table_name: 'ids' }]);
  assert.deepEqual(await db.all('SELECT table_name, column_name FROM information_schema.columns'),
    [{ table_name: 'ids', column_name: 'id' }]);
});

test('a failed scalar subquery or constraint leaves the original rows intact', async t => {
  const db = await orders(t);
  const before = await db.all('FROM orders ORDER BY orderid');
  await assert.rejects(db.exec('UPDATE orders SET amount=(SELECT revised FROM corrections WHERE orderid=2)'),
    /Scalar subquery returned more than one row/i);
  assert.deepEqual(await db.all('FROM orders ORDER BY orderid'), before);
  await assert.rejects(db.transaction(async tx => {
    await tx.exec('DELETE FROM orders WHERE orderid IN (SELECT orderid FROM corrections)');
    await tx.exec('UPDATE orders SET amount=-(SELECT max(revised) FROM corrections)');
  }), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM orders ORDER BY orderid'), before);
});

test('subquery writes preserve row positions across input batches', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE events AS SELECT i, 0 AS amount FROM range(20000) t(i);
    CREATE TABLE fixes AS SELECT i FROM range(0,20000,3) t(i)`);
  assert.equal((await db.query('UPDATE events SET amount=1 WHERE i IN (SELECT i FROM fixes)')).rowsChanged, 6667);
  assert.equal((await db.query('DELETE FROM events WHERE EXISTS (SELECT 1 FROM fixes f WHERE f.i=events.i)')).rowsChanged, 6667);
  assert.deepEqual(await db.get('SELECT count(*) AS n, sum(amount) AS total FROM events'), { n: 13333, total: 0 });
});
