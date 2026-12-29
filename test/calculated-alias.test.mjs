import assert from 'node:assert/strict';
import { test } from 'node:test';
import { DataType, open, udf } from 'duckdb-typescript';

test('alias reuse respects source fields and expression scope', async t => {
  const db = await open();
  t.after(() => db.close());
  assert.deepEqual(await db.all(`SELECT price * qty AS subtotal, subtotal + tax AS total, total * 2 AS twice
    FROM (VALUES (100, 2, 10), (6, 5, 5), (8, NULL, 7)) t(price, qty, tax)
    WHERE total > 0 ORDER BY total`), [
    { subtotal: 30, total: 35, twice: 70 }, { subtotal: 200, total: 210, twice: 420 },
  ]);
  const row = await db.get('SELECT random() AS r, r+1 AS j FROM (VALUES (12)) t(R)');
  assert.equal(row.j, 13);
  assert.equal(typeof row.r, 'number');
  const rows = await db.all('SELECT random() AS r FROM range(20) ORDER BY r');
  assert.deepEqual(rows, rows.toSorted((a, b) => a.r - b.r));
  assert.deepEqual(await db.get('SELECT r, r+1 AS j FROM (SELECT 42 AS r) t'), { r: 42, j: 43 });
  assert.deepEqual(await db.get('SELECT (SELECT 10) AS x WHERE x>1'), { x: 10 });
});

test('binding catches repeated volatile calls before evaluation, including macros and registered functions', async t => {
  const db = await open();
  t.after(() => db.close());
  let calls = 0;
  db.registerFunction(udf({ name: 'tick', args: [], returns: DataType.Int32, volatility: 'volatile', run: () => ++calls }));
  await db.exec('CREATE MACRO roll() AS random()*6');
  for (const sql of [
    'SELECT random() AS r, r+1 AS j',
    'SELECT 10 + (random() * 2) AS price, price * 2 AS total',
    'SELECT random() AS n WHERE n > 0.1',
    'SELECT roll() AS r, r AS s',
    'SELECT random() AS n FROM range(5) ORDER BY n+1',
    'SELECT random() AS n, count(*) AS k FROM range(3) HAVING n>0.5',
    'SELECT random() AS n FROM range(2) QUALIFY row_number() OVER ()<=2 AND n>0.5',
    'SELECT tick() AS n, n AS again',
    'SELECT tick() AS n WHERE n > 0',
  ]) await assert.rejects(db.all(sql), { code: 'BINDER', message: /side effects/ }, sql);
  assert.equal(calls, 0);
  await assert.rejects(db.all('SELECT (SELECT 10) AS x, x+1 AS y'), { code: 'BINDER', message: /subquery/ });
  assert.deepEqual(await db.get('SELECT n, n+1 AS next_n FROM (SELECT tick() AS n) t'), { n: 1, next_n: 2 });
  assert.equal(calls, 1);
});

test('GROUP BY ALL keeps input-dependent keys and computes independent values per result', async t => {
  const db = await open();
  t.after(() => db.close());
  const rows = await db.all(`SELECT random() AS sample, i%2 AS k, count(*) AS n, sum(i) AS total
    FROM range(6) t(i) GROUP BY ALL ORDER BY k`);
  assert.deepEqual(rows.map(({ k, n, total }) => [k, n, total]), [[0, 3, 6], [1, 3, 9]]);
  assert.ok(rows.every(row => row.sample >= 0 && row.sample < 1));
  assert.deepEqual(await db.all('SELECT 42 AS tag, count(*) AS n FROM range(0) GROUP BY ALL'), [{ tag: 42, n: 0 }]);
  assert.deepEqual(await db.all('SELECT 1 AS tag FROM range(3) GROUP BY ALL'), [{ tag: 1 }, { tag: 1 }, { tag: 1 }]);
  assert.equal((await db.all('SELECT random() AS r, count(*) AS n FROM range(3) GROUP BY ALL'))[0].n, 3);
  assert.equal((await db.all('SELECT random() AS r, count(*) AS n FROM range(3) GROUP BY r')).length, 3);
});
