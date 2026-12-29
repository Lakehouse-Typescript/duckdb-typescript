import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

const outer = `(VALUES (1,'a'),(2,'b')) a(k,av)
  FULL JOIN (VALUES (2,'x'),(3,'y')) b(k,bv) USING(k)`;

async function database(t) {
  const db = await open();
  t.after(() => db.close());
  return db;
}

test('SEMI and ANTI filter the merged key and keep the probe side private', async t => {
  const db = await database(t);
  const hit = await db.query(`SELECT * FROM ${outer} SEMI JOIN (VALUES(3,99)) c(k,probe) USING(k)`);
  assert.deepEqual(hit.columnNames(), ['k','av','bv']);
  assert.deepEqual(hit.columns.map(c => c.type), ['INTEGER','VARCHAR','VARCHAR']);
  assert.deepEqual(hit.getRowsJS(), [[3,null,'y']]);
  assert.deepEqual(await db.all(`SELECT k FROM ${outer} NATURAL ANTI JOIN (VALUES(2),(NULL)) c(k) ORDER BY k`),
    [{ k: 1 }, { k: 3 }]);
  assert.deepEqual(await db.all(`SELECT k FROM (${outer}) SEMI JOIN (VALUES(3)) c(t) ON k=c.t`), [{ k: 3 }]);
  assert.deepEqual(await db.all(`SELECT * FROM (VALUES(3)) c(k) SEMI JOIN (${outer}) USING(k)`), [{ k: 3 }]);
  await assert.rejects(db.query(`SELECT c.k FROM ${outer} SEMI JOIN range(4) c(k) USING(k)`), { code: 'BINDER' });
  await assert.rejects(db.query('FROM range(2) a(x) SEMI JOIN range(3) b(k) ON a.x=b.k JOIN range(1) c(k) USING(k)'),
    { code: 'BINDER' });
});

test('each comma-separated join binds its own keys and preserves output order', async t => {
  const db = await database(t);
  const from = ` FROM ${outer}, (VALUES(4)) c(k) FULL JOIN (VALUES(5)) d(k) USING(k)`;
  const result = await db.query('SELECT *' + from + ' ORDER BY ALL');
  assert.deepEqual(result.columnNames(), ['k','av','bv','k:1']);
  assert.deepEqual(result.getRowsJS(), [[1,'a',null,4],[1,'a',null,5],[2,'b','x',4],
    [2,'b','x',5],[3,null,'y',4],[3,null,'y',5]]);
  await assert.rejects(db.query('SELECT k' + from), { code: 'BINDER' });
  await assert.rejects(db.query('FROM range(2) a(k), range(3) b(x) JOIN range(4) c(k) USING(k)'), { code: 'BINDER' });
});

test('ASOF USING compares the last key within equality groups and exposes the lookup time', async t => {
  const db = await database(t);
  const stmt = await db.prepare(`SELECT *, b.t AS price_time FROM
    (VALUES ('A',1),('A',3),('B',3),('C',4)) a(symbol,t)
    ASOF LEFT JOIN (VALUES ('A',2,?),('B',1,25),('B',4,35)) b(symbol,t,price)
    USING(symbol,t) ORDER BY symbol,t`);
  t.after(() => stmt.close());
  for (const price of [10, 20]) {
    assert.deepEqual(await stmt.all([price]), [
      { symbol: 'A', t: 1, price: null, price_time: null },
      { symbol: 'A', t: 3, price, price_time: 2 },
      { symbol: 'B', t: 3, price: 25, price_time: 1 },
      { symbol: 'C', t: 4, price: null, price_time: null },
    ]);
  }
  assert.deepEqual(await db.all(`SELECT k,v FROM ${outer} ASOF JOIN (VALUES(1,10),(3,30)) c(t,v)
    ON k>=c.t ORDER BY k`), [{ k: 1, v: 10 }, { k: 2, v: 10 }, { k: 3, v: 30 }]);
});

test('an inner ASOF match is applied before the next join can shadow or null its columns', async t => {
  const db = await database(t);
  const result = await db.query(`SELECT * FROM range(3) a(k) ASOF JOIN (VALUES (1,9)) b(k,v) USING(k)
    FULL JOIN range(3,5) c(k) USING(k) ORDER BY k`);
  assert.deepEqual(result.columnNames(), ['k','v']);
  assert.deepEqual(result.getRowsJS(), [[1,9],[2,9],[3,null],[4,null]]);
  assert.deepEqual(await db.all(`FROM range(3) a(i) ASOF JOIN range(1,3) b(j) ON i>=j
    LEFT JOIN range(1,3) c(j) USING(j) ORDER BY ALL`), [{ i: 1, j: 1 }, { i: 2, j: 2 }]);
  const nullable = await db.query(`SELECT * FROM range(2) a(i)
    ASOF JOIN (VALUES (NULL,10)) b(j,price) ON i>=coalesce(b.j,1)
    RIGHT JOIN range(1,3) c(i) USING(i) ORDER BY ALL`);
  assert.deepEqual(nullable.columnNames(), ['i','j','price']);
  assert.deepEqual(nullable.getRowsJS(), [[1,null,10],[2,null,null]]);
});

test('a SEMI or ANTI probe hides a reused qualifier after matching', async t => {
  const db = await database(t);
  for (const kind of ['SEMI','ANTI']) {
    const from = ' FROM range(5) x(k) ' + kind + ' JOIN range(3) x(k) USING(k)';
    for (const expr of ['*','k','x.k','x.*','sum(k)']) await assert.rejects(db.all('SELECT ' + expr + from), { code: 'BINDER' });
    assert.deepEqual(await db.get('SELECT count(*) AS n' + from), { n: kind === 'SEMI' ? 3 : 2 });
  }
  const surviving = ' FROM range(5) a(k) FULL JOIN range(1,8) b(k) USING(k) SEMI JOIN range(3) a(k) USING(k)';
  assert.deepEqual(await db.all('SELECT *' + surviving + ' ORDER BY ALL'), [{ k: 1 }, { k: 2 }, { k: null }]);
  await assert.rejects(db.all('SELECT a.k' + surviving), { code: 'BINDER' });
});

test('merged keys reuse complete batches and retain the common type across boundaries', async t => {
  const db = await database(t);
  const query = 'SELECT min(k) AS lo, max(k) AS hi, sum(k) AS total, count(k) AS n, count(*) AS rows_ ' +
    'FROM (SELECT i::INT AS k FROM range(32768) t(i)) a FULL JOIN range(32768,65536) b(k) USING(k)';
  assert.deepEqual(await db.get(query), { lo: 0, hi: 65535, total: 2147450880, n: 65536, rows_: 65536 });
  assert.deepEqual(await db.all('SELECT k FROM (VALUES (NULL::INT), (2)) a(k) FULL JOIN (VALUES (NULL::INT), (3)) b(k) USING(k) ORDER BY ALL'),
    [{ k: 2 }, { k: 3 }, { k: null }, { k: null }]);
});

test('mixed batches preserve both input columns, SQL nulls and exact keys beyond the safe integer range', async t => {
  const db = await database(t);
  const from = ' FROM (SELECT CASE WHEN i%5=0 THEN NULL ELSE i END AS k FROM range(20000) t(i)) a' +
    ' FULL JOIN (SELECT CASE WHEN i%3=0 THEN NULL ELSE i END AS k FROM range(20000) t(i)) b USING(k)';
  const rows = await db.all('SELECT k, a.k AS l, b.k AS r' + from);
  let nulls = 0, left = 0, right = 0;
  for (const row of rows) {
    assert.equal(row.k, row.l ?? row.r);
    if (row.k == null) nulls++;
    if (row.l != null) { assert.ok(row.l % 5); left++; }
    if (row.r != null) { assert.ok(row.r % 3); right++; }
  }
  assert.deepEqual([nulls, left, right], [10667, 16000, 13333]);
  const huge = await db.all(`SELECT k FROM (VALUES (NULL::BIGINT), (9007199254740993::BIGINT)) a(k)
    FULL JOIN (VALUES (NULL::BIGINT), (2::BIGINT)) b(k) USING(k) ORDER BY ALL`);
  assert.deepEqual(huge, [{ k: 2 }, { k: 9007199254740993n }, { k: null }, { k: null }]);
});
