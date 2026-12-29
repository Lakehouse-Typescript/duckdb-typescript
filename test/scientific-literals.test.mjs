import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

test('scientific literals use DOUBLE across the full floating-point range', async t => {
  const db = await open();
  t.after(() => db.close());
  const result = await db.query('SELECT 1e308, -1E+309, 5e-324, -1e-325, 1.00e0, .5E2, 1_0e+0_2');
  assert.deepEqual(result.columnTypes(), Array(7).fill('DOUBLE'));
  assert.deepEqual(result.getRowsJS(), [[1e308, -Infinity, Number.MIN_VALUE, -0, 1, 50, 1000]]);
  assert.deepEqual(await db.get("SELECT 1e16, '1e308' AS label, 1.50 AS amount"),
    { '1e16': 1e16, label: '1e308', amount: '1.50' });
});

test('prepared statements distinguish exponent literals from fractional parameters', async t => {
  const db = await open();
  t.after(() => db.close());
  const stmt = await db.prepare('SELECT 1e-7 AS x, ?');
  t.after(() => stmt.close());
  for (const n of [1e-7, -1e-7]) {
    const result = await stmt.query([n]);
    assert.deepEqual(result.columnTypes(), ['DOUBLE', 'DECIMAL(7,7)']);
    assert.deepEqual(result.rows, [{ x: 1e-7, [n]: n.toFixed(7) }]);
  }
  assert.deepEqual((await stmt.query([Number.MIN_VALUE])).getRowsJS(), [[1e-7, Number.MIN_VALUE]]);
});

test('views, values and arithmetic carry scientific literals into DOUBLE columns', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE VIEW measurements AS SELECT x FROM (VALUES (1e308), (-1e308)) t(x)');
  const result = await db.query('SELECT x / 1e308 AS ratio FROM measurements ORDER BY x');
  assert.deepEqual(result.columnTypes(), ['DOUBLE']);
  assert.deepEqual(result.getRowsJS(), [[-1], [1]]);
});

test('mixed decimal and scientific values keep the full DOUBLE range', async t => {
  const db = await open();
  t.after(() => db.close());
  for (const sql of [
    'SELECT * FROM (VALUES (1e-20, 1e308), (1.0, 0.0)) t(a,b)',
    'SELECT 1e-20 AS a, 1e308 AS b UNION ALL SELECT 1.0, 0.0',
    'SELECT * FROM (VALUES (1e-20, 1e308), (0.25 + 0.75, 0.0 * 2)) t(a,b)',
    'SELECT * FROM (VALUES (1e-20, 1e308), (coalesce(1.0, 0.0), CASE WHEN true THEN 0.0 END)) t(a,b)',
  ]) {
    const result = await db.query(sql + ' ORDER BY a');
    assert.deepEqual(result.columnTypes(), ['DOUBLE', 'DOUBLE']);
    assert.deepEqual(result.getRowsJS(), [[1e-20, 1e308], [1, 0]]);
  }
  const result = await db.query(`SELECT coalesce(1e-20, 0.0), greatest(1e-20, 0.0),
    CASE WHEN true THEN 1e308 ELSE 0.0 END, [1e-20, 0.0]`);
  assert.deepEqual(result.getRowsJS(), [[1e-20, 1e-20, 1e308, [1e-20, 0]]]);
});

test('comparisons with decimals preserve small exponents on either side of a column', async t => {
  const db = await open();
  t.after(() => db.close());
  const rows = await db.query(`SELECT x = 0.0, d < 1e-20, x IN (0.0, 1.0),
    1e-20 BETWEEN d AND d, x IS DISTINCT FROM d, x IN (SELECT 0.0)
    FROM (VALUES (1e-20, 0.0)) t(x, d)`);
  assert.deepEqual(rows.getRowsJS(), [[false, true, false, false, true, false]]);
  const more = await db.query(`SELECT 1e-20 = ANY(SELECT 0.0), 0.0 < ALL(SELECT 1e-20),
    nullif(1.50, 1e-20), nullif(1e-20, 0.0)`);
  assert.deepEqual(more.getRowsJS(), [[false, true, '1.50', 1e-20]]);
});

test('scientific RANGE offsets stay numeric window bounds', async t => {
  const db = await open();
  t.after(() => db.close());
  const result = await db.query(`SELECT i, count(*) OVER (ORDER BY i RANGE BETWEEN 1e0 PRECEDING AND CURRENT ROW)
    FROM (VALUES (1::DOUBLE),(2::DOUBLE),(4::DOUBLE)) t(i) ORDER BY i`);
  assert.deepEqual(result.getRowsJS(), [[1, 1], [2, 2], [4, 1]]);
});

test('inserts preserve the declared decimal width for every row', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE amounts(n DECIMAL(30,2))');
  await db.exec('INSERT INTO amounts VALUES (1e0), (9007199254740993.01)');
  assert.deepEqual(await db.all('SELECT n FROM amounts ORDER BY n'), [{ n: '1.00' }, { n: '9007199254740993.01' }]);
});
