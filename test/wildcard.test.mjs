import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open } from 'duckdb-typescript';

const source = ' FROM (VALUES (1,2,3,4,5)) t(a,b,ab,"a_b","ÄBC")';
const joined = ' FROM (VALUES (1,2),(2,3)) a(k,av) FULL JOIN (VALUES (2,7),(3,8)) b(k,bv) USING(k) ORDER BY ALL';
async function database(t) {
  const db = await open();
  t.after(() => db.close());
  return db;
}

test('wildcard pattern matching uses whole column names, Unicode and SQL escapes', async t => {
  const db = await database(t);
  for (const [pattern, names, values] of [
    ["LIKE 'a%'", ['a', 'ab', 'a_b'], [1, 3, 4]],
    ["ILIKE 'ä%'", ['ÄBC'], [5]],
    ["NOT ILIKE '%B%'", ['a'], [1]],
    ["LIKE 'a!_%' ESCAPE '!'", ['a_b'], [4]],
    ["LIKE '_b'", ['ab'], [3]],
    ["GLOB 'a[bc]'", ['ab'], [3]],
    ["NOT GLOB 'a*'", ['b', 'ÄBC'], [2, 5]],
    ["SIMILAR TO 'a.*'", ['a', 'ab', 'a_b'], [1, 3, 4]],
  ]) {
    const result = await db.query('SELECT t.* ' + pattern + source);
    assert.deepEqual(result.columnNames(), names, pattern);
    assert.deepEqual(result.getRowsJS(), [values], pattern);
  }
  await assert.rejects(db.query("SELECT * ILIKE 'missing'" + source), { code: 'BINDER' });
  await assert.rejects(db.query('SELECT * ILIKE ?' + source, ['a%']), { code: 'BINDER' });
});

test('wildcard renames keep explicit spelling, positions and composed exclusions and replacements', async t => {
  const db = await database(t);
  const result = await db.query('SELECT * EXCLUDE b REPLACE (ab+10 AS ab) RENAME (A AS myId, t.a_b AS "Special name")' + source);
  assert.deepEqual(result.columnNames(), ['myId', 'ab', 'Special name', 'ÄBC']);
  assert.deepEqual(result.getRowsJS(), [[1, 13, 4, 5]]);
  assert.deepEqual((await db.query('SELECT * RENAME (absent AS c, a AS first, a AS last)' + source)).columnNames(),
    ['last', 'b', 'ab', 'a_b', 'ÄBC']);
  assert.equal((await db.get('SELECT * RENAME a AS id' + source + ' WHERE id = 1')).id, 1);
  await assert.rejects(db.query("SELECT * REPLACE (a+2 AS a) LIKE 'a%'" + source), { code: 'BINDER' });
  const duplicate = await db.query('SELECT * RENAME a AS b' + source);
  assert.deepEqual(duplicate.getRowsJS(), [[1, 2, 3, 4, 5]]);
  assert.equal(new Set(duplicate.columnNames()).size, 5);
  for (const invalid of ['EXCLUDE a RENAME a AS x', 'REPLACE (a + 1 AS a) RENAME a AS x', 'RENAME (a b)'])
    await assert.rejects(db.query('SELECT * ' + invalid + source), { code: 'PARSER' });
});

test('wildcard filters and renames preserve merged and qualified join keys', async t => {
  const db = await database(t);
  const result = await db.query('SELECT * RENAME (k AS id, av AS leftVal, bv AS rightVal)' + joined);
  assert.deepEqual(result.columnNames(), ['id', 'leftVal', 'rightVal']);
  assert.deepEqual(result.getRowsJS(), [[1,2,null],[2,3,7],[3,null,8]]);
  await assert.rejects(db.all("SELECT * ILIKE 'k'" + joined), { code: 'BINDER' });
  assert.deepEqual(await db.all("SELECT * ILIKE 'coalesce%'" + joined), [{ k: 1 }, { k: 2 }, { k: 3 }]);
  assert.deepEqual(await db.all("SELECT * ILIKE '%v'" + joined),
    [{ av: 2, bv: null }, { av: 3, bv: 7 }, { av: null, bv: 8 }]);
  assert.deepEqual(await db.all('SELECT a.* RENAME k AS id' + joined),
    [{ id: 1, av: 2 }, { id: 2, av: 3 }, { id: null, av: null }]);
});

test('prepared wildcards follow new schemas and preserve literal text, views, CTEs and COPY inputs', async t => {
  const db = await database(t);
  await db.exec('CREATE TABLE data AS SELECT 1 AS "netUSD", 2 AS fee');
  const query = await db.prepare("SELECT * /* output */ ILIKE 'net%' FROM data WHERE fee > ?");
  t.after(() => query.close());
  assert.deepEqual(await query.get([0]), { netUSD: 1 });
  await db.exec('DROP TABLE data; CREATE TABLE data AS SELECT 3 AS "NET_EUR", 4 AS fee');
  assert.deepEqual(await query.get([0]), { NET_EUR: 3 });
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-star-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const out = join(dir, 'data.parquet');
  await db.exec("COPY (SELECT * ILIKE 'net%' FROM data) TO ? (FORMAT PARQUET)", [out]);
  assert.deepEqual(await db.all('SELECT * FROM read_parquet(?)', [out]), [{ NET_EUR: 3 }]);
  await db.exec('CREATE VIEW pay AS SELECT * RENAME fee AS "Rate" FROM data');
  assert.deepEqual(await db.get('WITH c AS (SELECT * ILIKE \'ra%\' FROM pay) SELECT * RENAME rate AS "Price" FROM c'), { Price: 4 });
  assert.deepEqual(await db.get("SELECT '* RENAME a AS b' AS txt, 3 * 7 AS n"), { txt: '* RENAME a AS b', n: 21 });
});

test('COLUMNS keeps selection names in aggregates and applies renames to direct projections', async t => {
  const db = await database(t);
  const result = await db.query('SELECT COLUMNS(* EXCLUDE b RENAME (a AS id, t.ab AS "Full name"))' + source);
  assert.deepEqual(result.columnNames(), ['id', 'Full name', 'a_b', 'ÄBC']);
  assert.deepEqual(result.getRowsJS(), [[1, 3, 4, 5]]);
  assert.deepEqual((await db.query('SELECT SUM(COLUMNS(* RENAME (a AS x)))' + source)).columnNames(),
    ['a', 'b', 'ab', 'a_b', 'ÄBC']);
  assert.deepEqual((await db.query('SELECT COLUMNS(* RENAME other.a AS x)' + source)).columnNames(),
    ['a', 'b', 'ab', 'a_b', 'ÄBC']);
  assert.deepEqual((await db.query('SELECT * RENAME b AS a, a' + source)).columnNames(),
    ['a','a:1','ab','a_b','ÄBC','a:2']);
  for (const expr of ["* RENAME a AS z ILIKE 'a%'", '* EXCLUDE missing RENAME a AS z',
    '* REPLACE (1 AS missing) RENAME a AS z', 'COLUMNS(* EXCLUDE a RENAME a AS x)']) {
    await assert.rejects(db.query('SELECT ' + expr + source), /rename|column|conflicting/i);
  }
});
