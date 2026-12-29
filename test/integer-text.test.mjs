import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

test('prepared text casts validate syntax and round before checking the destination range', async t => {
  const db = await open();
  t.after(() => db.close());
  const cast = await db.prepare('SELECT CAST(? AS TINYINT) AS n');
  t.after(() => cast.close());
  for (const value of ['127.5', '-128.5', '0x80', '1__0', '0b2', '1._2', '1e+', '1e-32769', '0e32768', 'NaN']) {
    await assert.rejects(cast.get([value]), { code: 'EXECUTION' }, value);
    assert.deepEqual(await db.get('SELECT TRY_CAST(? AS TINYINT) AS n', [value]), { n: null });
  }
  for (const [value, n] of [['127.499', 127], ['-127.5', -128], ['0B11_01', 13], ['1.2_5e+1', 13], ['1e-32768', 0]])
    assert.deepEqual(await cast.get([value]), { n });
  assert.deepEqual(await db.get("SELECT 1 AS n LIMIT '0x1'::INTEGER"), { n: 1 });
  assert.deepEqual(await db.get("SELECT CASE WHEN false THEN 'bad'::INT ELSE 7 END AS n"), { n: 7 });
});

test('signed and unsigned conversions retain exact input digits in a batch', async t => {
  const db = await open();
  t.after(() => db.close());
  const raw = ['9007199254740993.5', '9_007_199_254_740_993e0', '0xffff_ffff_ffff_ffff', 'bad', '-0.1', null];
  await db.register('events', raw.map((value, id) => ({ id, value })));
  assert.deepEqual((await db.query(`SELECT TRY_CAST(value AS BIGINT), TRY_CAST(value AS UBIGINT)
    FROM events ORDER BY id`)).getRowsJS(), [
    [9007199254740994n, 9007199254740994n], [9007199254740993n, 9007199254740993n],
    [null, 18446744073709551615n], [null, null], [0, null], [null, null],
  ]);
  await db.exec('CREATE TABLE ids(n BIGINT); INSERT INTO ids VALUES (42)');
  await assert.rejects(db.exec('INSERT INTO ids SELECT CAST(value AS BIGINT) FROM events'), { code: 'EXECUTION' });
  assert.deepEqual(await db.all('FROM ids'), [{ n: 42 }]);
});

test('long mantissas and exponent strings keep conversion bounded', async t => {
  const db = await open();
  t.after(() => db.close());
  const zeros = '0'.repeat(100_000);
  const values = ['1e' + '9'.repeat(100_000), '1e-' + '9'.repeat(100_000), '1e' + zeros + '2',
    '0x' + zeros + 'ff', '0b1' + zeros, '1.' + zeros + '1', zeros + '1.5', '9'.repeat(100_000)];
  await db.register('raw', values.map((v, i) => ({ i, v })));
  assert.deepEqual((await db.query('SELECT TRY_CAST(v AS HUGEINT) FROM raw ORDER BY i')).getRowsJS(),
    [[null], [null], [100], [255], [null], [1], [2], [null]]);
});

test('integer assignments round at the destination and preserve wide values', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(id INT PRIMARY KEY, qty TINYINT DEFAULT 2.5, key64 BIGINT, flag HUGEINT DEFAULT true)');
  const insert = await db.prepare('INSERT INTO t (key64, id) VALUES (?, ?) RETURNING *');
  t.after(() => insert.close());
  assert.deepEqual(await insert.get(['9007199254740993.5', '0x01']),
    { id: 1, qty: 3, key64: 9007199254740994n, flag: 1 });
  await db.append('t', [{ id: 2, qty: 2.5, key64: '1_0e2', flag: false }]);
  assert.deepEqual(await db.get('FROM t WHERE id=2'), { id: 2, qty: 2, key64: 1000, flag: 0 });
  assert.deepEqual(await db.get("UPDATE t SET qty=-2.5, flag=qty>0, key64='-0.5' WHERE id=2 RETURNING *"),
    { id: 2, qty: -3, key64: -1, flag: 1 });
  assert.deepEqual(await db.get('INSERT INTO t BY NAME SELECT 3 AS id, -2.5::DOUBLE AS qty, false AS flag RETURNING *'),
    { id: 3, qty: -2, key64: null, flag: 0 });
});

test('INSERT SELECT computes its source with the original VALUES types and column count', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(v TINYINT)');
  for (const [query, values] of [
    ['SELECT x*2 FROM (VALUES (1.5),(2.5)) a(x)', [3,5]],
    ['SELECT x+y FROM (VALUES (1.1,2.4)) a(x,y)', [4]],
    ['SELECT x-2 FROM (VALUES (128.5)) a(x)', [127]],
    ["SELECT length(s) FROM (VALUES ('7.5'),('hi')) a(s)", [3,2]],
  ]) assert.deepEqual((await db.query('INSERT INTO t ' + query + ' RETURNING v')).getRowsJS(), values.map(v => [v]));
});

test('out-of-range rounded values cancel the entire write only when rows match', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(id INT PRIMARY KEY, qty TINYINT, balance BIGINT, n UINTEGER); INSERT INTO t VALUES (1,2,3,4)');
  for (const sql of [
    'INSERT INTO t (id, qty) VALUES (2,1.5), (3,127.5)',
    'INSERT INTO t (id, qty) SELECT i+2, CASE WHEN i=10000 THEN 127.5 ELSE 1.5 END FROM range(10001) a(i)',
    'UPDATE t SET qty=-128.5 RETURNING *',
    'UPDATE t SET balance=9223372036854775807.5',
    'UPDATE t SET n=-0.5',
  ]) {
    await assert.rejects(db.exec(sql), { code: 'EXECUTION' }, sql);
    assert.deepEqual(await db.all('FROM t'), [{ id: 1, qty: 2, balance: 3, n: 4 }]);
  }
  await assert.rejects(db.exec('INSERT INTO t (id) VALUES (2.5),(3.1)'), { code: 'CONSTRAINT' });
  assert.equal((await db.query('UPDATE t SET qty=127.5 WHERE id=2')).rowsChanged, 0);
  assert.deepEqual(await db.all("UPDATE t SET qty='999' WHERE id=2 RETURNING *"), []);
  assert.equal((await db.query("INSERT INTO t (qty) SELECT '128' FROM t WHERE id=2")).rowsChanged, 0);
});
