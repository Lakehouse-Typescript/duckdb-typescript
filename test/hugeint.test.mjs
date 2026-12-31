import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IpcWriter, Vector } from 'datafusion-typescript/arrow';
import { DataType, Field, RecordBatch, Schema, open } from 'duckdb-typescript';

const min = -(1n << 127n), max = -min - 1n;
const overflow = { code: 'EXECUTION', message: /HUGEINT/ };

test('HUGEINT division and remainder preserve signed integers and nulls', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE inputs(id INT, a HUGEINT, b BIGINT)');
  await db.append('inputs', [
    { id: 1, a: max, b: 3 }, { id: 2, a: min, b: -3 }, { id: 3, a: -7n, b: 2 },
    { id: 4, a: 7n, b: -2 }, { id: 5, a: null, b: 0 }, { id: 6, a: 1n, b: null },
  ]);
  const result = await db.query('SELECT a // b AS q, a % b AS r FROM inputs ORDER BY id');
  assert.deepEqual(result.columnTypes(), ['HUGEINT', 'HUGEINT']);
  assert.deepEqual(result.getRowsJS(), [
    [max / 3n, 1], [min / -3n, -2], [-3, -1], [-3, 1], [null, null], [null, null],
  ]);
  const missing = await db.query('SELECT 7::HUGEINT // NULL AS q, NULL % 7::HUGEINT AS r');
  assert.deepEqual(missing.columnTypes(), ['HUGEINT', 'HUGEINT']);
  assert.deepEqual(missing.getRowsJS(), [[null, null]]);
});

test('HUGEINT division checks overflow before storing a quotient', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(n HUGEINT)');
  await db.append('t', [{ n: 7n }, { n: min }]);
  await assert.rejects(db.exec('UPDATE t SET n = n // -1'), overflow);
  assert.deepEqual(await db.all('FROM t ORDER BY n'), [{ n: min }, { n: 7 }]);
  assert.deepEqual(await db.get('SELECT n % -1 AS r FROM t WHERE n < 0'), { r: 0 });
  for (const op of ['//', '%']) {
    await assert.rejects(db.get('SELECT 7::HUGEINT ' + op + ' 0'), { code: 'EXECUTION', message: /zero/i });
  }
});

test('HUGEINT casts check the signed range before another expression consumes the result', async t => {
  const db = await open();
  t.after(() => db.close());
  const cast = await db.prepare('SELECT CAST(?::HUGEINT AS VARCHAR) AS v');
  t.after(() => cast.close());
  for (const n of [min, max]) assert.deepEqual(await cast.get([String(n)]), { v: String(n) });
  for (const n of [min - 1n, max + 1n]) {
    await assert.rejects(cast.get([String(n)]), overflow);
    await assert.rejects(db.get(`SELECT CAST(HUGEINT '${n}' AS VARCHAR)`), overflow);
  }
  const input = [min, min - 1n, max, max + 1n, null, 'bad', '7'].map((v, i) => ({ i, v: v === null ? null : String(v) }));
  await db.register('source', input);
  assert.deepEqual(await db.all('SELECT TRY_CAST(v AS HUGEINT) AS n FROM source ORDER BY i'),
    [min, null, max, null, null, null, 7].map(n => ({ n })));
  assert.deepEqual(await db.get('SELECT count(TRY_CAST(v AS HUGEINT)) AS n FROM source'), { n: 3 });
  await assert.rejects(db.get('SELECT max(CAST(v AS HUGEINT)) FROM source WHERE i < 4'), overflow);
});

test('failed HUGEINT writes leave the entire statement and persisted table unchanged', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'hugeint-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'db');
  const db = await open(path);
  const original = [{ id: 1, n: min }, { id: 2, n: max }];
  try {
    await db.exec('CREATE TABLE history(id INT PRIMARY KEY, n HUGEINT)');
    await db.append('history', original);
    for (const n of [min - 1n, max + 1n]) {
      await assert.rejects(db.exec('INSERT INTO history VALUES (3, ?), (4, ?)', ['5', String(n)]), overflow);
      await assert.rejects(db.append('history', [{ id: 3, n: '5' }, { id: 4, n: String(n) }]), overflow);
      await assert.rejects(db.exec('INSERT OR REPLACE INTO history VALUES (1, ?) RETURNING id', [String(n)]), overflow);
    }
    await assert.rejects(db.exec(`INSERT INTO history
      SELECT i + 3, CASE WHEN i = 20000 THEN ? ELSE '1' END FROM range(20001) t(i)`, [String(max + 1n)]), overflow);
    await assert.rejects(db.exec('UPDATE history SET n = n + 1'), overflow);
    await assert.rejects(db.exec('UPDATE history SET n = n - 1 RETURNING id'), overflow);
    await assert.rejects(db.exec('CREATE OR REPLACE TABLE history AS SELECT id, n + 1 AS n FROM history'), overflow);
    await assert.rejects(db.transaction(async tx => {
      await tx.exec('INSERT INTO history VALUES (3, 42)');
      await tx.exec('UPDATE history SET n = n + 1 WHERE id = 2');
    }), overflow);
    assert.deepEqual(await db.all('FROM history ORDER BY id'), original);
  } finally { await db.close(); }
  const saved = await open(path);
  t.after(() => saved.close());
  assert.deepEqual(await saved.all('FROM history ORDER BY id'), original);
});

test('nested HUGEINT writes and casts check individual values and preserve scaled decimals', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(ids HUGEINT[], price DECIMAL(40,1))');
  await db.exec('INSERT INTO t VALUES ([?, NULL], ?)', [max, String(max + 1n) + '.1']);
  await assert.rejects(db.exec('INSERT INTO t VALUES ([?], 0)', [String(max + 1n)]), overflow);
  assert.deepEqual(await db.all('FROM t'), [{ ids: [max, null], price: String(max + 1n) + '.1' }]);
  assert.deepEqual(await db.get(`SELECT TRY_CAST({'lo': ?, 'hi': ?} AS STRUCT(lo HUGEINT, hi HUGEINT)) AS r`,
    [String(min - 1n), String(max)]), { r: { lo: null, hi: max } });
  assert.deepEqual(await db.get('SELECT TRY_CAST([?, ?, NULL] AS HUGEINT[]) AS ids', [String(min), String(min - 1n)]),
    { ids: [min, null, null] });
});

test('registration checks wide integer buffers before replacing a connection-local table', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.register('active', [{ id: 7 }]);
  const type = DataType.Decimal256(39, 0);
  await assert.rejects(db.register('active', [{ id: max + 1n }], { id: type }), overflow);
  const schema = new Schema([new Field('id', type)]);
  const writer = new IpcWriter(schema, { format: 'stream' });
  const batch = new RecordBatch(schema, [Vector.from(type, [min, null, min - 1n])]);
  const bytes = Buffer.concat([writer.encode(batch), writer.finish()]);
  await assert.rejects(db.registerArrow('active', bytes), overflow);
  assert.deepEqual(await db.all('FROM active'), [{ id: 7 }]);
});
