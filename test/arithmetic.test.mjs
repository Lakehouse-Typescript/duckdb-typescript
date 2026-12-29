import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';
import { overflowCases } from './cases.mjs';

const overflow = { code: 'EXECUTION', message: /overflow|HUGEINT range/i };

test('integer expressions check their result before casts, aggregates and predicates', async t => {
  const db = await open();
  t.after(() => db.close());
  for (const sql of overflowCases) await assert.rejects(db.query(sql), overflow, sql);
  for (const sql of [
    'SELECT (2147483647::INTEGER + 1)::BIGINT',
    'SELECT SUM(x + 1) FROM (VALUES (2147483647::INTEGER), (1)) t(x)',
    'SELECT 1 FROM (VALUES (9223372036854775807::BIGINT)) t(x) WHERE x + 1 > 0',
    'WITH t AS (SELECT 2147483647 + 0 AS n) SELECT n + 1 FROM t',
    'SELECT 1 FROM (SELECT 1) t WHERE (SELECT 127::TINYINT + 1) > 0',
  ]) await assert.rejects(db.query(sql), overflow, sql);
  const increment = await db.prepare('SELECT ?::BIGINT + 1 AS n');
  t.after(() => increment.close());
  await assert.rejects(increment.get([9223372036854775807n]), overflow);
  assert.deepEqual(await increment.get([9223372036854775806n]), { n: 9223372036854775807n });
});

test('a late overflow keeps every stored row and the previous table definition', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-arithmetic-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, 'accounts.dtsdb');
  const db = await open(path);
  const original = [{ id: 1, balance: 10 }, { id: 2, balance: 9223372036854775807n }];
  try {
    await db.exec('CREATE TABLE accounts(id INTEGER PRIMARY KEY, balance BIGINT)');
    await db.exec('INSERT INTO accounts VALUES (1, 10), (2, 9223372036854775807)');
    for (const sql of [
      'UPDATE accounts SET balance = balance + 1',
      'UPDATE accounts SET balance = balance + 1 RETURNING *',
      'UPDATE accounts SET balance = balance - 1 RETURNING balance + 2',
      'INSERT INTO accounts VALUES (3, 10), (4, 2147483647::INTEGER + 1)',
      'INSERT INTO accounts SELECT i+3, 9223372036854755807::BIGINT+i FROM range(20002) t(i)',
      'CREATE OR REPLACE TABLE accounts AS SELECT id, balance * 2 AS balance FROM accounts',
    ]) {
      await assert.rejects(db.exec(sql), overflow, sql);
      assert.deepEqual(await db.all('FROM accounts ORDER BY id'), original);
    }
  } finally { await db.close(); }
  const reopened = await open(path);
  t.after(() => reopened.close());
  assert.deepEqual(await reopened.all('FROM accounts ORDER BY id'), original);
  await assert.rejects(reopened.exec('INSERT INTO accounts VALUES (1, 0)'), { code: 'CONSTRAINT' });
});

test('computed values use the declared width of the destination', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t (id INTEGER, amount BIGINT)');
  await db.exec('INSERT INTO t VALUES (1, 1 + 2)');
  await db.exec('INSERT INTO t SELECT 2, 3 + 4');
  await db.exec('UPDATE t SET amount = 2 * 3 WHERE id = 1');
  const result = await db.query('SELECT amount + 2147483647 AS n FROM t ORDER BY id');
  assert.equal(result.columns[0].type, 'BIGINT');
  assert.deepEqual(result.getRowsJS(), [[2147483653], [2147483654]]);
});
