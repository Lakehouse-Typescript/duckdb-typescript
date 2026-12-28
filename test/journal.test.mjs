import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open } from 'duckdb-typescript';

async function file(t) {
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-log-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return join(dir, 'db.dtsdb');
}

test('a single-row change appends pages, keeping the committed file prefix', async t => {
  const path = await file(t);
  const db = await open(path, { persistence: 'incremental' });
  t.after(() => db.close());
  await db.exec('CREATE TABLE ledger AS SELECT range AS id, range*10 AS cost FROM range(50000)');
  const initial = await readFile(path);
  await db.exec('UPDATE ledger SET cost=-7 WHERE id = 999');
  const after = await readFile(path);
  assert.deepEqual(after.subarray(0, initial.length), initial);
  assert.ok(after.length > initial.length && after.length - initial.length < initial.length / 10);
  await db.exec('BEGIN; DELETE FROM ledger; ROLLBACK');
  assert.equal((await stat(path)).size, after.length);
  await assert.rejects(open(path), { code: 'IO' });
  const reader = await open(path, { readOnly: true });
  t.after(() => reader.close());
  await db.exec('INSERT INTO ledger VALUES(50000,-8)');
  assert.deepEqual(await reader.all('FROM ledger WHERE cost < 0'), [{ id: 999, cost: -7 }]);
  await db.close();
  const saved = await open(path);
  t.after(() => saved.close());
  assert.deepEqual(await saved.all('FROM ledger WHERE cost < 0 ORDER BY id'), [
    { id: 999, cost: -7 }, { id: 50000, cost: -8 },
  ]);
  assert.equal((await saved.get('SELECT count(*) n FROM ledger')).n, 50001);
});

test('incomplete commits recover as a unit, readers leave tails alone and writers repair them', async t => {
  const path = await file(t);
  const db = await open(path, { persistence: 'incremental' });
  await db.exec('CREATE TABLE a(i INT PRIMARY KEY); CREATE TABLE b(j INT); INSERT INTO a VALUES (1)');
  const end = (await stat(path)).size;
  await db.exec('BEGIN; INSERT INTO a VALUES (2); INSERT INTO b VALUES (3); COMMIT');
  await db.close();
  const bytes = await readFile(path);
  for (const cut of [end + 1, end + 7, end + 8, end + 45, bytes.length - 1]) {
    await writeFile(path, bytes.subarray(0, cut));
    const reader = await open(path, { readOnly: true });
    assert.deepEqual(await reader.all('FROM a'), [{ i: 1 }]);
    assert.deepEqual(await reader.all('FROM b'), []);
    await reader.close();
    assert.equal((await stat(path)).size, cut);
    const writer = await open(path);
    assert.equal((await stat(path)).size, end);
    await assert.rejects(writer.exec('INSERT INTO a VALUES (1)'), { code: 'CONSTRAINT' });
    await writer.exec('INSERT INTO b VALUES (4)');
    await writer.close();
    const recovered = await open(path);
    assert.deepEqual(await recovered.all('FROM b'), [{ j: 4 }]);
    await recovered.close();
  }
  await writeFile(path, bytes);
  const committed = await open(path);
  assert.deepEqual(await committed.all('FROM a ORDER BY i'), [{ i: 1 }, { i: 2 }]);
  assert.deepEqual(await committed.all('FROM b'), [{ j: 3 }]);
  await committed.close();
});

test('a damaged complete frame fails closed and preserves the database for inspection', async t => {
  const path = await file(t);
  const db = await open(path, { persistence: 'incremental' });
  await db.exec('CREATE TABLE items AS SELECT range FROM range(500)');
  await db.close();
  const original = await readFile(path);
  for (const offset of [8, 12, 53, original.length - 1]) {
    const bad = Buffer.from(original);
    bad[offset] ^= 4;
    await writeFile(path, bad);
    await assert.rejects(open(path), { code: 'IO' });
    assert.deepEqual(await readFile(path), bad);
  }
  await writeFile(path, original);
  await (await open(path)).close();
});

test('format transitions preserve views and macros across auto-compaction and reopen', async t => {
  const path = await file(t);
  const first = await open(path);
  await first.exec('CREATE TABLE t(i INT); CREATE VIEW v AS SELECT i FROM t; CREATE MACRO twice(x) AS x + x');
  await first.close();
  const v1 = (await readFile(path)).subarray(0, 8);
  const db = await open(path, { persistence: 'incremental' });
  await db.exec('INSERT INTO t VALUES (0)');
  const v2 = (await readFile(path)).subarray(0, 8);
  assert.notDeepEqual(v2, v1);
  let compacted = false, size = 0;
  for (let i = 1; i <= 130; i++) {
    await db.exec('UPDATE t SET i = ?', [i]);
    const now = (await stat(path)).size;
    if (now < size) compacted = true;
    size = now;
  }
  assert.equal(compacted, true);
  await db.close();
  const auto = await open(path);
  assert.deepEqual(await auto.get('SELECT twice(i) AS n FROM v'), { n: 260 });
  await auto.exec('INSERT INTO t VALUES (1)');
  await auto.close();
  assert.deepEqual((await readFile(path)).subarray(0, 8), v2);
  const legacy = await open(path, { persistence: 'snapshot' });
  await legacy.exec('DELETE FROM t WHERE i=130');
  await legacy.close();
  assert.deepEqual((await readFile(path)).subarray(0, 8), v1);
  const saved = await open(path);
  assert.deepEqual(await saved.all('FROM v'), [{ i: 1 }]);
  await saved.close();
});
