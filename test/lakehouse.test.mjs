import assert from 'node:assert/strict';
import { mkdtemp, readdir, rename, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';
import { DeltaTable, s } from 'delta-typescript';
import { defineSchema, optional, required } from 'iceberg-typescript';
import { LocalTable } from 'iceberg-typescript/table';

async function fixture(t, options = {}) {
  const root = await mkdtemp(join(tmpdir(), 'duckdb-snapshots-'));
  const db = await open(':memory:', options);
  t.after(async () => { await db.close(); await rm(root, { recursive: true, force: true }); });
  return { db, ice: join(root, 'ice'), delta: join(root, 'delta') };
}

const iceSchema = defineSchema([required('id', 'int'), optional('label', 'string'), required('cost', 'long')]);
const deltaSchema = s.struct({ id: s.integer(), label: s.string().nullable(), cost: s.long() });
const rows = [
  { id: 1, label: 'one', cost: 101n }, { id: 2, label: null, cost: 200n },
  { id: 3, label: 'three', cost: 9007199254740993n },
];

for (const format of ['iceberg', 'delta']) {
  test(format + ' pushes filters into the reader and skips a file that cannot match', async t => {
    const { db, ice, delta } = await fixture(t);
    const path = format === 'iceberg' ? ice : delta;
    const empty = format === 'iceberg' ? await LocalTable.create(path, iceSchema) : await DeltaTable.create(path, deltaSchema);
    const source = format + '_scan(?)';
    assert.deepEqual(await db.all('SELECT id FROM ' + source, [path]), []);
    const first = await empty.append(rows.slice(0, 2));
    const file = (await readdir(path, { recursive: true })).find(p => p.endsWith('.parquet'));
    await first.append(rows.slice(2));
    // A scan that merely applies WHERE after opening all data files would fail here.
    await rename(join(path, file), join(path, file + '.moved'));
    const sql = 'SELECT label FROM ' + source + ' WHERE id >= ? AND upper(label) = \'THREE\'';
    const plan = await db.all('EXPLAIN ' + sql, [path, 3]);
    assert.match(plan[0].plan, /partial_filters=/);
    assert.match(plan[0].plan, /projection=\[id, label\]/);
    assert.deepEqual(await db.all(sql, [path, 3]), [{ label: 'three' }]);
    assert.deepEqual(await db.all('SELECT cost FROM ' + source + ' WHERE 3 = id', [path]),
      [{ cost: 9007199254740993n }]);
    await assert.rejects(db.all('SELECT * FROM ' + source, [path]));
  });
}

test('Iceberg resolves snapshot schemas and handles equality and position deletes before LIMIT', async t => {
  const { db, ice } = await fixture(t);
  let table = await LocalTable.create(ice, iceSchema, { formatVersion: 2 });
  table = await table.append(rows);
  const before = table.currentSnapshot()['snapshot-id'];
  const [{ file }] = await table.planFiles();
  table = await table.deletePositions([{ path: file.path, position: 0n }]);
  table = await table.deleteEqual(['id'], [{ id: 2 }]);
  await table.updateSchema(edit => { edit.renameColumn('label', 'title'); });
  assert.deepEqual(await db.all('SELECT title FROM iceberg_scan(?) LIMIT 1', [ice]), [{ title: 'three' }]);
  const historical = await db.prepare('SELECT label FROM iceberg_scan(?, snapshot_from_id = ?) WHERE id IN (1,2) ORDER BY id');
  assert.deepEqual(await historical.all([ice, before]), [{ label: 'one' }, { label: null }]);
  assert.deepEqual(await db.get('SELECT count(*) AS n FROM iceberg_scan(?)', [ice]), { n: 1 });
  await assert.rejects(db.query('FROM iceberg_scan(?, snapshot_id = 0)', [ice]));
});

test('Delta deletion vectors, time travel and joining both formats', async t => {
  const { db, ice, delta } = await fixture(t);
  const table = await (await DeltaTable.create(delta, deltaSchema, { deletionVectors: true })).append(rows);
  await table.delete({ where: { op: 'eq', column: 'id', value: 1 } });
  await (await LocalTable.create(ice, iceSchema)).append(rows);
  assert.deepEqual(await db.all('SELECT id FROM delta_scan(?) WHERE label IS NULL', [delta]), [{ id: 2 }]);
  assert.deepEqual(await db.all('SELECT id FROM delta_scan(?, version = ?) ORDER BY id', [delta, table.version]),
    [{ id: 1 }, { id: 2 }, { id: 3 }]);
  assert.deepEqual(await db.all('SELECT i.id FROM iceberg_scan(?) i JOIN delta_scan(?) d ON i.id=d.id ORDER BY i.id',
    [ice, delta]), [{ id: 2 }, { id: 3 }]);
  assert.deepEqual(await db.get('SELECT count(*) AS n FROM delta_scan(?)', [delta]), { n: 2 });
  assert.deepEqual(await Array.fromAsync(db.stream('SELECT id FROM delta_scan(?) WHERE label IS NOT NULL', [delta])),
    [{ id: 3 }]);
});

test('decimal, time and nested types preserve their declared representation', async t => {
  const { db, delta } = await fixture(t, { dates: 'string' });
  const schema = s.struct({ d: s.date(), stamp: s.timestampNtz(), amount: s.decimal(15, 2),
    item: s.struct({ tags: s.array(s.string()), counts: s.map(s.string(), s.long()) }) });
  await (await DeltaTable.create(delta, schema)).append([{
    d: '2026-01-02', stamp: 1234567n, amount: '4.50', item: { tags: ['a', 'b'], counts: new Map([['a', 3n]]) },
  }]);
  assert.deepEqual(await db.get('FROM delta_scan(?)', [delta]), {
    d: '2026-01-02', stamp: '1970-01-01T00:00:01.234567', amount: '4.50',
    item: { tags: ['a', 'b'], counts: new Map([['a', 3]]) },
  });
});

test('external access and snapshot options are checked before opening a table', async t => {
  const { db } = await fixture(t, { externalAccess: false });
  for (const fn of ['delta_scan', 'iceberg_scan']) {
    await assert.rejects(db.query('FROM ' + fn + '(?)', ['missing']), { code: 'READ_ONLY' });
  }
  const { db: local } = await fixture(t);
  for (const query of ["FROM delta_scan('x', version='oops')", "FROM iceberg_scan('x', bad=true)",
    "FROM delta_scan('x', version=1, timestamp='2025-01-01')", "FROM iceberg_scan(['x','y'])"])
    await assert.rejects(local.query(query), { code: 'BINDER' });
});
