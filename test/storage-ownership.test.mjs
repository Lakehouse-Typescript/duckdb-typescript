import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { link, lstat, mkdir, mkdtemp, readFile, rename, rm, symlink, writeFile } from 'node:fs/promises';
import { hostname, tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

async function workspace(t) {
  const root = await mkdtemp(join(tmpdir(), 'duckdb-ownership-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dir = join(root, 'data');
  await mkdir(dir);
  return { root, dir, path: join(dir, 'orders.dtsdb') };
}

async function seeded(t, path, persistence, id) {
  const db = await open(path, { persistence });
  t.after(() => db.close());
  await db.exec('CREATE TABLE orders(id INT); INSERT INTO orders VALUES (' + id + ')');
  return db;
}

for (const persistence of ['snapshot', 'incremental']) {
  for (const operation of ['rename', 'overwrite']) {
    test(persistence + ' rejects a same-size replacement via ' + operation + ' before publishing', async t => {
      const { path } = await workspace(t);
      const db = await seeded(t, path, persistence, 1);
      const other = path + '.restored';
      await (await seeded(t, other, persistence, 8)).close();
      const original = await readFile(path), restored = await readFile(other);
      assert.equal(original.length, restored.length);
      await db.exec('BEGIN; INSERT INTO orders VALUES (2)');
      if (operation === 'rename') await rename(other, path);
      else await writeFile(path, restored);
      await assert.rejects(db.exec('COMMIT'), { code: 'CONFLICT' });
      await assert.rejects(db.exec('DELETE FROM orders'), { code: 'IO' });
      assert.deepEqual(await db.all('FROM orders'), [{ id: 1 }]);
      await db.close();
      assert.deepEqual(await readFile(path), restored);
      const current = await open(path);
      t.after(() => current.close());
      assert.deepEqual(await current.all('FROM orders'), [{ id: 8 }]);
    });
  }

  test(persistence + ' checks the sidecar owner even when the data file has the same identity', async t => {
    const { path } = await workspace(t);
    const db = await seeded(t, path, persistence, 1);
    await rm(path + '.lock');
    const newer = await open(path);
    t.after(() => newer.close());
    await assert.rejects(db.exec('INSERT INTO orders VALUES (3)'), { code: 'CONFLICT' });
    await db.close();
    await assert.rejects(open(path), { code: 'IO' });
    await newer.exec('INSERT INTO orders VALUES (4)');
    await newer.close();
    const current = await open(path, { readOnly: true });
    t.after(() => current.close());
    assert.deepEqual(await current.all('FROM orders ORDER BY id'), [{ id: 1 }, { id: 4 }]);
  });

  test(persistence + ' resolves file and directory aliases before taking ownership or exporting',
    { skip: process.platform === 'win32' }, async t => {
      const { root, dir, path } = await workspace(t);
      const db = await seeded(t, path, persistence, 1);
      const alias = join(root, 'same-file'), parent = join(root, 'alias');
      await symlink(path, alias);
      await symlink(dir, parent, 'dir');
      await assert.rejects(open(alias), { code: 'IO' });
      const before = await readFile(path);
      for (const suffix of ['', '.lock', '.lock.recovery']) {
        await assert.rejects(db.exec('COPY (SELECT 9) TO ? (FORMAT CSV)', [join(parent, 'orders.dtsdb' + suffix)]),
          { code: 'IO' });
      }
      assert.deepEqual(await readFile(path), before);
      await db.close();
      const writer = await open(alias);
      t.after(() => writer.close());
      await assert.rejects(open(path), { code: 'IO' });
      await assert.rejects(writer.exec('COPY (SELECT 9) TO ? (FORMAT CSV)', [alias]), { code: 'IO' });
      await writer.exec('INSERT INTO orders VALUES (2)');
      await writer.close();
      assert.equal((await lstat(alias)).isSymbolicLink(), true);
      const reader = await open(path, { readOnly: true });
      t.after(() => reader.close());
      assert.deepEqual(await reader.all('FROM orders ORDER BY id'), [{ id: 1 }, { id: 2 }]);
    });

  test(persistence + ' reads hard-linked data and detects a link added while writing', async t => {
    const { path } = await workspace(t);
    const db = await seeded(t, path, persistence, 1);
    const alias = path + '.copy';
    await link(path, alias);
    await assert.rejects(open(alias), { code: 'IO' });
    await assert.rejects(db.exec('INSERT INTO orders VALUES (5)'), { code: 'CONFLICT' });
    await db.close();
    const reader = await open(alias, { readOnly: true });
    t.after(() => reader.close());
    assert.deepEqual(await reader.all('FROM orders'), [{ id: 1 }]);
  });
}

test('recovery handles repeated crashes and defers to a live or unidentified recovery owner', async t => {
  const { path } = await workspace(t);
  await (await seeded(t, path, 'incremental', 1)).close();
  const owner = (pid = 2147483647) => JSON.stringify({ format: 'DTSDB', id: randomUUID(), host: hostname(), pid });
  const lock = path + '.lock', guard = lock + '.recovery';
  await writeFile(lock, owner());
  for (const text of [owner(process.pid), 'unidentified']) {
    await writeFile(guard, text);
    await assert.rejects(open(path), { code: 'IO' });
    assert.equal(await readFile(guard, 'utf8'), text);
  }
  await writeFile(guard, owner());
  await writeFile(guard + '.recovery', owner());
  const settled = await Promise.allSettled(Array.from({ length: 6 }, () => open(path)));
  const writers = settled.filter(r => r.status === 'fulfilled').map(r => r.value);
  t.after(async () => Promise.all(writers.map(db => db.close())));
  assert.equal(writers.length, 1);
  const [writer] = writers;
  assert.deepEqual(await writer.all('FROM orders'), [{ id: 1 }]);
  await writer.close();
  for (const name of [lock, guard, guard + '.recovery']) await assert.rejects(lstat(name), { code: 'ENOENT' });
});

test('incremental snapshots reuse unchanged tables through row, schema, order and length changes', async t => {
  const { path } = await workspace(t);
  const db = await open(path, { persistence: 'incremental' });
  t.after(() => db.close());
  await db.exec(`BEGIN; CREATE TABLE head(i INT); INSERT INTO head VALUES (1);
    CREATE TABLE ref AS SELECT i, 'entry-'||i AS label FROM range(10000) t(i);
    CREATE VIEW summary AS SELECT sum(i) AS total FROM ref;
    CREATE TABLE tail(id INT PRIMARY KEY, n INT DEFAULT 2); INSERT INTO tail(id) VALUES(5); COMMIT`);
  for (const sql of [
    'UPDATE tail SET n=n+1', 'UPDATE tail SET n=n+1', 'UPDATE head SET i=2',
    'INSERT INTO head VALUES (8),(9)', 'DROP TABLE head', 'CREATE TABLE head AS SELECT 99 AS i',
    'UPDATE ref SET i=-1 WHERE i=9999', 'INSERT INTO tail(id) VALUES (6)', 'DELETE FROM tail WHERE id=6',
  ]) {
    await db.exec(sql);
    const reader = await open(path, { readOnly: true });
    try {
      for (const query of ['FROM summary', 'FROM tail ORDER BY id','SELECT i,label FROM ref WHERE i<3 ORDER BY i']) {
        assert.deepEqual(await reader.all(query), await db.all(query));
      }
    } finally { await reader.close(); }
  }
  await db.close();
  const last = await open(path);
  t.after(() => last.close());
  assert.deepEqual(await last.all('FROM summary'), [{ total: 49985000 }]);
  assert.deepEqual(await last.all('FROM tail'), [{ id: 5, n: 4 }]);
  await assert.rejects(last.exec('INSERT INTO tail(id) VALUES (5)'), { code: 'CONSTRAINT' });
});
