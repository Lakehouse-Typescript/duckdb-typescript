import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open, openDalStore } from 'duckdb-typescript';

function bucket(files) {
  const reads = [];
  const metadata = bytes => ({ isFile: () => true, contentLength: BigInt(bytes.length) });
  return {
    reads,
    async stat(path) {
      if (!files.has(path)) throw Object.assign(new Error('missing'), { code: 'NotFound' });
      return metadata(files.get(path));
    },
    async list(prefix, { recursive }) {
      assert.equal(recursive, true);
      return [...files].filter(([name]) => prefix === '/' || name.startsWith(prefix))
        .map(([name, bytes]) => ({ path: () => name, metadata: () => metadata(bytes) }));
    },
    async openRangeSource(path, { signal }) {
      const bytes = files.get(path);
      return {
        size: bytes.length,
        async readRange(offset, length, active) {
          assert.equal(active, signal);
          signal.throwIfAborted();
          reads.push({ path, offset, length });
          return bytes.subarray(offset, offset + length);
        },
      };
    },
  };
}

test('read projected Parquet ranges through one database and its connections', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-store-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const db = await open(), other = await open();
  t.after(() => Promise.all([db.close(), other.close()]));
  const c = db.connect();
  const path = join(dir, 'data.parquet');
  await db.exec("COPY (SELECT i AS id, repeat('x', 50) || i AS note FROM range(8192) t(i)) TO ? (FORMAT PARQUET, ROW_GROUP_SIZE 1024, COMPRESSION UNCOMPRESSED)", [path]);
  const file = await readFile(path);
  const op = bucket(new Map([['events/a.parquet', file], ['events/b.parquet', file]]));
  assert.equal(db.registerStore('s3://warehouse/', openDalStore(op)), db);
  const sql = 'SELECT id FROM read_parquet(?) LIMIT 2', args = ['s3://warehouse/events/a.parquet'];
  assert.deepEqual(await c.all(sql, args), [{ id: 0 }, { id: 1 }]);
  assert.ok(op.reads.some(r => r.offset > 0));
  assert.ok(op.reads.reduce((total, r) => total + r.length, 0) < file.length);
  await assert.rejects(other.all(sql, args), /registerStore/);
  assert.deepEqual(await db.transaction(tx => tx.get("SELECT count(*) AS n FROM 's3://warehouse/events/*.parquet'")), { n: 16384 });
  const statement = await c.prepare(sql);
  assert.deepEqual(await statement.all(args), [{ id: 0 }, { id: 1 }]);
  assert.equal(db.unregisterStore('s3://warehouse'), true);
  assert.equal(db.unregisterStore('s3://warehouse'), false);
  await assert.rejects(statement.all(args), /registerStore/);
  await statement.close();
});

test('origins, visibility, replacement and external access', async t => {
  const db = await open(), locked = await open(':memory:', { externalAccess: false });
  t.after(() => Promise.all([db.close(), locked.close()]));
  const op = bucket(new Map([['a.csv', Buffer.from('id\n1\n')]]));
  const store = openDalStore(op);
  for (const url of ['file://server', 'bucket', 's3://a/key', 's3://user@bucket', 's3://bucket?x'])
    assert.throws(() => db.registerStore(url, store), { code: 'PARAMETER' });
  assert.throws(() => locked.registerStore('s3://a', store), { code: 'READ_ONLY' });
  const sql = "SELECT id FROM 's3://a/a.csv'";
  db.registerStore('s3://a', store);
  assert.deepEqual(await db.all(sql), [{ id: 1 }]);
  const alt = bucket(new Map([['a.csv', Buffer.from('id\n2\n')]]));
  db.registerStore('s3://a', openDalStore(alt)(new AbortController().signal));
  assert.deepEqual(await db.all(sql), [{ id: 2 }]);
  await db.close();
  assert.throws(() => db.registerStore('s3://a', store), { code: 'CLOSED' });
});

test('cancel a pending remote read and keep the connection usable', async t => {
  const db = await open();
  t.after(() => db.close());
  const op = bucket(new Map([['a.parquet', Buffer.alloc(256)]]));
  const controller = new AbortController();
  op.openRangeSource = async (path, { signal }) => {
    controller.abort();
    signal.throwIfAborted();
    assert.fail('expected the query signal');
  };
  db.registerStore('s3://a', openDalStore(op));
  await assert.rejects(db.query("FROM 's3://a/a.parquet'", [], { signal: controller.signal }), { code: 'INTERRUPTED' });
  assert.deepEqual(await db.get('SELECT 1 AS n'), { n: 1 });
});
