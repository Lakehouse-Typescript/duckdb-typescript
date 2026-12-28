import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, relative } from 'node:path';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'orders-union-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const db = await open();
  t.after(() => db.close());
  const save = async (name, sql) => {
    const path = join(root, name + '.parquet');
    await db.exec('COPY (' + sql + ') TO ? (FORMAT PARQUET, COMPRESSION UNCOMPRESSED, ROW_GROUP_SIZE 1024)', [path]);
    return path;
  };
  return { db, root, save };
}

test('union_by_name keeps the first spelling, appends new fields and attaches each path last', async t => {
  const { db, root, save } = await fixture(t);
  const a = await save("orders-1 #100% O'Brien", "SELECT 1::INT AS id, 'Oslo' AS city");
  const b = await save('orders-2', "SELECT 'Berlin' AS \"CITY\", 9007199254740993::BIGINT AS \"ID\", 5::INTEGER AS amount");
  const c = await save('orders-3', "SELECT 9::INTEGER AS amount, 9007199254740994::BIGINT AS id");
  const result = await db.query('FROM read_parquet(?, union_by_name=true, filename=true) ORDER BY id', [join(root, 'orders-[1-3]*.parquet')]);
  assert.deepEqual(result.columnNames(), ['id', 'city', 'amount', 'filename']);
  assert.deepEqual(result.columnTypes(), ['BIGINT', 'VARCHAR', 'INTEGER', 'VARCHAR']);
  assert.deepEqual(result.rows, [
    { id: 1, city: 'Oslo', amount: null, filename: a },
    { id: 9007199254740993n, city: 'Berlin', amount: 5, filename: b },
    { id: 9007199254740994n, city: null, amount: 9, filename: c },
  ]);
  const prepared = await db.prepare('SELECT src, count(*) AS n FROM parquet_scan(?, filename=?, union_by_name=?) GROUP BY src ORDER BY src');
  try {
    assert.deepEqual(await prepared.all([[b,a,b], 'src', true]), [{ src: a, n: 1 }, { src: b, n: 2 }]);
    assert.deepEqual(await prepared.all([[c,a], 'src', true]), [{ src: a, n: 1 }, { src: c, n: 1 }]);
  } finally { await prepared.close(); }
});

test('filename alone keeps the first schema, checks conflicts and honors boolean and text options', async t => {
  const { db, root, save } = await fixture(t);
  const a = await save('a', "SELECT 1 AS id, 'first' AS note");
  const b = await save('b', "SELECT 42 AS extra, 'second' AS note, 2 AS id");
  const c = await save('c', "SELECT 3 AS id, 'physical' AS filename");
  assert.deepEqual(await db.all('FROM read_parquet(?, filename=true) ORDER BY id', [[a,b]]),
    [{ id: 1, note: 'first', filename: a }, { id: 2, note: 'second', filename: b }]);
  const local = relative(process.cwd(), a);
  assert.equal((await db.get('FROM read_parquet(?, filename=true)', [local])).filename, local);
  assert.equal((await db.get('FROM read_parquet(?, filename=true)', [local.replace('a.parquet', 'a*.parquet')])).filename, local);
  await assert.rejects(db.all('FROM read_parquet(?, union_by_name=false)', [[a,c]]), /union_by_name/);
  await assert.rejects(db.all('FROM read_parquet(?, union_by_name=true, filename=true)', [[a,c]]), { code: 'BINDER' });
  await assert.rejects(db.all("FROM read_parquet(?, filename='ID')", [c]), { code: 'BINDER' });
  assert.deepEqual(await db.get("FROM read_parquet(?, filename='false')", [c]), { id: 3, filename: 'physical', false: c });
  assert.deepEqual(await db.get('FROM read_parquet(?, filename=false)', [c]), { id: 3, filename: 'physical' });
  await assert.rejects(db.query("FROM read_parquet(?, union_by_name='maybe')", [a]), { code: 'BINDER' });
  await assert.rejects(db.query('FROM read_parquet(?, union_by_name=true)', [join(root, 'missing*.parquet')]), { code: 'IO' });
});

test('Parquet unions scan object store ranges, retain empty-file fields, and respect external access', async t => {
  const { db, save } = await fixture(t);
  const a = await save('empty', 'SELECT 1 AS id, 1 AS extra WHERE false');
  const b = await save('rows', "SELECT i AS id, repeat('x', 128) || i AS body FROM range(8192) t(i)");
  const files = new Map([['events/a.parquet', await readFile(a)], ['events/b %2B.parquet', await readFile(b)]]);
  const info = path => ({ path, size: files.get(path).length, modified: 0 });
  let bytesRead = 0;
  db.registerStore('s3://warehouse', {
    async list() { return [...files.keys()].map(info); },
    async info(path) { return files.has(path) ? info(path) : null; },
    async open(path) {
      const bytes = files.get(path);
      return { size: bytes.length, async read(start, size) { bytesRead += size; return bytes.subarray(start, start + size); } };
    },
  });
  const sql = "SELECT id, extra, src FROM read_parquet('s3://warehouse/events/*.parquet', union_by_name=true, filename='src') LIMIT 1";
  assert.deepEqual(await db.get(sql), { id: 0, extra: null, src: 's3://warehouse/events/b %2B.parquet' });
  assert.ok(bytesRead > 0 && bytesRead < files.get('events/b %2B.parquet').length, String(bytesRead));
  const restricted = await open(':memory:', { externalAccess: false });
  try { await assert.rejects(restricted.all(sql), { code: 'READ_ONLY' }); }
  finally { await restricted.close(); }
});

test('union_by_name aligns struct fields recursively and preserves nulls and 64-bit children', async t => {
  const { db, save } = await fixture(t);
  const a = await save('one', 'SELECT 1 AS id, {a:1,b:22} AS x, [{value:1::INTEGER}] AS items');
  const b = await save('two', 'SELECT 2 AS id, {B:33,c:4} AS x, [{value:9007199254740993::BIGINT, qty:3},null] AS items');
  const c = await save('three', 'SELECT 3 AS id, {d:5} AS x');
  const d = await save('four', 'SELECT 4 AS id, CASE WHEN false THEN {a:0} ELSE NULL END AS x');
  const rows = await db.all('FROM read_parquet(?, union_by_name=true) ORDER BY id', [[a,b,c,d]]);
  assert.deepEqual(rows, [
    { id: 1, x: { a: 1, b: 22, c: null, d: null }, items: [{ value: 1, qty: null }] },
    { id: 2, x: { a: null, b: 33, c: 4, d: null }, items: [{ value: 9007199254740993n, qty: 3 }, null] },
    { id: 3, x: { a: null, b: null, c: null, d: 5 }, items: null },
    { id: 4, x: null, items: null },
  ]);
});
