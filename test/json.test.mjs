import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { gzipSync, zstdCompressSync } from 'node:zlib';
import { open } from 'duckdb-typescript';

async function fixture(t) {
  const db = await open();
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-json-'));
  t.after(async () => { await db.close(); await rm(dir, { recursive: true, force: true }); });
  return { db, dir };
}

test('JSON scans detect arrays after whitespace in globs, path lists and COPY', async t => {
  const { db, dir } = await fixture(t);
  const one = join(dir, 'one.json'), two = join(dir, 'two.json');
  await writeFile(one, '\t\r\n '.repeat(2300) + '[{"id":1}, {"id":2}]');
  await writeFile(two, '[{"id":3}]');
  const expected = [{ id: 1 }, { id: 2 }, { id: 3 }];
  for (const path of [join(dir, '*.json'), [one, two], dir])
    assert.deepEqual(await db.all("FROM read_json_auto(?, format='auto') ORDER BY id", [path]), expected);
  await db.exec('CREATE TABLE records(id INTEGER);');
  await db.exec('COPY records FROM ? (FORMAT JSON)', [one]);
  assert.deepEqual(await db.all('FROM records ORDER BY id'), expected.slice(0, 2));
});

test('arrays and line-delimited records mix across files, including compressed and empty inputs', async t => {
  const { db, dir } = await fixture(t);
  const one = join(dir, 'a #1.json'), two = join(dir, 'b.json.gz'), three = join(dir, 'c.json.zst');
  await writeFile(one, '{"id":1,"label":"item"}\n{"id":1,"label":"item"}\n');
  await writeFile(two, gzipSync('[{"id":2,"n":3}]'));
  await writeFile(three, zstdCompressSync('[{"id":3,"n":4}]'));
  await writeFile(join(dir, 'd.json'), '[]');
  await writeFile(join(dir, 'e.json'), '');
  const expected = [
    { id: 1, label: 'item', n: null }, { id: 1, label: 'item', n: null },
    { id: 2, label: null, n: 3 }, { id: 3, label: null, n: 4 },
  ];
  for (const paths of [join(dir, '*.json*'), [one, two, three], [one, join(dir, '*.json*')]])
    assert.deepEqual(await db.all('SELECT id, label, n FROM read_json(?) ORDER BY id', [paths]), expected);
  assert.deepEqual(await db.get('FROM read_json_auto(?)', [two]), { id: 2, n: 3 });
  const named = join(dir, 'encoded.data');
  await writeFile(named, gzipSync('[{"id":4}]'));
  assert.deepEqual(await db.all("FROM read_json(?, compression='gzip')", [named]), [{ id: 4 }]);
});

function store(files, onRead) {
  const sources = [];
  const info = path => ({ path, size: files.get(path).length, modified: 0 });
  return {
    sources,
    async info(path) { return files.has(path) ? info(path) : null; },
    async list(dir) { return [...files.keys()].filter(path => path.startsWith(dir)).map(info); },
    async open(path) {
      const bytes = files.get(path);
      const source = { path, closed: false, reads: [] };
      sources.push(source);
      return {
        size: bytes.length,
        async read(offset, length) {
          assert.equal(source.closed, false);
          source.reads.push({ offset, length });
          onRead?.();
          return bytes.subarray(offset, offset + length);
        },
        async close() { assert.equal(source.closed, false); source.closed = true; },
      };
    },
    create() { assert.fail('Unexpected write'); },
  };
}

test('registered stores use bounded detection reads and release each object on success and failure', async t => {
  const { db } = await fixture(t);
  const files = new Map([
    ['logs/a #?.json', Buffer.from('[{"id":10}]' + ' '.repeat(17000))],
    ['logs/b.json', Buffer.from('{"id":11}\n')],
    ['logs/c.json.gz', gzipSync('[{"id":12}]')],
  ]);
  const remote = store(files);
  db.registerStore('s3://warehouse', remote);
  const path = 's3://warehouse/logs/a%20%23%3F.json';
  assert.deepEqual(await db.all('FROM read_json_auto(?) LIMIT 1', [path]), [{ id: 10 }]);
  assert.deepEqual(remote.sources[0].reads, [{ offset: 0, length: 4096 }]);
  assert.deepEqual(await db.all("FROM 's3://warehouse/logs/*.json' ORDER BY id"), [{ id: 10 }, { id: 11 }]);
  assert.deepEqual(await db.all("FROM read_json_auto('s3://warehouse/logs/*.json*') ORDER BY id"),
    [{ id: 10 }, { id: 11 }, { id: 12 }]);
  files.set('logs/bad.json.gz', Buffer.from('bad gzip'));
  await assert.rejects(db.all("FROM read_json_auto('s3://warehouse/logs/bad.json.gz')"), { code: 'IO' });
  assert.ok(remote.sources.every(s => s.closed));
  await assert.rejects(db.query("FROM read_json('s3://unknown/file.json')"), /registerStore/);
});

test('explicit layouts use the requested decoder and cancellation closes an active probe', async t => {
  const { db } = await fixture(t);
  const files = new Map([['a.json', Buffer.from('[{"id":1}]')]]);
  const remote = store(files);
  db.registerStore('s3://data', remote);
  const path = 's3://data/a.json';
  assert.deepEqual(await db.all("FROM read_json(?,format='array')", [path]), [{ id: 1 }]);
  assert.equal(remote.sources.length, 2);
  await assert.rejects(db.query("FROM read_json(?,format='newline_delimited')", [path]), /object/i);
  await assert.rejects(db.query('FROM read_ndjson_auto(?)', [path]), /object/i);
  assert.ok(remote.sources.every(s => s.closed));
  const controller = new AbortController();
  const interrupted = store(files, () => controller.abort());
  db.registerStore('s3://data', interrupted);
  await assert.rejects(db.query('FROM read_json(?)', [path], { signal: controller.signal }), { code: 'INTERRUPTED' });
  assert.equal(interrupted.sources.length, 1);
  assert.ok(interrupted.sources[0].closed);
  assert.deepEqual(await db.get('SELECT 1 AS n'), { n: 1 });
});

test('mixed lists preserve encoded object names, empty inputs and the store’s location checks', async t => {
  const { db } = await fixture(t);
  const objects = new Map([
    ['id.json', Buffer.from('[{"id":1}]')], ['empty.json', Buffer.from('[]')], ['zero.json', Buffer.alloc(0)],
    ['literal [*] #?%.json', Buffer.from('{"id":2}\n')],
  ]);
  db.registerStore('s3://first', store(objects));
  db.registerStore('s3://second', store(new Map([['id.json', Buffer.from('{"id":3}')]])));
  const rows = paths => db.all('FROM read_json_auto(?) ORDER BY id', [paths]);
  const first = 's3://first/id.json';
  assert.deepEqual(await rows([first, 's3://first/empty.json']), [{ id: 1 }]);
  assert.deepEqual(await rows(['s3://first/zero.json', first, 's3://first/literal%20%5B%2A%5D%20%23%3F%25.json']),
    [{ id: 1 }, { id: 2 }]);
  await assert.rejects(rows([first, first]), /Duplicate location/);
  await assert.rejects(rows([first, 's3://second/id.json']), /same object store/);
  await assert.rejects(rows([first, 's3://first/absent*.json']), { code: 'IO' });
});

test('adjacent unsigned 64-bit JSON keys stay distinct through grouping, joins and COPY', async t => {
  const { db, dir } = await fixture(t);
  const a = 1n << 63n, b = a + 1n, max = (1n << 64n) - 1n;
  const orders = [a, b, a, max, 1n].map((id, i) => `{"id":${id},"qty":${i + 1},"cost":1.5}`);
  const lines = join(dir, 'orders.jsonl'), array = join(dir, 'orders.json.gz');
  await writeFile(lines, orders.join('\n'));
  await writeFile(array, gzipSync('[' + orders.join(',') + ']'));
  for (const [file, scan] of [
    [lines, 'read_ndjson_auto(?)'], [lines, "read_json(?, format='newline_delimited')"],
    [array, 'read_json_auto(?)'], [array, "read_json(?, format='array')"],
  ]) {
    const result = await db.query(`SELECT id, sum(qty) AS qty FROM ${scan} GROUP BY id ORDER BY id`, [file]);
    assert.deepEqual(result.columnTypes(), ['HUGEINT', 'HUGEINT']);
    assert.deepEqual(result.rows, [{ id: 1, qty: 5 }, { id: a, qty: 4 }, { id: b, qty: 2 }, { id: max, qty: 4 }]);
    assert.deepEqual(await db.all(`SELECT qty, cost FROM ${scan} o JOIN (SELECT ? AS id) k USING (id)`, [file, b]),
      [{ qty: 2, cost: 1.5 }]);
  }
  await db.exec('CREATE TABLE orders(id HUGEINT, qty BIGINT, cost DOUBLE)');
  await db.exec('COPY orders FROM ? (FORMAT JSON)', [lines]);
  assert.deepEqual(await db.get('SELECT count(DISTINCT id) AS n, max(id) AS last_id FROM orders'), { n: 4, last_id: max });
});

test('JSON inference samples late keys, validates sample_size and respects signed HUGEINT bounds', async t => {
  const { db, dir } = await fixture(t);
  const path = join(dir, 'orders.json');
  const min = -(1n << 127n), max = -min - 1n;
  await writeFile(path, '{"id":1}\n'.repeat(1001) + `{"id":${min}}\n{"id":${max}}`);
  for (const scan of ['read_json(?)', 'read_json_auto(?, sample_size=-1)', 'read_ndjson(?, sample_size=1003)'])
    assert.deepEqual(await db.get(`SELECT min(id) AS lo, max(id) AS hi FROM ${scan}`, [path]), { lo: min, hi: max });
  await assert.rejects(db.all('FROM read_json_auto(?, sample_size=1)', [path]), /Int64|BIGINT|range/);
  for (const n of [0, -2, 1.5])
    await assert.rejects(db.query('FROM read_json(?, sample_size=?)', [path, n]), { code: 'BINDER', message: /sample_size/ });
  for (const id of [min - 1n, max + 1n]) {
    await writeFile(path, `{"id":${id}}`);
    await assert.rejects(db.all('FROM read_json_auto(?)', [path]), /128|HUGEINT/);
  }
});

test('JSON globs and mixed file layouts widen nested integer keys by name', async t => {
  const { db, dir } = await fixture(t);
  const a = join(dir, 'a.json'), b = join(dir, 'b.json');
  const wide = 18446744073709551615n;
  const row = `{"id":${wide},"detail":{"keys":[null,${wide}]}}`;
  await writeFile(a, '{"id":1,"detail":{"keys":[1]}}');
  for (const contents of [row, '[' + row + ']']) {
    await writeFile(b, contents);
    for (const paths of [join(dir, '*.json'), [a, b]])
      assert.deepEqual(await db.all('FROM read_json_auto(?) ORDER BY id', [paths]), [
        {id: 1, detail: {keys: [1]}}, {id: wide, detail: {keys: [null, wide]}},
      ]);
  }
});

test('JSON samples keep negative zero, escaped text and wide IDs separate across reads', async t => {
  const { db } = await fixture(t);
  const a = 1n << 63n, b = a + 1n;
  // Split an escaped quote and a long integer between the schema reader's chunks.
  const prefix = '{"label":"', label = 'x'.repeat(4095 - prefix.length) + '"-0,18446744073709551615';
  const head = '{"label":' + JSON.stringify(label) + ',"id":-0,"ratio":1e-2,"underflow":-0e309}\n{"id":';
  const raw = head.padEnd(8190) + a + ',"ratio":2.5,"underflow":1e-400}\n{"id":' + b + ',"ratio":0.125}';
  const remote = store(new Map([['payments.json', Buffer.from(raw)]]));
  db.registerStore('s3://batch', remote);
  const path = 's3://batch/payments.json';
  assert.deepEqual(await db.all('SELECT id, ratio, label FROM read_json_auto(?) ORDER BY id', [path]), [
    { id: 0, ratio: 0.01, label }, { id: a, ratio: 2.5, label: null }, { id: b, ratio: 0.125, label: null },
  ]);
  const underflow = await db.all('SELECT underflow FROM read_json_auto(?) ORDER BY id', [path]);
  assert.deepEqual(underflow, [{ underflow: -0 }, { underflow: 0 }, { underflow: null }]);
  assert.deepEqual(await db.get('SELECT count(*) AS n FROM read_json_auto(?)', [path]), { n: 3 });
  assert.ok(remote.sources.every(source => source.closed));
});

test('casts and aggregates enforce integer bounds even after the sample', async t => {
  const { db, dir } = await fixture(t);
  const path = join(dir, 'ids.json');
  for (const [first, late, error] of [
    [1n, -(1n << 63n) - 1n, /Int64|BIGINT|range/],
    [1n << 63n, 1n << 127n, /128|HUGEINT/],
    [1n << 63n, -(1n << 127n) - 1n, /128|HUGEINT/],
  ]) {
    await writeFile(path, `[{"id":${first}},{"id":${late}}]`);
    for (const projection of ['count(DISTINCT id)', 'CAST(id AS VARCHAR)'])
      await assert.rejects(db.all(`SELECT ${projection} FROM read_json_auto(?, sample_size=1)`, [path]), error);
  }
});
