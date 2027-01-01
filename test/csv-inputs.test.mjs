import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, relative } from 'node:path';
import { test } from 'node:test';
import { gzipSync } from 'node:zlib';
import { open } from 'duckdb-typescript';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'csv-scan-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const db = await open();
  t.after(() => db.close());
  async function save(name, text) {
    const file = join(dir, name);
    await writeFile(file, name.endsWith('.gz') ? gzipSync(text) : text);
    return file;
  }
  return { db, dir, save };
}

test('inference keeps padded codes separate from exact integers, including multiline quoted rows', async t => {
  const { db, save } = await fixture(t);
  const file = await save('sales.csv', 'sku|id|qty|note\n1|9007199254740992|11|"alpha\nbeta"\n"001"|9007199254740993|NA|"c|d"\n');
  const q = "FROM read_csv_auto(?, sep='|', nullstr='NA', sample_size=-1) ORDER BY id";
  const result = await db.query(q, [file]);
  assert.deepEqual(result.columnTypes(), ['VARCHAR', 'BIGINT', 'BIGINT', 'VARCHAR']);
  assert.deepEqual(result.rows, [
    { sku: '1', id: 9007199254740992n, qty: 11, note: 'alpha\nbeta' },
    { sku: '001', id: 9007199254740993n, qty: null, note: 'c|d' },
  ]);
  assert.deepEqual(await db.all("SELECT sku, id, qty FROM read_csv(?, delim='|', all_varchar=true, nullstr='NA') ORDER BY id", [file]), [
    { sku: '1', id: '9007199254740992', qty: '11' }, { sku: '001', id: '9007199254740993', qty: null },
  ]);
  const direct = await save('codes.csv', 'sku,price,qty\n001,100,2\n1,6,5\n');
  assert.deepEqual(await db.all('SELECT sku, price*qty AS subtotal, subtotal+5 AS total FROM read_csv(?) ORDER BY sku', [direct]),
    [{ sku: '001', subtotal: 200, total: 205 }, { sku: '1', subtotal: 30, total: 35 }]);
  assert.deepEqual(await db.get("SELECT count(DISTINCT sku) AS n FROM '" + direct + "'"), { n: 2 });
});

test('name unions align reordered and added fields across lists, globs, gzip and empty inputs', async t => {
  const { db, dir, save } = await fixture(t);
  const a = await save("part-1 O'Brien #%.csv", 'sku,price,qty\n001,7,4\n002,3,1\n');
  const b = await save('part-2.csv.gz', 'Price,SKU,qty,tax\n1,3,3,7\n');
  const c = await save('part-3.csv', 'tax,discount\n');
  const d = await save('part-4.csv', '');
  const query = "FROM read_csv(?, union_by_name=true, filename='origin') ORDER BY sku";
  const rows = [
    { sku: '001', price: 7, qty: 4, tax: null, discount: null, origin: a },
    { sku: '002', price: 3, qty: 1, tax: null, discount: null, origin: a },
    { sku: '3', price: 1, qty: 3, tax: 7, discount: null, origin: b },
  ];
  for (const paths of [[d,a,b,c], join(dir, 'part-*.csv*')]) {
    const result = await db.query(query, [paths]);
    assert.deepEqual(result.columnNames(), Object.keys(rows[0]));
    assert.deepEqual(result.rows, rows);
  }
  const local = relative(process.cwd(), a);
  const stmt = await db.prepare('SELECT filename, count(*) AS n FROM csv_scan(?, union_by_name=?, filename=?) GROUP BY filename ORDER BY filename');
  try {
    assert.deepEqual(await stmt.all([[b,a,b], true, true]), [{ filename: a, n: 2 }, { filename: b, n: 2 }]);
    assert.deepEqual(await stmt.all([local, false, true]), [{ filename: local, n: 2 }]);
  } finally { await stmt.close(); }
});

test('type widening uses original text, and null-only samples retain later values', async t => {
  const { db, save } = await fixture(t);
  const a = await save('a.csv', 'sku,price,note\n7,5,\n');
  const b = await save('b.csv', 'price,sku,note\n2.5,X,done\n');
  const c = await save('c.csv', 'price,sku,note\n,011,\n');
  const q = 'FROM read_csv(?, union_by_name=true) ORDER BY sku';
  assert.deepEqual(await db.all(q, [[a,b,c]]), [
    { sku: '011', price: null, note: null }, { sku: '7', price: 5, note: null }, { sku: 'X', price: 2.5, note: 'done' },
  ]);
  const late = await save('late.csv', 'id,code\n1,\n2,0045\n');
  assert.deepEqual(await db.all('FROM read_csv(?, sample_size=1) ORDER BY id', [late]), [{ id: 1, code: null }, { id: 2, code: '0045' }]);
  const empty = await save('empty.csv', 'name,value\n');
  const result = await db.query('FROM read_csv(?, filename=true)', [empty]);
  assert.deepEqual(result.columnNames(), ['name', 'value', 'filename']);
  assert.deepEqual(result.rows, []);
});

test('CSV options validate conflicts and retain the distinction between false and a column name', async t => {
  const { db, save, dir } = await fixture(t);
  const a = await save('a.csv', 'id,filename\n1,receipt\n');
  const b = await save('b.csv', 'id,extra\n2,3\n');
  assert.deepEqual(await db.get("FROM read_csv(?, filename='false')", [a]), { id: 1, filename: 'receipt', false: a });
  assert.deepEqual(await db.get('FROM read_csv(?, filename=false)', [a]), { id: 1, filename: 'receipt' });
  for (const options of ['filename=true', "filename='ID'", "filename=''", "all_varchar='maybe'", 'sample_size=0', 'sample_size=-2', 'sample_size=1.1'])
    await assert.rejects(db.all('FROM read_csv(?, ' + options + ')', [a]), { code: 'BINDER' });
  await assert.rejects(db.all('FROM read_csv(?, union_by_name=false)', [[a,b]]), /union_by_name/);
  await assert.rejects(db.all('FROM read_csv(?, union_by_name=true, filename=true)', [[b,a]]), { code: 'BINDER' });
  await assert.rejects(db.all('FROM read_csv(?, union_by_name=true)', [join(dir, 'none-*.csv')]), { code: 'IO' });
});

test('registered stores retain object paths and each file uses its own header order', async t => {
  const { db, save } = await fixture(t);
  const files = new Map([['raw/a.csv', await readFile(await save('a.csv', 'sku,qty\n003,2\n'))],
    ['raw/b %2B.csv', Buffer.from('qty,sku,cents\n4,007,9\n')]]);
  const info = path => ({ path, size: files.get(path).length, modified: 0 });
  let opens = 0, closes = 0;
  db.registerStore('s3://bucket', {
    async list() { return [...files.keys()].map(info); },
    async info(path) { return files.has(path) ? info(path) : null; },
    async open(path) {
      const data = files.get(path);
      opens++;
      return { size: data.length, async read(offset, len) { return data.subarray(offset, offset+len); }, close() { closes++; } };
    },
  });
  const sql = "SELECT sku, qty, filename FROM read_csv('s3://bucket/raw/*.csv', union_by_name=true, filename=true) ORDER BY sku";
  assert.deepEqual(await db.all(sql), [
    { sku: '003', qty: 2, filename: 's3://bucket/raw/a.csv' },
    { sku: '007', qty: 4, filename: 's3://bucket/raw/b %2B.csv' },
  ]);
  assert.ok(opens > 0);
  assert.equal(opens, closes);
});

test('header synthesis and repeated columns keep positional names and original text', async t => {
  const { db, save } = await fixture(t);
  const raw = await save('raw.csv', '001,0,00.1,+11,01e2,-001,0.125,0e2,word,3,4\n');
  const result = await db.query('FROM read_csv(?, header=false)', [raw]);
  assert.deepEqual(result.columnNames(), Array.from({ length: 11 }, (_, i) => 'column' + String(i).padStart(2, '0')));
  assert.deepEqual(result.getRowsJS(), [['001', 0, '00.1', '+11', '01e2', -1, 0.125, 0, 'word', 3, 4]]);
  const dup = await save('dup.csv', 'a,a_1,a,a_1,b,, A ,foo.bar\n1,2,3,4,5,6,7,8\n');
  const imported = await db.query('FROM read_csv(?)', [dup]);
  assert.deepEqual(imported.columnNames(), ['a', 'a_1', 'a_1_1', 'a_1_2', 'b', 'column5', 'A_2', 'foo.bar']);
  assert.deepEqual(imported.getRowsJS(), [[1,2,3,4,5,6,7,8]]);
});

test('a date and a timestamp share a timestamp field in both file orders', async t => {
  const { db, save } = await fixture(t);
  const a = await save('dates.csv', 'at_time\n2024-01-02\n');
  const b = await save('times.csv', 'at_time\n2024-01-01 12:34:56.789\n');
  for (const paths of [[a,b], [b,a]]) {
    const result = await db.query('FROM read_csv(?, union_by_name=true) ORDER BY at_time', [paths]);
    assert.deepEqual(result.columnTypes(), ['TIMESTAMP']);
    assert.deepEqual(result.rows, [{ at_time: new Date('2024-01-01T12:34:56.789Z') }, { at_time: new Date('2024-01-02Z') }]);
  }
});

test('a small sample reuses its bytes, larger samples stream and close every source', async t => {
  const { db } = await fixture(t);
  const data = Buffer.from('v,body\n' + '7,abcdefghij\n'.repeat(100000) + '008,last\n');
  const file = { path: 'data.csv', size: data.length, modified: 0 };
  const reads = [];
  let closed = 0;
  db.registerStore('s3://measured', {
    async list() { return [file]; },
    async info() { return file; },
    async open() {
      const calls = [];
      reads.push(calls);
      return { size: data.length, async read(offset, len) { calls.push(len); return data.subarray(offset, offset+len); },
        async close() { closed++; } };
    },
  });
  const path = 's3://measured/data.csv';
  assert.deepEqual(await db.all('SELECT v FROM read_csv(?, sample_size=1) LIMIT 2', [path]), [{ v: 7 }, { v: 7 }]);
  assert.equal(reads.length, 2);
  assert.ok(reads[0].reduce((a, b) => a + b, 0) <= 65536);
  assert.equal(closed, reads.length);
  assert.deepEqual(await db.get("SELECT v FROM read_csv(?, sample_size=-1) WHERE body='last'", [path]), { v: '008' });
  assert.equal(closed, reads.length);
});

test('CSV schema sampling overlaps reads, closes the group and reports errors in input order', async t => {
  const { db } = await fixture(t);
  const files = Array.from({ length: 10 }, (_, i) => ({ path: 'raw/' + i + '.csv', size: 4, modified: 0 }));
  const opened = new Set(), closed = new Set();
  db.registerStore('s3://samples', {
    async list() { return files; },
    async info(path) { return files.find(file => file.path === path); },
    async open(path) {
      opened.add(path);
      return {
        size: 4,
        async read() {
          if (path === files[1].path) throw new Error('second sample');
          await new Promise(resolve => setImmediate(resolve));
          if (path === files[0].path) throw new Error('first sample');
          return Buffer.from('a\n1\n');
        },
        async close() { closed.add(path); },
      };
    },
  });
  await assert.rejects(db.all("FROM read_csv('s3://samples/raw/*.csv')"), /first sample/);
  assert.deepEqual(opened, new Set(files.slice(0, 4).map(file => file.path)));
  assert.deepEqual(closed, opened);
});

test('CSV timestamps use microseconds across fractional precisions', async t => {
  const { db, save } = await fixture(t);
  const input = await save('ticks.csv', 't\n2024-01-01 12:34:56.789\n2024-01-01 12:34:56.123456789\n');
  const result = await db.query('SELECT typeof(t) AS unit, epoch(t) AS seconds FROM read_csv(?) ORDER BY t', [input]);
  assert.deepEqual(result.rows, [
    { unit: 'TIMESTAMP', seconds: 1704112496.123456 },
    { unit: 'TIMESTAMP', seconds: 1704112496.789 },
  ]);
});
