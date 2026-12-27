import { test } from 'node:test';
import { spawnSync } from 'node:child_process';
import assert from 'node:assert/strict';
import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { open } from 'duckdb-typescript';

async function directory(t) {
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-ts-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}
const rows = [{ id: 1, note: 'comma, and "quotes"' }, { id: 2, note: 'two\nlines' }, { id: 3, note: '🦆' }];

test('widened integer sums and bound HUGEINT values survive a reopen', async t => {
  const path = join(await directory(t), 'wide.dtsdb');
  const db = await open(path);
  const max = (1n << 127n) - 1n, min = -(1n << 127n);
  try {
    await db.exec('CREATE TABLE t AS SELECT sum(i) AS n FROM (VALUES(9223372036854775807::BIGINT),(1)) r(i)');
    await db.exec('INSERT INTO t VALUES (?), (?)', [min, max]);
    await assert.rejects(db.query('SELECT ?', [max + 1n]), { code: 'PARAMETER' });
  } finally { await db.close(); }
  const saved = await open(path, { decimals: 'number' });
  t.after(() => saved.close());
  const result = await saved.query('FROM t ORDER BY n');
  assert.deepEqual(result.columnTypes(), ['HUGEINT']);
  assert.deepEqual(result.rows, [{ n: min }, { n: 1n << 63n }, { n: max }]);
});

test('macros and scalar CHECK constraints persist and schema changes roll back', async t => {
  const path = join(await directory(t), 'macros.dtsdb');
  const db = await open(path);
  try {
    await db.exec(`CREATE MACRO positive(n) AS n > 0;
      CREATE MACRO twice(x) AS x*2;
      CREATE MACRO nested(x) AS positive(twice(x));
      CREATE TABLE scores(id INT, score INT CONSTRAINT nonnegative CHECK(positive(score)), CHECK(id<100));
      INSERT INTO scores VALUES (1,2),(2,NULL)`);
    await assert.rejects(db.exec('CREATE MACRO loop(n) AS loop(n)'), { code: 'BINDER' });
    await assert.rejects(db.exec('INSERT INTO scores VALUES(3,4),(4,-1)'), { code: 'CONSTRAINT' });
    await assert.rejects(db.exec('UPDATE scores SET id=105 RETURNING *'), { code: 'CONSTRAINT' });
    await db.exec('BEGIN; DROP MACRO twice; ROLLBACK');
    assert.deepEqual(await db.get('SELECT nested(-2) AS n, twice(4) AS t'), { n: false, t: 8 });
  } finally { await db.close(); }
  const reopened = await open(path);
  try {
    assert.deepEqual(await reopened.all('SELECT id, twice(score) AS n FROM scores ORDER BY id'), [{ id: 1, n: 4 }, { id: 2, n: null }]);
    await assert.rejects(reopened.exec('INSERT INTO scores VALUES (9,-2)'), { code: 'CONSTRAINT' });
    await reopened.exec('CREATE OR REPLACE MACRO twice(x) AS x+x; DROP MACRO IF EXISTS nested');
  } finally { await reopened.close(); }
});

test('a new writer recovers the last commit after abrupt process exit', async t => {
  const path = join(await directory(t), 'recover.dtsdb');
  const child = spawnSync(process.execPath, ['--input-type=module', '-e', `
    import { open } from 'duckdb-typescript';
    const db = await open(process.argv[1]);
    await db.exec("CREATE TABLE t(i INTEGER DEFAULT (3.5::INTEGER)); INSERT INTO t VALUES(1)");
    await db.exec('BEGIN; INSERT INTO t VALUES(2)');
    process.exit(0);
  `, path], { encoding: 'utf8', timeout: 30000 });
  assert.equal(child.status, 0, child.stderr);
  const db = await open(path);
  try {
    assert.deepEqual(await db.all('FROM t'), [{ i: 1 }]);
    await db.exec('INSERT INTO t DEFAULT VALUES');
    assert.deepEqual(await db.all('FROM t ORDER BY i'), [{ i: 1 }, { i: 4 }]);
  } finally { await db.close(); }
  assert.deepEqual(await readdir(join(path, '..')), ['recover.dtsdb']);
});

for (const type of ['csv', 'json', 'parquet', 'arrow']) {
  test(`COPY, direct scans, table functions and COPY FROM using ${type}`, async t => {
    const dir = await directory(t), path = join(dir, "O'Brien file." + type);
    const db = await open();
    t.after(() => db.close());
    await db.register('items', rows);
    const options = type === 'csv' ? ', HEADER TRUE' : '';
    const n = await db.query(`COPY (SELECT * FROM items ORDER BY id) TO ? (FORMAT ${type}${options})`, [path]);
    assert.equal(n.rowsChanged, rows.length);
    assert.deepEqual(await db.all(`SELECT * FROM read_${type}($path) ORDER BY id`, { path }), rows);
    assert.deepEqual(await db.all(`FROM '${path.replaceAll("'", "''")}' ORDER BY id`), rows);
    await db.exec('CREATE TABLE also(id INTEGER, note TEXT)');
    await db.exec(`COPY also FROM ? (FORMAT ${type}${options})`, [path]);
    assert.deepEqual(await db.all('FROM also ORDER BY id'), rows);
    await db.exec('COPY (SELECT 8 AS id) TO ?', [path]);
    assert.deepEqual(await db.all(`FROM read_${type}(?)`, [path]), [{ id: 8 }]);
    assert.deepEqual(await readdir(dir), ["O'Brien file." + type]);
  });
}

test('CSV options, JSON arrays, lists of paths, wildcards and file joins', async t => {
  const dir = await directory(t);
  const a = join(dir, 'a.csv'), b = join(dir, 'b.csv'), labels = join(dir, 'labels.json');
  await writeFile(a, 'id|n\n1|4\n2|NA\n');
  await writeFile(b, 'id|n\n3|6\n');
  await writeFile(labels, '[{"id":1,"name":"A"},{"id":3,"name":"C"}]');
  const db = await open();
  t.after(() => db.close());
  assert.deepEqual(await db.all("FROM read_csv_auto(?, delim='|', nullstr='NA') ORDER BY id", [[a,b]]),
    [{ id: 1, n: 4 }, { id: 2, n: null }, { id: 3, n: 6 }]);
  const result = await db.all(`SELECT x.id, labels.name, x.n FROM read_csv(?, sep='|', nullstr='NA') x
    JOIN read_json_auto(?) labels USING(id) ORDER BY x.id`, [join(dir, '*.csv'), labels]);
  assert.deepEqual(result, [{ id: 1, name: 'A', n: 4 }, { id: 3, name: 'C', n: 6 }]);
  await assert.rejects(db.query('FROM read_csv(?, fake=true)', [a]), { code: 'UNSUPPORTED' });
});

test('COPY output is atomic on failure and file access can be disabled', async t => {
  const dir = await directory(t), path = join(dir, 'safe.csv');
  await writeFile(path, 'id\n42\n');
  const db = await open();
  t.after(() => db.close());
  await assert.rejects(db.exec("COPY (SELECT CAST('x' AS INT)) TO ?", [path]));
  assert.equal(await readFile(path, 'utf8'), 'id\n42\n');
  const local = await open(':memory:', { externalAccess: false });
  t.after(() => local.close());
  await assert.rejects(local.query(`FROM '${path}'`), { code: 'READ_ONLY' });
  await assert.rejects(local.exec('COPY (SELECT 1) TO ?', [path]), { code: 'READ_ONLY' });
  await assert.rejects(local.query('FROM read_csv(?)', [path]), { code: 'READ_ONLY' });
  assert.equal((await local.get('SELECT sum(range) AS n FROM range(4)')).n, 6);
  assert.deepEqual(await readdir(dir), ['safe.csv']);
});

test('file database preserves tables, defaults, views, constraints and exact data', async t => {
  const path = join(await directory(t), 'state.dtsdb');
  {
    const db = await open(path);
    await db.exec(`CREATE SCHEMA analytics;
      CREATE TABLE analytics.orders(id BIGINT PRIMARY KEY, price DECIMAL(18,2) DEFAULT 3.50, d DATE, b BLOB);
      CREATE VIEW v AS SELECT id, price FROM analytics.orders;
      CREATE TABLE empty_table AS SELECT 1 AS n WHERE false;
      CREATE TEMP TABLE scratch(i INTEGER)`);
    await db.exec("INSERT INTO analytics.orders VALUES (?,12.34,DATE '2024-12-01',?)", [9007199254740993n, Uint8Array.of(0, 1, 2)]);
    await db.exec('BEGIN; DELETE FROM analytics.orders; ROLLBACK');
    await assert.rejects(open(path), { code: 'IO' });
    await assert.rejects(db.exec("COPY (SELECT 1) TO ? (FORMAT CSV)", [path]), { code: 'IO' });
    await db.close();
  }
  {
    const db = await open(path);
    assert.deepEqual(await db.all('SHOW TABLES'), [{ name: 'empty_table' }, { name: 'v' }]);
    assert.deepEqual(await db.all('FROM analytics.orders'), [
      { id: 9007199254740993n, price: '12.34', d: new Date('2024-12-01Z'), b: Uint8Array.of(0, 1, 2) },
    ]);
    assert.deepEqual(await db.all('FROM empty_table'), []);
    await db.exec('INSERT INTO analytics.orders(id) VALUES(2)');
    await assert.rejects(db.exec('INSERT INTO analytics.orders(id) VALUES(2)'), { code: 'CONSTRAINT' });
    assert.deepEqual(await db.all('FROM v ORDER BY id'), [{ id: 2, price: '3.50' }, { id: 9007199254740993n, price: '12.34' }]);
    await db.close();
  }
  const db = await open(path, { readOnly: true });
  t.after(() => db.close());
  await assert.rejects(db.exec('DELETE FROM analytics.orders'), { code: 'READ_ONLY' });
  assert.equal((await db.get('SELECT count(*) AS n FROM v')).n, 2);
  await db.exec('CREATE TEMP TABLE local_data AS SELECT 3 AS n');
  assert.deepEqual(await db.get('FROM local_data'), { n: 3 });
});

test('rejects corrupt, foreign and missing read-only files and releases locks', async t => {
  const dir = await directory(t), path = join(dir, 'foreign.duckdb');
  await assert.rejects(open(path, { readOnly: true }), { code: 'IO' });
  const foreign = Buffer.from('original file contents');
  await writeFile(path, foreign);
  await assert.rejects(open(path), { code: 'IO' });
  assert.deepEqual(await readFile(path), foreign);
  assert.deepEqual(await readdir(dir), ['foreign.duckdb']);
  const saved = join(dir, 'saved.dtsdb');
  const db = await open(saved);
  await db.exec('CREATE TABLE t(i INT)');
  await db.close();
  const bytes = await readFile(saved);
  bytes[11] ^= 4;
  await writeFile(saved, bytes);
  await assert.rejects(open(saved), /checksum/);
  assert.deepEqual(await readFile(saved), bytes);
});
