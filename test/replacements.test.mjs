import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DataType, open, udf } from 'duckdb-typescript';

test('a replacement evaluates checks once on the chosen rows, including omitted values', async t => {
  const db = await open();
  t.after(() => db.close());
  const seen = [];
  let reject = 0;
  db.registerFunction(udf({ name: 'permitted', args: [DataType.Int32], returns: DataType.Boolean,
    run: x => { seen.push(x); return x !== reject; } }));
  await db.exec('CREATE TABLE t (k INT PRIMARY KEY, v INT DEFAULT 40 CHECK(permitted(v))); INSERT INTO t VALUES (1,10),(2,20),(3,30)');
  reject = 10;
  seen.length = 0;
  const changed = await db.all('INSERT OR REPLACE INTO t VALUES (2,21),(2,10),(4,DEFAULT) RETURNING *');
  assert.deepEqual(changed, [{ k: 2, v: 21 }, { k: 4, v: 40 }]);
  assert.deepEqual(seen, [21, 40]);
  seen.length = 0;
  await db.exec('INSERT OR REPLACE INTO t(k) VALUES (3)');
  assert.deepEqual(seen, [30]);
  const before = await db.all('FROM t ORDER BY k');
  await assert.rejects(db.exec('INSERT OR REPLACE INTO t VALUES (5,50),(2,10)'), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM t ORDER BY k'), before);
  await db.exec('INSERT INTO t VALUES (5,50)');
});

test('replacing sparse keys preserves positions after updates, deletes, inserts, rollback and reopen', async t => {
  const folder = await mkdtemp(join(tmpdir(), 'replace-'));
  t.after(() => rm(folder, { recursive: true, force: true }));
  const path = join(folder, 'db');
  const db = await open(path, { persistence: 'incremental' });
  t.after(() => db.close());
  await db.exec(`BEGIN;
    CREATE TABLE t(tenant INT, k BIGINT, v BIGINT, note VARCHAR DEFAULT 'new', PRIMARY KEY(tenant,k));
    INSERT INTO t SELECT i%2, i, i, 'row '||i FROM range(24001) r(i);
    UPDATE t SET v=v+1 WHERE k%2=0;
    DELETE FROM t WHERE k=12;
    UPDATE t SET k=31001 WHERE k=1;
    COMMIT`);
  const put = 'INSERT OR REPLACE INTO t(tenant,k,v) VALUES (0,24000,100),(1,31001,200),(0,12,300),(0,24000,400),(0,0,500) RETURNING note';
  const expected = [{ note:'row 24000' }, { note:'row 1' }, { note:'new' }, { note:'row 0' }];
  const reader = db.connect();
  t.after(() => reader.close());
  await reader.exec('BEGIN');
  await db.exec('BEGIN');
  assert.deepEqual(await db.all(put), expected);
  await db.exec('ROLLBACK');
  assert.equal((await db.get('SELECT v FROM t WHERE k=24000')).v, 24001);
  assert.deepEqual(await db.all(put), expected);
  assert.equal((await reader.get('SELECT v FROM t WHERE k=24000')).v, 24001);
  await reader.exec('ROLLBACK');
  assert.equal((await reader.get('SELECT v FROM t WHERE k=24000')).v, 100);
  await db.exec('UPDATE t SET v=v+1 WHERE k=31001 RETURNING k');
  await db.exec("INSERT INTO t VALUES (0,32000,0,'next')");
  await db.exec("INSERT OR REPLACE INTO t BY NAME SELECT 0 AS tenant, 32000 AS k, 600 AS v");
  assert.deepEqual(await db.get('SELECT note,v FROM t WHERE k=32000'), {note:'next',v:600});
  await reader.close();
  await db.close();
  const reopened = await open(path);
  t.after(() => reopened.close());
  assert.deepEqual(await reopened.all(put), expected);
  await assert.rejects(reopened.exec('INSERT INTO t VALUES (0,12,9,DEFAULT)'), { code:'CONSTRAINT' });
  assert.deepEqual(await reopened.get('SELECT count(*) AS n, count(DISTINCT k) AS d FROM t'), { n:24002, d:24002 });
});

test('null unique keys remain independent when a replacement spans input batches', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE t(k INT UNIQUE,v INT,note VARCHAR DEFAULT 'new');
    INSERT INTO t VALUES (NULL,-1,'old'),(1,-2,'first')`);
  const write = await db.query(`INSERT OR REPLACE INTO t(k,v)
    SELECT CASE WHEN i%9000=0 THEN NULL ELSE i%9000 END, i FROM range(18000) r(i) ORDER BY i`);
  assert.equal(write.rowsChanged, 9001);
  assert.deepEqual(await db.all('FROM t WHERE k IS NULL OR k=1 ORDER BY v'), [
    { k:null, v:-1, note:'old' }, { k:null, v:0, note:'new' },
    { k:1, v:1, note:'first' }, { k:null, v:9000, note:'new' },
  ]);
  assert.equal((await db.get('SELECT count(*) AS n FROM t')).n, 9002);
});

test('indexed replacements distinguish adjacent keys and match equivalent physical representations', async t => {
  const db = await open();
  t.after(() => db.close());
  for (const [type, original, equal, distinct] of [
    ['BIGINT', '9007199254740992', '9007199254740992', '9007199254740993'],
    ['DECIMAL(30,2)', '9007199254740992.01', '9007199254740992.010', '9007199254740992.02'],
    ['INTEGER', '0', '-0', '1'],
    ['DOUBLE', '-0.0', '0.0', '0.1'],
    ['DOUBLE', "'NaN'", "'NaN'", "'Infinity'"],
    ['BOOLEAN', 'true', 'TRUE', 'false'],
    ['VARCHAR', "'__proto__'", "'__proto__'", "'constructor'"],
    ['BLOB', "'abc'", "'abc'", "'abd'"],
    ['TIMESTAMP', "'2025-01-01 01:02:03.000001'", "'2025-01-01 01:02:03.000001'", "'2025-01-01 01:02:03.000002'"],
  ]) {
    await db.exec(`CREATE OR REPLACE TABLE t (k ${type} PRIMARY KEY, v INT); INSERT INTO t VALUES (${original},1)`);
    await db.exec(`INSERT OR REPLACE INTO t VALUES (${equal},2), (${distinct},3)`);
    assert.deepEqual(await db.all('SELECT v FROM t ORDER BY v'), [{v:2}, {v:3}], type);
    assert.equal((await db.query(`INSERT OR IGNORE INTO t VALUES (${original},4),(${distinct},5)`)).rowsChanged, 0);
  }
});
