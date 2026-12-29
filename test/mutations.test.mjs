import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

test('DEFAULT works across reordered inserts, explicit nulls and updates', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE CustomerList(userId INT PRIMARY KEY, planName VARCHAR DEFAULT 'new', amount INT DEFAULT 7);
    INSERT INTO "customerLIST" (amount, userid, planname) VALUES (DEFAULT, 1, DEFAULT), (2, 2, NULL);
    INSERT INTO customerlist VALUES (3, 'trial', DEFAULT)`);
  const find = await db.prepare('SELECT CustomerList.* FROM CUSTOMERLIST WHERE customerList.userID = ?');
  t.after(() => find.close());
  assert.deepEqual(await db.all('SHOW TABLES'), [{ name: 'CustomerList' }]);
  assert.deepEqual(await find.get([1]), { userId: 1, planName: 'new', amount: 7 });
  assert.deepEqual(await find.get([2]), { userId: 2, planName: null, amount: 2 });
  assert.deepEqual(await db.get('UPDATE CUSTOMERLIST SET planName=DEFAULT, amount=DEFAULT WHERE userId=2 RETURNING *'),
    { userId: 2, planName: 'new', amount: 7 });
  await assert.rejects(db.exec('INSERT INTO CustomerList VALUES (DEFAULT, DEFAULT, DEFAULT)'), { code: 'CONSTRAINT' });
  await db.exec('DROP TABLE customerLIST; CREATE TABLE customerList(userID INT, score INT DEFAULT 9)');
  await db.append('CustomerList', [{ userid: 1 }]);
  assert.deepEqual(await find.get([1]), { userID: 1, score: 9 });
});

test('schemas, views, metadata and registered names preserve their original spelling', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.register('myOrders', [{ orderId: 8 }]);
  await db.exec(`CREATE SCHEMA Reports;
    CREATE TABLE reports.MonthlySales AS SELECT * FROM myorders;
    CREATE VIEW CurrentReport AS SELECT ORDERID FROM "REPORTS"."monthlysales"`);
  assert.deepEqual(await db.get('FROM currentreport'), { orderId: 8 });
  assert.deepEqual(await db.all('SHOW TABLES'), [{ name: 'CurrentReport' }, { name: 'myOrders' }]);
  assert.deepEqual(await db.get("SELECT name FROM pragma_table_info('reports.monthlysales')"), { name: 'orderId' });
  assert.deepEqual(await db.get("SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema='Reports'"),
    { table_schema: 'Reports', table_name: 'MonthlySales' });
  await assert.rejects(db.exec('CREATE TABLE REPORTS.monthlySALES(a INT)'), { code: 'CATALOG' });
  await db.exec('DROP VIEW currentreport; DROP SCHEMA reports CASCADE');
});

test('UPDATE rejects duplicate and qualified targets while allowing aliases in expressions', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(id INT, amount INT, "x.y" INT); INSERT INTO t VALUES (1, 2, 3)');
  for (const [sql, code] of [
    ['UPDATE t SET amount=5, amount=6', 'BINDER'],
    ['UPDATE t AS p SET amount=5, "Amount"=6 WHERE p.id=1 RETURNING *', 'BINDER'],
    ['UPDATE t SET t.amount=5', 'PARSER'],
    ['UPDATE t AS p SET p.amount=5 RETURNING *', 'PARSER'],
  ]) await assert.rejects(db.exec(sql), { code });
  assert.deepEqual(await db.get('FROM t'), { id: 1, amount: 2, 'x.y': 3 });
  const change = await db.prepare('UPDATE t AS p SET amount=p."x.y", "x.y"=p.amount+? WHERE p.id=? RETURNING p.*');
  assert.deepEqual(await change.get([10, 1]), { id: 1, amount: 3, 'x.y': 12 });
});

test('RETURNING uses the actual affected rows and supports bound expressions', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("CREATE TABLE people(id INTEGER PRIMARY KEY, note VARCHAR DEFAULT 'hello')");
  const stmt = await db.prepare('INSERT INTO people(id) VALUES (?), (?) RETURNING people.id, upper(note) AS note, ? AS tag');
  const r = await stmt.query([1, 2, 'create']);
  assert.equal(r.rowsChanged, 2);
  assert.deepEqual(r.rows, [{ id: 1, note: 'HELLO', tag: 'create' }, { id: 2, note: 'HELLO', tag: 'create' }]);
  assert.deepEqual(await db.all("UPDATE people SET id=id+10, note='changed' WHERE id=2 RETURNING *"), [{ id: 12, note: 'changed' }]);
  assert.deepEqual(await db.all('DELETE FROM people WHERE id=1 RETURNING id+2 AS result'), [{ result: 3 }]);
  const none = await db.query('UPDATE people SET id=4 WHERE id < 0 RETURNING *');
  assert.equal(none.rowsChanged, 0);
  assert.deepEqual(none.rows, []);
  assert.deepEqual(none.columnNames(), ['id', 'note']);
  await assert.rejects(db.exec('INSERT INTO people(id) VALUES (9) RETURNING nonexistent'), { code: 'BINDER' });
  await assert.rejects(db.exec('UPDATE people SET id=NULL RETURNING *'), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM people'), [{ id: 12, note: 'changed' }]);
});

test('a volatile update is evaluated once across multiple batches', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t AS SELECT range AS i, 0::DOUBLE AS x FROM range(20000)');
  const r = await db.query('UPDATE t SET x=random() WHERE i%4000=2 RETURNING i,x');
  assert.equal(r.rowsChanged, 5);
  assert.deepEqual(r.rows, await db.all('SELECT i,x FROM t WHERE i%4000=2 ORDER BY i'));
  const removed = await db.query('DELETE FROM t WHERE i%20=3 RETURNING i');
  assert.equal(removed.rowsChanged, 1000);
  assert.equal((await db.get('SELECT count(*) AS n FROM t')).n, 19000);
});

test('RETURNING binds scalar expressions before applying the write', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(id INT PRIMARY KEY, qty INT); INSERT INTO t VALUES (1,5)');
  for (const sql of [
    'INSERT INTO t VALUES (2,7) RETURNING count(*) + 1',
    'UPDATE t SET qty=9 RETURNING sum(qty) OVER ()',
    'DELETE FROM t RETURNING (SELECT 1)',
    'INSERT INTO t VALUES (3,8) RETURNING unnest([1,2])',
    'DELETE FROM t WHERE false RETURNING count(*)',
    'INSERT INTO t VALUES (1,9) RETURNING max(qty)',
  ]) await assert.rejects(db.query(sql), { code: 'BINDER' }, sql);
  await assert.rejects(db.exec('DELETE FROM t RETURNING DISTINCT qty'), { code: 'PARSER' });
  assert.deepEqual(await db.all('FROM t'), [{ id: 1, qty: 5 }]);
  assert.deepEqual(await db.all('UPDATE t SET qty=8 RETURNING list_sum([1,qty]) AS n'), [{ n: 9 }]);
});

test('OR REPLACE checks required columns on the chosen rows', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(id INT PRIMARY KEY, qty INT NOT NULL); INSERT INTO t VALUES (1,5)');
  for (const id of [1, 2]) {
    const result = await db.query('INSERT OR REPLACE INTO t VALUES (?,8),(?,NULL) RETURNING *', [id, id]);
    assert.equal(result.rowsChanged, 1);
    assert.deepEqual(result.rows, [{ id, qty: 8 }]);
  }
  assert.deepEqual(await db.get('INSERT OR REPLACE INTO t (id) VALUES (2) RETURNING *'), { id: 2, qty: 8 });
  await assert.rejects(db.exec('INSERT OR REPLACE INTO t VALUES (2,NULL),(2,9)'), { code: 'CONSTRAINT' });
  await assert.rejects(db.exec('INSERT OR REPLACE INTO t (id) VALUES (1),(3)'), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM t ORDER BY id'), [{ id: 1, qty: 8 }, { id: 2, qty: 8 }]);
});

test('OR REPLACE preserves omitted columns and OR IGNORE only inserts new keys', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("CREATE TABLE t(i INT PRIMARY KEY, v VARCHAR DEFAULT 'def'); INSERT INTO t VALUES (1,'a'),(2,'b')");
  const added = await db.all("INSERT OR IGNORE INTO t VALUES(1,'x'),(3,'c'),(3,'d') RETURNING *");
  assert.deepEqual(added, [{ i: 3, v: 'c' }]);
  assert.equal((await db.query("INSERT INTO t VALUES(1,'x') ON CONFLICT DO NOTHING")).rowsChanged, 0);
  assert.deepEqual(await db.all('INSERT OR REPLACE INTO t(i) VALUES (1) RETURNING *'), [{ i: 1, v: 'a' }]);
  assert.deepEqual(await db.all("INSERT OR REPLACE INTO t VALUES (1,'z'),(1,'last') RETURNING *"), [{ i: 1, v: 'z' }]);
  assert.deepEqual(await db.all('FROM t ORDER BY i'), [{ i: 1, v: 'z' }, { i: 2, v: 'b' }, { i: 3, v: 'c' }]);
  await assert.rejects(db.exec('INSERT OR IGNORE INTO t(i) VALUES (NULL)'), { code: 'CONSTRAINT' });
});

test('metadata reflects the transaction snapshot and temporary objects', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("CREATE TABLE t(id INT PRIMARY KEY, v VARCHAR DEFAULT 'x'); CREATE VIEW v AS SELECT id FROM t");
  const c = db.connect();
  await db.exec('BEGIN; INSERT INTO t(id) VALUES(1),(2); CREATE TEMP TABLE work(i INT)');
  assert.deepEqual(await db.all('SELECT table_name, estimated_size, temporary, has_primary_key FROM duckdb_tables() ORDER BY table_name'),
    [{ table_name: 't', estimated_size: 2, temporary: false, has_primary_key: true },
      { table_name: 'work', estimated_size: 0, temporary: true, has_primary_key: false }]);
  assert.deepEqual(await c.all('SELECT table_name, estimated_size FROM duckdb_tables()'), [{ table_name: 't', estimated_size: 0 }]);
  assert.deepEqual(await db.all("SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_name='t' ORDER BY ordinal_position"),
    [{ column_name: 'id', data_type: 'INTEGER', is_nullable: 'NO' }, { column_name: 'v', data_type: 'VARCHAR', is_nullable: 'YES' }]);
  assert.deepEqual(await db.all("SELECT name, pk FROM pragma_table_info(?) ORDER BY cid", ['t']),
    [{ name: 'id', pk: true }, { name: 'v', pk: false }]);
  assert.deepEqual(await db.all('SELECT view_name FROM duckdb_views()'), [{ view_name: 'v' }]);
  await db.exec('ROLLBACK');
  assert.deepEqual(await db.all('SHOW TABLES'), [{ name: 't' }, { name: 'v' }]);
});

test('bulk append maps by column name, applies defaults and rolls back a bad batch', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("CREATE TABLE metrics(id BIGINT PRIMARY KEY, k VARCHAR, n INT DEFAULT 5)");
  const rows = Array.from({ length: 10000 }, (_, id) => ({ k: 'k' + id % 20, id }));
  assert.equal(await db.append('metrics', rows), rows.length);
  await assert.rejects(db.append('metrics', [{ id: 10000, k: 'new' }, { id: 1, k: 'duplicate' }]), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.get('SELECT count(*) AS c, sum(n) AS total, sum(id) AS ids FROM metrics'),
    { c: 10000, total: 50000, ids: 49995000 });
});
