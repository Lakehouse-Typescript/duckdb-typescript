import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

async function orders(t) {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE orders (
    tenant VARCHAR, id BIGINT, sku VARCHAR UNIQUE, qty INTEGER NOT NULL CHECK (qty > 0),
    PRIMARY KEY (tenant, id)
  );
  INSERT INTO orders VALUES ('a', 1, 'tea', 10), ('b', 1, 'rice', 20)`);
  return db;
}

test('a composite target skips only matching keys, including duplicates in the batch', async t => {
  const db = await orders(t);
  const result = await db.query(`INSERT INTO orders VALUES
    ('a',1,'rice',0), ('a',2,'coffee',3), ('a',2,'cake',4), ('b',2,'jam',5)
    ON CONFLICT (ID, /* reversed */ "Tenant", id,) DO NOTHING RETURNING tenant, id, qty`);
  assert.equal(result.rowsChanged, 2);
  assert.deepEqual(result.rows, [{ tenant: 'a', id: 2, qty: 3 }, { tenant: 'b', id: 2, qty: 5 }]);
  const ignored = await db.query("INSERT INTO orders VALUES ('a',1,'rice',1) ON CONFLICT (sku) DO NOTHING RETURNING *");
  assert.equal(ignored.rowsChanged, 0);
  assert.deepEqual(ignored.rows, []);
  assert.deepEqual(ignored.columnNames(), ['tenant', 'id', 'sku', 'qty']);
});

test('conflicts outside the target and invalid new rows roll back the entire statement', async t => {
  const db = await orders(t);
  const original = await db.all('FROM orders ORDER BY tenant');
  for (const [target, bad] of [
    ['tenant,id', "('b',2,'tea',5)"], ['sku', "('b',1,'oil',5)"],
    ['tenant,id', "('b',2,'oil',NULL)"], ['sku', "('b',2,'oil',-1)"],
  ]) {
    await assert.rejects(db.query(`INSERT INTO orders VALUES ('a',2,'milk',6),${bad}
      ON CONFLICT (${target}) DO NOTHING RETURNING *`), { code: 'CONSTRAINT' });
    assert.deepEqual(await db.all('FROM orders ORDER BY tenant'), original);
  }
  await assert.rejects(db.transaction(async tx => {
    await tx.exec("INSERT INTO orders VALUES ('a',2,'milk',6) ON CONFLICT (tenant,id) DO NOTHING");
    await tx.exec("INSERT INTO orders VALUES ('a',3,'milk',7) ON CONFLICT (tenant,id) DO NOTHING");
  }), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM orders ORDER BY tenant'), original);
});

test('the target is checked before constraints on skipped rows, while nullable keys stay distinct', async t => {
  const db = await orders(t);
  assert.deepEqual(await db.all(`INSERT INTO orders VALUES
    ('a',1,'rice',NULL), ('c',3,NULL,7) ON CONFLICT (tenant,id) DO NOTHING RETURNING qty`), [{ qty: 7 }]);
  assert.deepEqual(await db.all(`INSERT INTO orders VALUES
    (NULL,NULL,'tea',NULL), ('c',4,NULL,8) ON CONFLICT (sku) DO NOTHING RETURNING qty`), [{ qty: 8 }]);
  assert.equal((await db.get('SELECT count(*) AS n FROM orders WHERE sku IS NULL')).n, 2);
});

test('quoted conflict identifiers rebind to the current schema on prepared executions', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE SCHEMA sales; CREATE TABLE sales.t ("Order""Id" BIGINT UNIQUE, qty INT)');
  const statement = await db.prepare(`INSERT INTO sales.t BY NAME SELECT ? AS qty, ? AS "order""id"
    ON CONFLICT ("ORDER""ID") DO NOTHING RETURNING qty, ? AS receipt`);
  t.after(() => statement.close());
  const id = 9007199254740993n;
  assert.deepEqual(await statement.all([4, id, 'new']), [{ qty: 4, receipt: 'new' }]);
  assert.deepEqual(await statement.all([5, id, 'repeat']), []);
  await db.exec('DROP TABLE sales.t; CREATE TABLE sales.t (qty INT UNIQUE, "Order""Id" BIGINT)');
  await assert.rejects(statement.all([6, id, 'changed']), { code: 'BINDER' });
  assert.deepEqual(await db.all('FROM sales.t'), []);
});

test('quoted keywords, omitted defaults and reads from the same table use the original schema', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE counts ("select" INT PRIMARY KEY, n INT NOT NULL DEFAULT 5);
    INSERT INTO counts VALUES (1,7)`);
  await assert.rejects(db.exec('INSERT INTO counts VALUES (1,2) ON CONFLICT (select) DO NOTHING'),
    { code: 'PARSER' });
  assert.deepEqual(await db.all(`INSERT INTO counts ("select") SELECT "select"+1 FROM counts
    ON CONFLICT ("select") DO NOTHING RETURNING counts.*`), [{ select: 2, n: 5 }]);
  assert.equal((await db.query('INSERT OR IGNORE INTO counts VALUES (2, NULL)')).rowsChanged, 0);
  assert.deepEqual(await db.all('SELECT * FROM counts ORDER BY 1'), [{ select: 1, n: 7 }, { select: 2, n: 5 }]);
});

test('malformed and unbound conflict targets fail even for an empty source', async t => {
  const db = await orders(t);
  for (const target of ['', 'id,,tenant', 'id tenant', 'id+1', 't.id', '1', 'lower(tenant)', "'sku'"])
    await assert.rejects(db.query(`INSERT INTO orders SELECT * FROM orders WHERE false
      ON CONFLICT (${target}) DO NOTHING`), { code: 'PARSER' });
  for (const target of ['tenant', 'missing', 'id,sku', 'tenant,id,sku'])
    await assert.rejects(db.query(`INSERT INTO orders SELECT * FROM orders WHERE false
      ON CONFLICT (${target}) DO NOTHING`), { code: 'BINDER' });
  await assert.rejects(db.query('INSERT OR IGNORE INTO orders SELECT * FROM orders ON CONFLICT (sku) DO NOTHING'),
    { code: 'PARSER' });
});

test('a repeated key across input batches keeps the first value and preserves other tenants', async t => {
  const db = await orders(t);
  const insert = `INSERT INTO orders SELECT 'c', i % 9000, NULL, i+1 FROM range(18000) t(i)
    ON CONFLICT (tenant, id) DO NOTHING`;
  assert.equal((await db.query(insert)).rowsChanged, 9000);
  assert.equal((await db.query(insert)).rowsChanged, 0);
  assert.deepEqual(await db.get("SELECT count(*) AS n, max(qty) AS qty FROM orders WHERE tenant='c'"),
    { n: 9000, qty: 9000 });
});

test('a duplicate in the input is resolved before conflicts with stored rows', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("CREATE TABLE t(id INT PRIMARY KEY, ref VARCHAR UNIQUE); INSERT INTO t VALUES (1,'a')");
  assert.deepEqual(await db.all("INSERT OR IGNORE INTO t VALUES (2,'a'),(2,'b') RETURNING *"), []);
  assert.deepEqual(await db.all("INSERT OR IGNORE INTO t VALUES (2,'b'),(2,'a') RETURNING *"),
    [{ id: 2, ref: 'b' }]);
});

test('successive appends, key changes and truncation see the current keys', async t => {
  const db = await orders(t);
  for (let id = 2; id <= 20; id++)
    assert.equal(await db.append('orders', [{ tenant: 'a', id, sku: 'item' + id, qty: id }]), 1);
  for (const id of [1, 2, 9, 19, 20]) {
    assert.equal((await db.query("INSERT OR IGNORE INTO orders VALUES ('a',?,NULL,1)", [id])).rowsChanged, 0);
    await assert.rejects(db.exec("INSERT INTO orders VALUES ('a',?,NULL,1)", [id]), { code: 'CONSTRAINT' });
  }
  await db.exec("UPDATE orders SET id=21, sku='new' WHERE id=2; DELETE FROM orders WHERE id=9");
  const replay = "INSERT OR IGNORE INTO orders VALUES ('a',2,'item2',1), ('a',9,'item9',1), ('a',21,'new',1)";
  assert.equal((await db.query(replay)).rowsChanged, 2);
  assert.equal((await db.query(replay)).rowsChanged, 0);
  await db.exec('TRUNCATE orders');
  assert.equal((await db.query(replay)).rowsChanged, 3);
  assert.equal((await db.get('SELECT count(*) AS n FROM orders')).n, 3);
});

test('prepared updates preserve key snapshots and enforce checks on changed rows', async t => {
  const db = await orders(t);
  const insert = await db.prepare("INSERT OR IGNORE INTO orders VALUES ('a', ?, ?, 5)");
  for (const suffix of ['', ' RETURNING *']) {
    const update = await db.prepare('UPDATE orders AS o SET qty=o.qty+? WHERE o.tenant=? AND o.id=?' + suffix);
    await db.exec('BEGIN');
    assert.equal((await update.run([4, 'a', 1])).rowsChanged, 1);
    assert.equal((await insert.run([1, 'milk'])).rowsChanged, 0);
    assert.equal((await insert.run([2, 'tea'])).rowsChanged, 0);
    assert.equal((await insert.run([2, 'milk'])).rowsChanged, 1);
    await assert.rejects(update.run([-5, 'a', 2]), { code: 'CONSTRAINT' });
    await db.exec('ROLLBACK');
    assert.deepEqual(await db.get("SELECT qty FROM orders WHERE tenant='a'"), { qty: 10 });
    assert.equal((await insert.run([2, 'milk'])).rowsChanged, 1);
    await assert.rejects(db.exec("UPDATE orders SET id=1 WHERE id=2" + suffix), { code: 'CONSTRAINT' });
    await assert.rejects(db.exec("UPDATE orders SET \"Sku\"='tea' WHERE id=2" + suffix), { code: 'CONSTRAINT' });
    await db.exec("UPDATE orders SET id=3, sku=NULL WHERE id=2" + suffix);
    assert.equal((await insert.run([2, 'milk'])).rowsChanged, 1);
    assert.equal((await insert.run([3, null])).rowsChanged, 0);
    await db.exec('DELETE FROM orders WHERE id>1');
  }
});

test('failed statements and concurrent snapshots keep their own unique keys', async t => {
  const db = await orders(t), other = db.connect();
  t.after(() => other.close());
  const replay = "INSERT OR IGNORE INTO orders VALUES ('a',2,'milk',6)";
  await assert.rejects(db.exec("INSERT INTO orders VALUES ('a',2,'milk',6), ('a',3,'jam',-1)"),
    { code: 'CONSTRAINT' });
  await db.exec('BEGIN');
  assert.equal((await db.query(replay)).rowsChanged, 1);
  assert.equal((await other.query(replay)).rowsChanged, 1);
  await db.exec("INSERT INTO orders VALUES ('a',3,'jam',7); ROLLBACK");
  assert.equal((await db.query(replay)).rowsChanged, 0);
  assert.equal((await db.query("INSERT OR IGNORE INTO orders VALUES ('a',3,'jam',7)")).rowsChanged, 1);
});
