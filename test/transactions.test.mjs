import { test } from 'node:test';
import assert from 'node:assert/strict';
import { open } from 'duckdb-typescript';

test('concurrent creation of the same case-insensitive table conflicts', async t => {
  const db = await open(), c = db.connect();
  t.after(() => db.close());
  await db.exec('BEGIN; CREATE TABLE Things(id INT)');
  await c.exec('CREATE TABLE things(id INT)');
  await assert.rejects(db.exec('COMMIT'), { code: 'CONFLICT' });
  assert.deepEqual(await db.all('SHOW TABLES'), [{ name: 'things' }]);
});

test('closing from a transaction callback reports an error without waiting for itself', { timeout: 3000 }, async t => {
  const db = await open(), c = db.connect();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT)');
  for (const [connection, target] of [[db, db], [c, c], [c, db]]) {
    await assert.rejects(connection.transaction(async tx => {
      await tx.exec('INSERT INTO entries VALUES (1)');
      await target.close();
    }), { code: 'TRANSACTION' });
    assert.equal(target.closed, false);
    assert.deepEqual(await connection.all('FROM entries'), []);
  }
});

test('interrupt from another async context rolls back a managed transaction', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT)');
  const ready = Promise.withResolvers(), proceed = Promise.withResolvers();
  const task = db.transaction(async tx => {
    await tx.exec('INSERT INTO entries VALUES (1)');
    ready.resolve();
    await proceed.promise;
  });
  await ready.promise;
  db.interrupt();
  proceed.resolve();
  await assert.rejects(task, { code: 'INTERRUPTED' });
  assert.deepEqual(await db.all('FROM entries'), []);
});

test('Arrow batch consumers own their buffers, including nested values and schema', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec("CREATE TABLE t AS SELECT 7::INT AS id, [1, 2] AS items, 'abc'::BLOB AS bytes");
  const c = db.connect();
  await c.exec('BEGIN');
  for await (const batch of db.batches('FROM t')) {
    batch.checked();
    batch.column('id').data[0] = 99;
    batch.column('items').children[0].data[0] = 33;
    batch.column('bytes').data[0].fill(0);
    batch.schema.fields[0].name = 'edited';
  }
  for (const connection of [c, db]) {
    assert.deepEqual(await connection.all('FROM t'), [{ id: 7, items: [1, 2], bytes: Uint8Array.of(97, 98, 99) }]);
  }
  await c.exec('COMMIT');
});

test('repeatable reads, atomic publication and rollback of DDL and DML', async t => {
  const db = await open();
  t.after(() => db.close());
  const reader = db.connect(), writer = db.connect();
  await db.exec("CREATE TABLE t(id INT PRIMARY KEY); INSERT INTO t VALUES (1); CREATE VIEW v AS SELECT id*2 AS n FROM t");
  await reader.exec('BEGIN');
  await writer.exec('BEGIN; INSERT INTO t VALUES (2); CREATE TABLE more AS FROM v');
  assert.deepEqual(await reader.all('FROM v'), [{ n: 2 }]);
  assert.deepEqual(await writer.all('FROM more ORDER BY n'), [{ n: 2 }, { n: 4 }]);
  await writer.exec('COMMIT');
  assert.deepEqual(await reader.all('SHOW TABLES'), [{ name: 't' }, { name: 'v' }]);
  assert.deepEqual(await reader.all('FROM v'), [{ n: 2 }]);
  await reader.exec('COMMIT');
  assert.deepEqual(await reader.all('FROM v ORDER BY n'), [{ n: 2 }, { n: 4 }]);
  await db.exec('BEGIN; DROP TABLE more; DELETE FROM t; ROLLBACK');
  assert.deepEqual(await db.all('FROM more ORDER BY n'), [{ n: 2 }, { n: 4 }]);
  assert.equal((await db.get('SELECT count(*) AS n FROM t')).n, 2);
  await assert.rejects(reader.exec('COMMIT'), { code: 'TRANSACTION' });
  await assert.rejects(reader.exec('ROLLBACK'), { code: 'TRANSACTION' });
});

test('a failed constraint aborts only the transaction and closing rolls back', async t => {
  const db = await open();
  t.after(() => db.close());
  const c = db.connect();
  await db.exec('CREATE TABLE t(i INT UNIQUE)');
  await c.exec('BEGIN; INSERT INTO t VALUES (1)');
  await assert.rejects(c.exec('INSERT INTO t VALUES (1)'), { code: 'CONSTRAINT' });
  await assert.rejects(c.all('FROM t'), { code: 'TRANSACTION' });
  await c.exec('ROLLBACK');
  assert.deepEqual(await c.all('FROM t'), []);
  await c.exec('BEGIN; INSERT INTO t VALUES (2)');
  await c.close();
  assert.deepEqual(await db.all('FROM t'), []);
});

test('SQL errors abort the current transaction before publication, including prepared and streamed queries', async t => {
  const db = await open(), reader = db.connect();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(id INT PRIMARY KEY, v INT); INSERT INTO t VALUES (1,1)');
  const change = await db.prepare('UPDATE t SET v=? WHERE id=?');
  for (const fail of [
    () => db.exec("SELECT 'unclosed"),
    () => db.prepare('SELECT 1+'),
    () => db.exec('DROP TABLE missing'),
    () => db.exec('UPDATE t SET missing=5'),
    () => change.run([7]),
    () => db.toArrow('SELECT missing FROM t'),
    () => db.stream('SELECT missing FROM t').next(),
  ]) {
    await db.exec('BEGIN');
    await change.run([10, 1]);
    await assert.rejects(fail());
    await assert.rejects(db.all('FROM t'), { code: 'TRANSACTION' });
    assert.deepEqual(await reader.get('FROM t'), { id: 1, v: 1 });
    await assert.rejects(db.exec('COMMIT'), { code: 'TRANSACTION' });
    assert.equal(db.inTransaction, false);
    assert.deepEqual(await db.get('FROM t'), { id: 1, v: 1 });
  }
  await db.transaction(() => change.run([2, 1]));
  assert.deepEqual(await reader.get('FROM t'), { id: 1, v: 2 });
});

test('a caught bind failure still rolls back the callback and leaves its keys available for retry', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE ledger(id INT PRIMARY KEY)');
  const insert = await db.prepare('INSERT INTO ledger VALUES (?)');
  await assert.rejects(db.transaction(async tx => {
    await insert.run([1]);
    await assert.rejects(tx.exec('SELECT typo FROM ledger'), { code: 'BINDER' });
  }), { code: 'TRANSACTION' });
  await db.transaction(() => insert.run([1]));
  assert.deepEqual(await db.all('FROM ledger'), [{ id: 1 }]);
});

test('caught append validation errors roll back the entire import and allow retry', async t => {
  const db = await open(), reader = db.connect();
  t.after(() => db.close());
  await db.exec('CREATE TABLE ledger(id INT PRIMARY KEY, amount INT DEFAULT 5)');
  for (const rows of [[{}], [{ id: 2 }, { amount: 3 }]]) {
    await assert.rejects(db.transaction(async tx => {
      await tx.append('ledger', [{ id: 1 }]);
      await assert.rejects(db.append('ledger', rows), { code: 'PARAMETER' });
    }), { code: 'TRANSACTION' });
    assert.deepEqual(await reader.all('FROM ledger'), []);
  }
  await db.transaction(tx => tx.append('ledger', [{ id: 1 }]));
  assert.deepEqual(await reader.all('FROM ledger'), [{ id: 1, amount: 5 }]);
});

test('append validation aborts the transaction at its position in the queue', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE ledger(id INT PRIMARY KEY)');
  await Promise.all([
    db.exec('BEGIN; INSERT INTO ledger VALUES (1)'),
    assert.rejects(db.append('ledger', [{ id: 2 }, {}]), { code: 'PARAMETER' }),
    assert.rejects(db.exec('COMMIT'), { code: 'TRANSACTION' }),
  ]);
  assert.equal(db.inTransaction, false);
  assert.deepEqual(await db.all('FROM ledger'), []);
});

test('a queued COMMIT cannot publish a callback that throws', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT PRIMARY KEY)');
  let pending;
  await assert.rejects(db.transaction(async tx => {
    await tx.exec('INSERT INTO entries VALUES (1)');
    pending = Promise.allSettled([tx.prepare('SELECT 1'), tx.exec('COMMIT')]);
    throw new Error('cancel');
  }), /cancel/);
  assert.equal((await pending)[1].reason.code, 'TRANSACTION');
  assert.deepEqual(await db.all('FROM entries'), []);
});

test('writes started after a callback returns stay outside the autocommit queue', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT PRIMARY KEY)');
  let late;
  await db.transaction(async tx => {
    await tx.exec('INSERT INTO entries VALUES (1)');
    late = tx.prepare('SELECT 1').then(() => Promise.allSettled([
      tx.exec('INSERT INTO entries VALUES (2)'), tx.exec('INSERT INTO entries VALUES (3)'),
    ]));
  });
  assert.deepEqual((await late).map(x => x.reason?.code), ['CLOSED', 'CLOSED']);
  assert.deepEqual(await db.all('FROM entries'), [{ id: 1 }]);
});

test('a late scan error belongs to the transaction that opened its snapshot', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT); BEGIN');
  const batches = db.batches(`SELECT (CASE WHEN i>30000 THEN 130 ELSE 1 END)::TINYINT AS n
    FROM range(50000) t(i)`);
  assert.equal((await batches.next()).done, false);
  await db.exec('ROLLBACK; BEGIN; INSERT INTO entries VALUES (1)');
  await assert.rejects(async () => {
    for await (const batch of batches) assert.ok(batch.numRows);
  }, { code: 'EXECUTION' });
  await db.exec('COMMIT');
  assert.deepEqual(await db.all('FROM entries'), [{ id: 1 }]);
});

test('interrupting a buffered row rolls back the transaction that opened the stream', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT)');
  for (const mode of ['signal', 'interrupt']) {
    const cancel = async tx => {
      const stop = new AbortController();
      const rows = tx.stream('FROM range(10)', [], { signal: stop.signal });
      assert.equal((await rows.next()).value.range, 0);
      if (mode === 'signal') stop.abort();
      else tx.interrupt();
      await assert.rejects(rows.next(), { code: 'INTERRUPTED' });
    };
    // The queued BEGIN has to run before the scan captures its transaction.
    await Promise.all([db.exec('BEGIN; INSERT INTO entries VALUES (1)'), cancel(db)]);
    await assert.rejects(db.exec('COMMIT'), { code: 'TRANSACTION' });
    await assert.rejects(db.transaction(async tx => {
      await tx.exec('INSERT INTO entries VALUES (2)');
      await cancel(tx);
    }), { code: 'TRANSACTION' });
    assert.deepEqual(await db.all('FROM entries'), []);
  }
});

test('a stale stream interruption and a normal early return leave the next transaction usable', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE entries(id INT)');
  for (const explicit of [false, true]) {
    if (explicit) await db.exec('BEGIN');
    const rows = db.stream('FROM range(10)');
    assert.equal((await rows.next()).value.range, 0);
    if (explicit) await db.exec('ROLLBACK');
    await db.exec('BEGIN; INSERT INTO entries VALUES (1)');
    db.interrupt();
    await assert.rejects(rows.next(), { code: 'INTERRUPTED' });
    for await (const row of db.stream('FROM range(10)')) {
      assert.equal(row.range, 0);
      break;
    }
    await db.exec('COMMIT');
  }
  assert.deepEqual(await db.all('FROM entries'), [{ id: 1 }, { id: 1 }]);
});

test('concurrent commits merge independent tables and detect write conflicts', async t => {
  const db = await open();
  t.after(() => db.close());
  const a = db.connect(), b = db.connect();
  await db.exec('CREATE TABLE t(i INT); CREATE TABLE u(i INT)');
  await Promise.all([a.exec('BEGIN; INSERT INTO t VALUES (1)'), b.exec('BEGIN; INSERT INTO u VALUES (2)')]);
  await Promise.all([a.exec('COMMIT'), b.exec('COMMIT')]);
  assert.deepEqual(await db.all('FROM t UNION ALL FROM u ORDER BY i'), [{ i: 1 }, { i: 2 }]);
  await Promise.all([a.exec('BEGIN; UPDATE t SET i=4'), b.exec('BEGIN; UPDATE t SET i=5')]);
  await a.exec('COMMIT');
  await assert.rejects(b.exec('COMMIT'), { code: 'CONFLICT' });
  assert.equal(b.inTransaction, false);
  assert.deepEqual(await db.all('FROM t'), [{ i: 4 }]);
  await Promise.all(Array.from({ length: 20 }, (_, i) => (i % 2 ? a : b).exec('INSERT INTO t VALUES(?)', [i])));
  assert.deepEqual(await db.get('SELECT count(*) AS n, sum(i) AS s FROM t'), { n: 21, s: 194 });
});

test('transaction callbacks keep unrelated calls outside the transaction', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t(i INT)');
  const result = await db.transaction(async tx => {
    assert.ok(db.inTransaction && tx.inTransaction);
    await tx.exec('INSERT INTO t VALUES (2)');
    await db.exec('INSERT INTO t VALUES (3)');
    return db.all('FROM t ORDER BY i');
  });
  assert.deepEqual(result, [{ i: 2 }, { i: 3 }]);
  await assert.rejects(db.transaction(async tx => {
    await tx.exec('DELETE FROM t');
    throw new Error('cancel this');
  }), /cancel this/);
  const failed = db.transaction(async tx => {
    await tx.exec('INSERT INTO t VALUES (4)');
    await tx.exec('COMMIT');
  });
  const success = db.exec('INSERT INTO t VALUES (5)');
  await assert.rejects(failed, { code: 'TRANSACTION' });
  await success;
  assert.deepEqual(await db.all('FROM t ORDER BY i'), [{ i: 2 }, { i: 3 }, { i: 5 }]);
  assert.equal(db.inTransaction, false);
});

test('temporary tables shadow permanent data and roll back with a transaction', async t => {
  const db = await open();
  t.after(() => db.close());
  const c = db.connect();
  await db.exec('CREATE TABLE t AS SELECT 1 AS n; CREATE TEMP TABLE t AS SELECT 9 AS n');
  assert.deepEqual(await c.get('FROM t'), { n: 1 });
  assert.deepEqual(await db.get('FROM t'), { n: 9 });
  await db.exec('BEGIN; UPDATE t SET n=8; ROLLBACK');
  await db.transaction(async tx => { await tx.exec('UPDATE t SET n=7'); });
  assert.deepEqual(await db.get('FROM t'), { n: 7 });
  await db.exec('DROP TABLE t');
  assert.deepEqual(await db.get('FROM t'), { n: 1 });
});

test('a paused stream retains its original data while another connection commits', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE t AS SELECT range AS i FROM range(50000)');
  const stream = db.stream('SELECT i FROM t');
  assert.equal((await stream.next()).value.i, 0);
  const c = db.connect();
  await c.exec('TRUNCATE t');
  let count = 1;
  for await (const row of stream) assert.equal(row.i, count++);
  assert.equal(count, 50000);
  assert.deepEqual(await db.all('FROM t'), []);
});
