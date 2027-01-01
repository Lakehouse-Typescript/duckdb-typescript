import { test } from 'node:test';
import assert from 'node:assert/strict';
import { DataType, DuckDB, DuckDBError, DuckDBInstance, open, udf } from 'duckdb-typescript';

test('COLUMNS expands over live fields and names aggregates with capture groups', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.register('orders', [{ id: 1, priceNet: 8, priceGross: 10 }, { id: 2, priceNet: 10, priceGross: 12 }]);
  const totals = await db.prepare('SELECT sum(COLUMNS(?)) AS "total\\1" FROM orders');
  t.after(() => totals.close());
  assert.deepEqual(await totals.get(['^price(.*)']), { totalNet: 18, totalGross: 22 });
  assert.deepEqual(await db.get('SELECT COLUMNS(* EXCLUDE id) FROM orders WHERE id = 2'), { priceNet: 10, priceGross: 12 });
  await assert.rejects(totals.get(['^missing(.*)']), { code: 'BINDER' });
  await assert.rejects(db.query("SELECT COLUMNS(['unknown']) FROM orders"), { code: 'BINDER' });
  await assert.rejects(db.query("SELECT COLUMNS('[') FROM orders"), { code: 'BINDER' });
});

test('percentage limits bind parameters, stream in order and round down before offset', async t => {
  const db = await open();
  t.after(() => db.close());
  const statement = await db.prepare('FROM range(?) ORDER BY range DESC LIMIT ?% OFFSET ?');
  t.after(() => statement.close());
  assert.deepEqual(await statement.all([7,50,2]), [{ range: 4 }, { range: 3 }, { range: 2 }]);
  assert.deepEqual(await statement.all([0,100,0]), []);
  await assert.rejects(statement.all([10,120,0]), { code: 'BINDER' });
  assert.deepEqual(await Array.fromAsync(db.stream('FROM range(9) LIMIT 25%')), [{ range: 0 }, { range: 1 }]);
});

test('ordered percentage limits use the current snapshot and the exact filtered cardinality', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE orders AS SELECT i AS id, (i*7)%11 AS amount FROM range(10000) t(i)');
  const stmt = await db.prepare('SELECT id AS n FROM orders ORDER BY amount DESC, id LIMIT ?% OFFSET ?');
  t.after(() => stmt.close());
  const top = n => db.all('SELECT id AS n FROM orders ORDER BY amount DESC, id LIMIT ? OFFSET 2', [n]);
  assert.deepEqual(await stmt.all([0.05, 2]), await top(5));
  await db.exec('BEGIN; DELETE FROM orders WHERE id >= 4000');
  assert.deepEqual(await stmt.all([0.05, 2]), await top(2));
  await db.exec('ROLLBACK');
  assert.deepEqual(await stmt.all([0.05, 2]), await top(5));
  assert.deepEqual(await db.all('FROM orders WHERE id<7 ORDER BY id DESC LIMIT 30%'),
    [{ id: 6, amount: 9 }, { id: 5, amount: 2 }]);
  assert.equal((await db.all('SELECT amount, count(*) FROM orders GROUP BY amount LIMIT 20%')).length, 2);
});

test('merged keys follow the live schema and leave qualified references on their original side', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE l("ID" INT, item VARCHAR); INSERT INTO l VALUES (1,'pen'),(2,'tea');
    CREATE TABLE r(id INT, qty INT); INSERT INTO r VALUES (2,5),(3,7)`);
  const stmt = await db.prepare('SELECT * FROM l FULL JOIN r USING (Id) WHERE id>=? ORDER BY iD');
  t.after(() => stmt.close());
  assert.deepEqual(await stmt.all([1]), [
    { ID: 1, item: 'pen', qty: null }, { ID: 2, item: 'tea', qty: 5 }, { ID: 3, item: null, qty: 7 },
  ]);
  assert.deepEqual(await db.get('SELECT l.id AS old, r.id AS new FROM l FULL JOIN r USING(id) WHERE id=3'),
    { old: null, new: 3 });
  await db.exec('DROP TABLE r; CREATE TABLE r("Id" INT, units INT); INSERT INTO r VALUES(4,9)');
  assert.deepEqual(await stmt.all([3]), [{ ID: 4, item: null, units: 9 }]);
  await assert.rejects(db.query('FROM l NATURAL JOIN range(2) x(k)'), { code: 'BINDER' });
  await assert.rejects(db.query('FROM l FULL JOIN r USING(l.id)'), { code: 'PARSER' });
  const mixed = " FROM (VALUES(1::INT)) a(k) FULL JOIN (VALUES('01')) b(k) USING(k)";
  await assert.rejects(db.query('SELECT k' + mixed), { code: 'BINDER' });
  assert.deepEqual(await db.all('SELECT a.k AS n,b.k AS label' + mixed), [{ n: 1, label: '01' }]);
});

test('mixed-case fields keep their spelling across registrations, SQL and aliases', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.register('sales', [{ userId: 1, TotalPaid: 10 }, { userId: 2, TotalPaid: 20 }]);
  assert.deepEqual(await db.all('SELECT userid, totalPaid FROM sales ORDER BY "USERID"'), [
    { userId: 1, TotalPaid: 10 }, { userId: 2, TotalPaid: 20 },
  ]);
  assert.deepEqual(await db.get('SELECT sum(totalpaid) AS totalPaid FROM sales'), { totalPaid: 30 });
  assert.deepEqual(await db.get("SELECT 'x' AS userId, upper(userID) AS userCode"), { userId: 'x', userCode: 'X' });
  await db.exec('CREATE TABLE orders(orderId INT PRIMARY KEY, Amount INT); INSERT INTO orders(orderid,amount) VALUES (7,3)');
  assert.deepEqual(await db.get('UPDATE orders SET amount=10 WHERE ORDERID=7 RETURNING *'), { orderId: 7, Amount: 10 });
  assert.deepEqual(await db.get('INSERT INTO orders BY NAME SELECT 5 AS AMOUNT, 8 AS orderid RETURNING *'),
    { orderId: 8, Amount: 5 });
  await assert.rejects(db.exec('CREATE TABLE dup(id INT, ID INT)'), { code: 'CATALOG' });
});

test('prepared PIVOT discovers data keys on each execution and quotes them as identifiers', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE counts(userId INT, metric VARCHAR, n INT)');
  await db.append('counts', [{ userId: 1, metric: 'a"b', n: 4 }, { userId: 2, metric: "isn't", n: 3 }]);
  const query = await db.prepare('PIVOT (FROM counts WHERE n>?) ON metric USING sum(n) GROUP BY userId ORDER BY userId');
  assert.deepEqual(await query.all([3]), [{ userId: 1, 'a"b': 4 }]);
  assert.deepEqual(await query.all([2]), [{ userId: 1, 'a"b': 4, "isn't": null }, { userId: 2, 'a"b': null, "isn't": 3 }]);
});

test('invalid settings leave the connection usable and interrupt stops a paused row stream', async t => {
  await assert.rejects(open(':memory:', { threads: 0 }), DuckDBError);
  const db = await open();
  t.after(() => db.close());
  for (const sql of ["SET memory_limit='bad'", "SET timezone='Fake/Zone'", 'SET threads=100000']) {
    await assert.rejects(db.exec(sql), DuckDBError);
    assert.deepEqual(await db.get('SELECT 42 AS v'), { v: 42 });
  }
  const iterator = db.stream('FROM range(100)');
  await iterator.next();
  db.interrupt();
  await assert.rejects(iterator.next(), { code: 'INTERRUPTED' });
  assert.deepEqual(await db.get('SELECT 42 AS v'), { v: 42 });
});

test('parameters bind in SQL order and keep SQL text separate from values', async t => {
  const db = await open();
  t.after(() => db.close());
  const input = "O'Brien'); DROP TABLE people; --";
  await db.exec('CREATE TABLE people(id INT, name VARCHAR)');
  await db.sql`INSERT INTO people VALUES (${1}, ${input})`;
  assert.deepEqual(await db.get('SELECT * FROM people WHERE name = $name', { name: input }), { id: 1, name: input });
  assert.deepEqual(await db.get('SELECT $2 AS b, $1 AS a, $2 AS c', [1, 2]), { b: 2, a: 1, c: 2 });
  assert.deepEqual(await db.get("SELECT '?' AS a, ? AS b, ? AS c -- ?\n", ['x', 3]), { a: '?', b: 'x', c: 3 });
  assert.deepEqual(await db.get('SELECT ? AS x FROM (SELECT ? AS i) t WHERE i=?', ['x', 7, 7]), { x: 'x' });
  for (const [sql, args] of [['SELECT ?', []], ['SELECT 1', [2]], ['SELECT $n', { x: 1 }],
    ['SELECT ?, $1', [1]], ['SELECT 1; SELECT ?', [2]], ['SELECT ?', [undefined]], ['SELECT ?', [2 ** 53]]])
    await assert.rejects(db.query(sql, args), { code: 'PARAMETER' });
});

test('prepared JSON extractions distinguish integer indexes from string paths', async t => {
  const db = await open();
  t.after(() => db.close());
  const query = await db.prepare('SELECT json_extract(?, ?) AS item, (?::JSON ->> ?) AS label');
  t.after(() => query.close());
  const input = '[9007199254740992,9007199254740993]';
  for (const [index, expected] of [[-1, '9007199254740993'], [-2n, '9007199254740992'], [-0, '9007199254740992'],
    ['1', null], ['/1', '9007199254740993'], ['$[1]', '9007199254740993'], [null, null]]) {
    assert.deepEqual(await query.get([input, index, input, index]), { item: expected, label: expected });
  }
  for (const path of ['1.0', '1::UBIGINT']) {
    await assert.rejects(db.get("SELECT json_extract('[1,2]', " + path + ")"), { code: 'BINDER' });
  }
});

test('bound numeric signs follow SQL literals across integers, decimals and exponents', async t => {
  const db = await open();
  t.after(() => db.close());
  assert.deepEqual(await db.get('SELECT $n AS n, $x AS x', { n: Number.MIN_SAFE_INTEGER, x: -1.25 }),
    { n: Number.MIN_SAFE_INTEGER, x: '-1.25' });
  assert.deepEqual(await db.get('SELECT 1 / ? AS z, ? AS fraction', [-0, -1e-7]), { z: Infinity, fraction: '-0.0000001' });
  await assert.rejects(db.get('SELECT ?', [-(2 ** 53)]), { code: 'PARAMETER' });
});

test('bound fractions use DOUBLE when their decimal scale exceeds 76 places', async t => {
  const db = await open();
  t.after(() => db.close());
  const query = await db.prepare('SELECT ? AS x');
  t.after(() => query.close());
  for (const value of [1e-77, -1.2e-76, Number.MIN_VALUE, -Number.MIN_VALUE, 1e-100]) {
    const result = await query.query([value]);
    assert.deepEqual(result.columnTypes(), ['DOUBLE']);
    assert.deepEqual(result.getRowsJS(), [[value]]);
  }
  const decimal = await query.query([-1.2e-75]);
  assert.deepEqual(decimal.columnTypes(), ['DECIMAL(76,76)']);
  assert.deepEqual(decimal.getRowsJS(), [['-0.' + '0'.repeat(74) + '12']]);
});

test('scripts understand quotes, nested comments, empty statements and dollar strings', async t => {
  const db = await open();
  t.after(() => db.close());
  assert.deepEqual(await db.all(";; SELECT ';'';'; /* ; /* ? */ */ SELECT $a$;?'$a$ AS v; -- ;"), [{ v: ";?'" }]);
  assert.deepEqual(await db.all(' -- empty script'), []);
  await assert.rejects(db.query("select 'unfinished"), { code: 'PARSER' });
  await assert.rejects(db.query('/* unfinished'), { code: 'PARSER' });
  await assert.rejects(db.query('create table t(x integer); insert into t values(1); select * from missing; insert into t values(2)'));
  assert.deepEqual(await db.all('FROM t'), [{ x: 1 }]);
});

test('prepared statements rebind to the current snapshot and close independently', async t => {
  const db = await DuckDBInstance.create();
  t.after(() => db.close());
  await db.exec('CREATE TABLE items(id INTEGER PRIMARY KEY, label VARCHAR)');
  const insert = await db.prepare('INSERT INTO items VALUES (?, ?)');
  t.after(() => insert.close());
  const find = await db.prepare('FROM items WHERE id = $id');
  t.after(() => find.close());
  for (let i = 0; i < 5; i++) {
    assert.equal((await insert.run([i, 'n' + i])).rowsChanged, 1);
    assert.deepEqual(await find.get({ id: i }), { id: i, label: 'n' + i });
  }
  await assert.rejects(insert.query([5]), { code: 'PARAMETER' });
  assert.equal(await find.get({ id: 8 }), undefined);
  await find.close();
  await assert.rejects(find.get({ id: 1 }), { code: 'CLOSED' });
  assert.equal((await db.get('SELECT count(*) AS n FROM items')).n, 5);
});

test('lossless row conversions, JSON, result metadata, duplicate and special names', async t => {
  const db = await open();
  t.after(() => db.close());
  const id = 9223372036854775807n, date = new Date('2026-01-01T12:34:56.789Z'), bytes = Uint8Array.of(0, 255);
  const r = await db.runAndReadAll('SELECT ? AS id, ? AS d, ? AS b, ? AS l, ? AS s, 1234.500::DECIMAL(12,3) AS amount',
    [id, date, bytes, [1, 2, null], { a: true, b: 'x' }]);
  assert.equal(r.rowCount, 1);
  assert.equal(r.columnCount, 6);
  assert.equal(r.columnTypes()[0], 'BIGINT');
  assert.deepEqual(r.columnNames(), ['id', 'd', 'b', 'l', 's', 'amount']);
  assert.deepEqual(r.getRowsJS()[0], [id, date, bytes, [1, 2, null], { a: true, b: 'x' }, '1234.500']);
  assert.deepEqual(r.getRowsJson()[0], [String(id), date.toISOString(), 'AP8=', [1, 2, null], { a: true, b: 'x' }, '1234.500']);
  assert.deepEqual(JSON.parse(JSON.stringify(r)), r.getRowObjectsJson());
  assert.deepEqual([...r], r.getRowObjectsJS());
  const special = await db.get('SELECT 1 AS a, 2 AS a, 3 AS "__proto__"');
  assert.deepEqual(special, { a: 1, 'a:1': 2, ['__proto__']: 3 });
  assert.equal(Object.getPrototypeOf(special), Object.prototype);
  assert.equal((await db.query('SELECT 1 AS n WHERE false')).columns[0].name, 'n');
});

test('duplicate aliases skip existing suffixes and preserve every projected value', async t => {
  const db = await open();
  t.after(() => db.close());
  const names = ['a', 'a:1', 'a', 'a', 'a:1', 'a:3', ...Array(200).fill('a')];
  const fields = names.map((name, i) => i + ' AS "' + name + '"');
  const result = await db.query('SELECT ' + fields.join(', '));
  assert.deepEqual(result.columnNames().slice(0, 7), ['a', 'a:1', 'a:2', 'a:3', 'a:1:1', 'a:3:1', 'a:4']);
  assert.equal(result.columnNames().at(-1), 'a:203');
  assert.deepEqual(result.getRowsJS(), [names.map((_, i) => i)]);
});

test('explicit row conversion modes', async t => {
  const db = await open(':memory:', { integers: 'bigint', dates: 'string', decimals: 'number' });
  t.after(() => db.close());
  assert.deepEqual(await db.get("SELECT 42::BIGINT AS n, 1.25 AS price, DATE '2026-01-01' AS d"),
    { n: 42n, price: 1.25, d: '2026-01-01' });
  await db.exec('create table t(i int)');
  assert.deepEqual(await db.get('insert into t values(3)'), { Count: 1n });
});

test('catalog, defaults, constraints, update, delete, truncate and schema-qualified names', async t => {
  const db = await DuckDB.open();
  t.after(() => db.close());
  await db.exec(`CREATE SCHEMA demo;
    CREATE TABLE demo.people(id INT PRIMARY KEY, email TEXT UNIQUE, flag BOOLEAN NOT NULL DEFAULT TRUE);
    INSERT INTO demo.people (id,email) VALUES (1,'a'), (2,NULL), (3,NULL)`);
  const attempt = [
    "INSERT INTO demo.people (id,email) VALUES (4,'b'),(1,'x')",
    "INSERT INTO demo.people (id,email) VALUES (NULL,'z')",
    'UPDATE demo.people SET flag = NULL WHERE id=1',
    "UPDATE demo.people SET email='a' WHERE id=2",
    'UPDATE demo.people SET id=1 WHERE id=2',
  ];
  for (const sql of attempt) await assert.rejects(db.exec(sql), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM demo.people ORDER BY id'), [
    { id: 1, email: 'a', flag: true }, { id: 2, email: null, flag: true }, { id: 3, email: null, flag: true },
  ]);
  assert.equal((await db.run('DELETE FROM demo.people WHERE id>1')).rowsChanged, 2);
  assert.equal((await db.run('UPDATE demo.people SET flag=FALSE')).rowsChanged, 1);
  assert.deepEqual(await db.get("PRAGMA table_info('demo.people')"), {
    cid: 0, name: 'id', type: 'INTEGER', notnull: true, dflt_value: null, pk: true,
  });
  assert.equal((await db.all('DESCRIBE demo.people'))[2].default.toLowerCase(), 'true');
  const cleared = await db.query('TRUNCATE demo.people');
  assert.deepEqual(cleared.rows, [{ Count: 1 }]);
  assert.equal(cleared.rowsChanged, 1);
  assert.deepEqual(await db.all('FROM demo.people'), []);
  await assert.rejects(db.exec('DROP SCHEMA demo'), { code: 'CATALOG' });
  await db.exec('DROP SCHEMA demo CASCADE');
  await assert.rejects(db.exec('FROM demo.people'));
});

test('composite keys and BY NAME inserts apply defaults', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec(`CREATE TABLE t(a INTEGER, b INTEGER, c VARCHAR DEFAULT 'test', PRIMARY KEY(a,b));
    INSERT INTO t BY NAME SELECT 2 AS b, 1 AS a;
    INSERT INTO t VALUES (1,3,'ok')`);
  await assert.rejects(db.exec("INSERT INTO t VALUES (1,2,'bad')"), { code: 'CONSTRAINT' });
  assert.deepEqual(await db.all('FROM t ORDER BY ALL'), [{ a: 1, b: 2, c: 'test' }, { a: 1, b: 3, c: 'ok' }]);
  await db.exec('CREATE TABLE d(i INT DEFAULT 4, j VARCHAR); INSERT INTO d DEFAULT VALUES');
  assert.deepEqual(await db.get('FROM d'), { i: 4, j: null });
});

test('register, append, Arrow IPC and user-defined functions', async t => {
  const db = await open();
  t.after(() => db.close());
  db.registerFunction(udf({ name: 'twice', args: [DataType.Int64], returns: DataType.Int64, run: x => x * 2 }));
  await db.register('source', [{ id: 1, s: 'a' }, { id: 2, s: 'b' }]);
  await db.register('empty_rows', [], { id: DataType.Int32 });
  assert.deepEqual(await db.all('FROM empty_rows'), []);
  await db.exec('CREATE TABLE dest AS SELECT twice(id) AS id, s FROM source');
  assert.equal(await db.append('dest', [{ id: 6, s: 'c' }, { s: 'd', id: 8 }]), 2);
  assert.equal(await db.append('dest', []), 0);
  const data = await db.toArrow('FROM dest ORDER BY id');
  await db.registerArrow('copy_of_dest', data);
  assert.deepEqual(await db.all('FROM copy_of_dest'), [{ id: 2, s: 'a' }, { id: 4, s: 'b' }, { id: 6, s: 'c' }, { id: 8, s: 'd' }]);
  assert.deepEqual(await db.get('SELECT SUM(id) AS total FROM copy_of_dest'), { total: 20 });
});

test('Arrow registration releases paused sources and preserves the current table', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.register('source', [{ id: 7 }]);
  for (const method of ['signal', 'interrupt']) {
    const started = Promise.withResolvers();
    const controller = new AbortController();
    let closed = 0;
    const chunks = {
      [Symbol.asyncIterator]: () => ({
        next() { started.resolve(); return new Promise(() => {}); },
        async return() { closed++; return { done: true }; },
      }),
    };
    const pending = db.registerArrow('source', chunks, { signal: controller.signal });
    await started.promise;
    if (method === 'signal') controller.abort();
    else db.interrupt();
    await assert.rejects(pending, { code: 'INTERRUPTED' });
    assert.equal(closed, 1);
    assert.deepEqual(await db.get('FROM source'), { id: 7 });
  }
});

test('Arrow registration closes chunk sources on completion and invalid headers', async t => {
  const db = await open();
  t.after(() => db.close());
  const data = await db.toArrow('SELECT 9007199254740993::BIGINT AS id');
  let closed = 0;
  async function* chunks(bytes) {
    try {
      for (let i = 0; i < bytes.length; i += 7) yield bytes.subarray(i, i + 7);
    } finally { closed++; }
  }
  await db.registerArrow('items', chunks(data));
  assert.equal(closed, 1);
  assert.deepEqual(await db.get('FROM items'), { id: 9007199254740993n });
  await assert.rejects(db.registerArrow('items', chunks(new Uint8Array(4))), DuckDBError);
  assert.equal(closed, 2);
  assert.deepEqual(await db.get('FROM items'), { id: 9007199254740993n });
});

test('streaming rows and batches, cancellation and shutdown', async () => {
  const db = await open(), c = db.connect();
  const values = [];
  for await (const row of c.stream('FROM range(?)', [10000000])) {
    values.push(row.range);
    if (values.length === 3) break;
  }
  assert.deepEqual(values, [0, 1, 2]);
  let total = 0;
  for await (const b of c.batches('FROM range(20000)')) total += b.numRows;
  assert.equal(total, 20000);
  const controller = new AbortController();
  const stream = c.stream('FROM range(1000)', [], { signal: controller.signal });
  assert.equal((await stream.next()).value.range, 0);
  controller.abort();
  await assert.rejects(stream.next(), { code: 'INTERRUPTED' });
  await assert.rejects(c.query('SELECT 1', [], { signal: controller.signal }), { code: 'INTERRUPTED' });
  assert.equal((await c.get('SELECT 1 AS n')).n, 1);
  const statement = await c.prepare('select 1');
  await db.close();
  await db.close();
  assert.ok(c.closed);
  assert.throws(() => db.connect(), DuckDBError);
  await assert.rejects(statement.run(), { code: 'CLOSED' });
  await assert.rejects(c.all('SELECT 1'), { code: 'CLOSED' });
});

test('DuckDB timestamp names survive Arrow registration, DESCRIBE and typeof', async t => {
  const db = await open(':memory:', { dates: 'string' });
  t.after(() => db.close());
  const types = ['TIMESTAMP_S', 'TIMESTAMP_MS', 'TIMESTAMP', 'TIMESTAMP_NS'];
  const sql = 'SELECT ' + types.map((type, i) =>
    "CAST('1969-12-31 23:59:59.999999999' AS " + type + ') AS t' + i).join(', ');
  const result = await db.query(sql);
  assert.deepEqual(result.columnTypes(), types);
  assert.deepEqual(await db.get("SELECT TIMESTAMP_NS '2001-01-01 01:02:03.123456789' AS n"),
    { n: '2001-01-01T01:02:03.123456789' });
  assert.deepEqual(result.rows, [{
    t0: '1970-01-01T00:00:00', t1: '1970-01-01T00:00:00',
    t2: '1969-12-31T23:59:59.999999', t3: '1969-12-31T23:59:59.999999999',
  }]);
  await db.registerArrow('events', await db.toArrow(sql));
  assert.deepEqual((await db.all('DESCRIBE events')).map(x => x.column_type), types);
  assert.deepEqual(await db.get('SELECT typeof(t0) a, typeof(t1) b, typeof(t2) c, typeof(t3) d FROM events'),
    { a: types[0], b: types[1], c: types[2], d: types[3] });
  assert.deepEqual((await db.query('SELECT NULL::TIMESTAMP(0), NULL::TIMESTAMP(1), NULL::TIMESTAMP(4), NULL::TIMESTAMP(8)')).columnTypes(), types);
});

test('DuckDB casts text columns through microseconds before reducing precision', async t => {
  const db = await open(':memory:', { dates: 'string' });
  t.after(() => db.close());
  const sql = `SELECT TRY_CAST(v AS TIMESTAMP_S) AS s, TRY_CAST(v AS TIMESTAMP_MS) AS ms
    FROM (VALUES (1, '1969-12-31 23:59:59.999999999'), (2, '1969-12-31 23:59:59.123456789'),
      (3, '1969-12-31 23:59:59.500000'), (4, '1970-01-01 00:00:00.500000'),
      (5, '1969-12-31 23:59:59.999500'), (6, '1970-01-01 00:00:00.000500'),
      (7, 'bad'), (8, NULL)) AS input(i, v) ORDER BY i`;
  assert.deepEqual(await db.all(sql), [
    { s: '1970-01-01T00:00:00', ms: '1970-01-01T00:00:00' },
    { s: '1969-12-31T23:59:59', ms: '1969-12-31T23:59:59.123' },
    { s: '1969-12-31T23:59:59', ms: '1969-12-31T23:59:59.500' },
    { s: '1970-01-01T00:00:01', ms: '1970-01-01T00:00:00.500' },
    { s: '1970-01-01T00:00:00', ms: '1969-12-31T23:59:59.999' },
    { s: '1970-01-01T00:00:00', ms: '1970-01-01T00:00:00.001' },
    { s: null, ms: null },
    { s: null, ms: null },
  ]);
});
