import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

const columns = [
  { name: 'id', type: 'int64', nullable: false },
  { name: 'city', type: 'varchar', nullable: true },
  { name: 'value', type: 'decimal(24,2)', nullable: true },
];
const items = [
  { id: 9007199254740993n, city: 'Oslo', value: '12345678901234567890.50' },
  { id: 2n, city: null, value: '10.00' },
  { id: 3n, city: 'Oslo', value: null },
];

function snapshot(rows = items) {
  return {
    snapshotId: 7, columns, calls: [], closed: 0, read: 0,
    async *scan(options) {
      this.calls.push(options);
      try {
        // Ignore hints to check that SQL still enforces filtering and stops a long scan.
        for (const row of rows) {
          this.read++;
          yield Object.fromEntries(options.columns.map(key => [key, row[key]]));
        }
      } finally { this.closed++; }
    },
  };
}

test('snapshot metadata stays lazy and projection, equality, limit and count reach the reader', async t => {
  const db = await open(':memory:', { integers: 'bigint' });
  t.after(() => db.close());
  const source = snapshot();
  await db.registerDuckLake('Sales', source);
  assert.deepEqual((await db.all('DESCRIBE sales')).map(c => [c.column_name, c.column_type, c.null]),
    [['id', 'BIGINT', 'NO'], ['city', 'VARCHAR', 'YES'], ['value', 'DECIMAL(24,2)', 'YES']]);
  assert.deepEqual(await db.all('SELECT table_name, temporary, estimated_size FROM duckdb_tables()'),
    [{ table_name: 'Sales', temporary: true, estimated_size: null }]);
  assert.deepEqual(await db.all('SELECT * FROM Sales LIMIT 0'), []);
  assert.equal(source.calls.length, 0);
  assert.deepEqual(await db.all('SELECT id FROM sales LIMIT 1'), [{ id: items[0].id }]);
  assert.equal(source.read, 1);
  assert.equal(source.closed, 1);
  assert.equal(source.calls[0].limit, 1);
  assert.deepEqual(source.calls[0].columns, ['id']);
  assert.deepEqual(await db.all('SELECT id FROM sales WHERE city IS NULL LIMIT 1'), [{ id: 2n }]);
  assert.deepEqual(source.calls.at(-1).where, { city: null });
  assert.equal(source.calls.at(-1).limit, undefined);
  assert.deepEqual(await db.all('SELECT value FROM sales WHERE 9007199254740993 = id'), [{ value: items[0].value }]);
  assert.deepEqual(source.calls.at(-1).where, { id: items[0].id });
  assert.deepEqual(await db.all("SELECT id FROM sales WHERE city='Oslo' AND id > 2 ORDER BY id"),
    [{ id: 3n }, { id: items[0].id }]);
  assert.deepEqual(source.calls.at(-1).where, { city: 'Oslo' });
  assert.equal(Number((await db.get('SELECT count(*) AS n FROM sales')).n), 3);
  assert.deepEqual(source.calls.at(-1).columns, []);
});

test('typed snapshots join with nested values, signed timestamps and an empty scan', async t => {
  const db = await open(':memory:', { dates: 'string', integers: 'bigint' });
  t.after(() => db.close());
  const fields = [
    { name: 'id', type: 'BIGINT NOT NULL' },
    { name: 'stamp', type: 'TIMESTAMP(9) WITH LOCAL TIME ZONE' },
    { name: 'details', type: { type: 'ROW NOT NULL', fields: [
      { name: 'tags', type: { type: 'ARRAY', element: 'STRING' } },
      { name: 'counts', type: { type: 'MAP', key: 'STRING NOT NULL', value: 'BIGINT' } },
    ] } },
  ];
  const details = { tags: ['sent', null], counts: new Map([['a', items[0].id]]) };
  const source = { ...snapshot([{ id: items[0].id, stamp: -123456789n, details }]), schema: { fields } };
  await db.registerPaimon('events', source);
  await db.registerDuckLake('orders', snapshot());
  const sql = 'SELECT city, stamp, details FROM orders JOIN events USING(id)';
  assert.deepEqual(await db.all(sql), [{ city: 'Oslo', stamp: '1969-12-31T23:59:59.876543211Z', details }]);
  await db.registerPaimon('events', { ...snapshot([]), schema: { fields } });
  const result = await db.query(sql);
  assert.deepEqual(result.rows, []);
  assert.deepEqual(result.columns.map(c => c.type),
    ['VARCHAR', 'TIMESTAMP WITH TIME ZONE', 'STRUCT(tags VARCHAR[], counts MAP(VARCHAR, BIGINT))']);
});

test('snapshot registration shadows local tables, participates in rollback and keeps the caller in charge', async t => {
  const db = await open();
  t.after(() => db.close());
  await db.exec('CREATE TABLE orders AS SELECT 8 AS id');
  const source = snapshot();
  await db.registerDuckLake('orders', source);
  for (const sql of ['UPDATE orders SET city=NULL', 'DELETE FROM orders', 'TRUNCATE orders',
    "INSERT INTO orders VALUES (1, 'test', NULL)"]) {
    await assert.rejects(db.exec(sql), { code: 'READ_ONLY' });
  }
  assert.equal(source.calls.length, 0);
  assert.deepEqual(await db.connect().all('FROM orders'), [{ id: 8 }]);
  await assert.rejects(db.transaction(async tx => {
    await db.registerDuckLake('orders', snapshot([]));
    assert.deepEqual(await tx.all('FROM orders'), []);
    throw new Error('rollback');
  }), /rollback/);
  assert.deepEqual(await db.all('SELECT id FROM orders LIMIT 1'), [{ id: items[0].id }]);
  await db.exec('DROP TABLE orders');
  assert.deepEqual(await db.all('FROM orders'), [{ id: 8 }]);
  assert.equal(source.closed, 1);
});

test('filters stay in SQL when source text has stricter validation or integer literals exceed the column range', async t => {
  const db = await open();
  t.after(() => db.close());
  const source = snapshot([{ u: '00000000-0000-0000-0000-000000000000', j: '{}', i: 7 }]);
  source.columns = [{ name: 'u', type: 'uuid' }, { name: 'j', type: 'json' }, { name: 'i', type: 'uint8' }];
  await db.registerDuckLake('values_table', source);
  for (const where of ["u = 'bad'", "j = 'bad'", 'i = 257', 'i = -1', 'i = 7 OR i = 8']) {
    const count = source.calls.length;
    const rows = await db.all('FROM values_table WHERE ' + where);
    assert.equal(rows.length, where.includes('OR') ? 1 : 0);
    for (const call of source.calls.slice(count)) { assert.equal(call.where, undefined); }
  }
  const limited = { ...snapshot([{ letter: 'a' }]), schema: { fields: [{ name: 'letter', type: 'CHAR(1)' }] } };
  await db.registerPaimon('letters', limited);
  assert.deepEqual(await db.all("FROM letters WHERE letter='too long'"), []);
  assert.equal(limited.calls[0].where, undefined);
});

test('cancelling a pending scan notifies the source, releases it and leaves the connection ready', async t => {
  const db = await open();
  t.after(() => db.close());
  const ready = Promise.withResolvers(), abort = new AbortController();
  const source = { ...snapshot(), async *scan({ signal }) {
    try {
      const stopped = new Promise((_, reject) => {
        signal.addEventListener('abort', () => reject(signal.reason), { once: true });
      });
      ready.resolve();
      yield await stopped;
    } finally { this.closed++; }
  } };
  await db.registerDuckLake('pending', source);
  const result = db.query('FROM pending', [], { signal: abort.signal });
  await ready.promise;
  abort.abort();
  await assert.rejects(result, { code: 'INTERRUPTED' });
  assert.equal(source.closed, 1);
  assert.deepEqual(await db.get('SELECT 42 AS n'), { n: 42 });
});

test('invalid schemas fail during registration and keep the previous handle', async t => {
  const db = await open();
  t.after(() => db.close());
  const source = snapshot();
  await db.registerDuckLake('valid', source);
  const repeated = [columns[0], { ...columns[0], name: 'ID' }];
  await assert.rejects(db.registerDuckLake('valid', { ...source, columns: repeated }), { code: 'CATALOG' });
  await assert.rejects(db.registerPaimon('valid', { ...source,
    schema: { fields: [{ name: 'id', type: 'OTHER' }] } }), { code: 'UNSUPPORTED' });
  assert.equal(source.calls.length, 0);
  assert.deepEqual(await db.all('SELECT id FROM valid LIMIT 1'), [{ id: items[0].id }]);
});
