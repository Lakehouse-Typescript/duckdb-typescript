import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open } from 'duckdb-typescript';
import { cases, overflowCases } from '../test/cases.mjs';

const require = createRequire(import.meta.url);
const { DuckDBInstance } = require(process.env.DUCKDB_REFERENCE ?? '@duckdb/node-api');
const reference = await DuckDBInstance.create();
const connection = await reference.connect();
const db = await open(':memory:', { decimals: 'number' });

function comparable(v) {
  if (typeof v === 'bigint' && Number.isSafeInteger(Number(v))) return Number(v);
  if (Array.isArray(v)) return v.map(comparable);
  if (v && Object.getPrototypeOf(v) === Object.prototype)
    return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, comparable(x)]));
  return v;
}

const queries = cases.map(([sql]) => sql);
queries.push(
  'SELECT 42 AS tag, count(*) AS n FROM range(0) GROUP BY ALL',
  'SELECT 1 AS tag FROM range(3) GROUP BY ALL',
  'SELECT k, n, total FROM (SELECT random() AS r, i%2 AS k, count(*) AS n, sum(i) AS total FROM range(6) t(i) GROUP BY ALL) q ORDER BY k',
);
for (const size of [0, 1, 7, 2047, 2048, 2049, 8193, 50000]) {
  for (const groups of [1, 3, 29]) {
    const input = `SELECT i, i%${groups} AS k, CASE WHEN i%7=0 THEN NULL ELSE i END AS x FROM range(${size}) t(i)`;
    queries.push(
      `WITH t AS (${input}) SELECT k, count(*), count(x), sum(x), min(x), max(x) FROM t GROUP BY ALL ORDER BY k`,
      `WITH t AS (${input}) SELECT k,i,x FROM t QUALIFY row_number() OVER (PARTITION BY k ORDER BY x DESC,i)=1 ORDER BY k`,
      `WITH t AS (${input}) SELECT k, sum(x) FILTER (WHERE i%2=0) AS n FROM t GROUP BY k ORDER BY n DESC,k LIMIT 5`,
    );
  }
}

let passed = 0;
const statements = [
  "CREATE TABLE Orders (orderId INT PRIMARY KEY, city VARCHAR DEFAULT 'Oslo', amount INTEGER CHECK(amount>=0))",
  "INSERT INTO orders VALUES (1, DEFAULT, 5), (2,'Paris',8), (3,DEFAULT,NULL)",
  'INSERT INTO ORDERS BY NAME SELECT 6 AS amount, 4 AS orderid',
  'UPDATE orders SET amount = amount + 2 WHERE orderid=1 RETURNING orderid, amount',
  "INSERT OR IGNORE INTO orders VALUES (1,'Paris',30),(5,'London',7) RETURNING *",
  'FROM orders ORDER BY orderID',
  'BEGIN',
  'UPDATE orders SET city=DEFAULT WHERE orderId=2',
  'DELETE FROM orders WHERE orderid = 3 RETURNING *',
  'SELECT city, sum(amount) AS total, count(*) AS n FROM orders GROUP BY ALL ORDER BY city',
  'ROLLBACK',
  'FROM orders ORDER BY orderId',
  'BEGIN',
  'INSERT OR REPLACE INTO orders (orderId,amount) VALUES (4,12)',
  'CREATE VIEW totals AS SELECT city, sum(amount) AS total FROM orders GROUP BY ALL',
  'COMMIT',
  'FROM totals ORDER BY city',
  'SHOW TABLES',
  'BEGIN',
  'CREATE TABLE corrections(orderid INTEGER, revised INTEGER)',
  'INSERT INTO corrections VALUES (2,21),(2,22),(NULL,70)',
  'UPDATE orders SET amount=amount+1 WHERE orderid IN (SELECT orderid FROM corrections)',
  'DELETE FROM orders WHERE orderid NOT IN (SELECT orderid FROM corrections)',
  'FROM orders ORDER BY orderid',
  'UPDATE orders o SET amount=(SELECT max(revised) FROM corrections c WHERE c.orderid=o.orderid) WHERE EXISTS (SELECT 1 FROM corrections c WHERE c.orderid=o.orderid)',
  'DELETE FROM orders o WHERE NOT EXISTS (SELECT 1 FROM corrections c WHERE c.orderid=o.orderid)',
  'FROM orders ORDER BY orderid',
  'ROLLBACK',
  { constraint: "INSERT INTO orders VALUES (6,'Berlin',9), (5,'Paris',5)" },
  { constraint: "INSERT INTO orders VALUES (8,'Berlin',-1)" },
  { binder: "INSERT INTO orders VALUES (9,'Berlin',1) RETURNING count(*)" },
  { binder: 'UPDATE orders SET amount=5 RETURNING row_number() OVER ()' },
  { binder: 'DELETE FROM orders RETURNING (SELECT 1)' },
  { binder: 'DELETE FROM orders RETURNING unnest([1,2])' },
  'FROM orders ORDER BY orderID',
  'TRUNCATE orders',
  'FROM totals ORDER BY city',
  'DROP VIEW totals',
  'DROP TABLE orders',
  'CREATE TABLE items(id INT PRIMARY KEY, qty INT NOT NULL)',
  'INSERT OR REPLACE INTO items VALUES (1,4),(1,NULL) RETURNING *',
  'INSERT OR REPLACE INTO items VALUES (1,8),(1,NULL) RETURNING *',
  { constraint: 'INSERT OR REPLACE INTO items VALUES (1,NULL),(1,7)' },
  'INSERT OR REPLACE INTO items (id) VALUES (1) RETURNING *',
  'CREATE TABLE keys_seen(id INT PRIMARY KEY, ref VARCHAR UNIQUE)',
  "INSERT INTO keys_seen VALUES (1,'a')",
  "INSERT OR IGNORE INTO keys_seen VALUES (2,'a'),(2,'b') RETURNING *",
  "INSERT OR IGNORE INTO keys_seen VALUES (2,'b'),(2,'a') RETURNING *",
  'FROM keys_seen ORDER BY id',
  'CREATE TABLE assignments(id INT PRIMARY KEY, qty TINYINT DEFAULT 2.5, account BIGINT, flag HUGEINT DEFAULT true)',
  "INSERT INTO assignments (account,id) VALUES ('9007199254740993.5','0x1') RETURNING *",
  'INSERT INTO assignments BY NAME SELECT 2 AS id, 2.5::DOUBLE AS qty, false AS flag RETURNING *',
  'INSERT INTO assignments (id,qty) SELECT 3, x+y FROM (VALUES (1.1,2.4)) a(x,y) RETURNING *',
  "UPDATE assignments SET qty=-2.5, flag=qty>0, account='-0.5' WHERE id=2 RETURNING *",
  'UPDATE assignments SET qty=127.5 WHERE id=4',
  { constraint: 'INSERT INTO assignments (id) VALUES (4.5),(5.1)' },
  'FROM assignments ORDER BY id',
];
const dir = await mkdtemp(join(tmpdir(), 'duckdb-reference-'));
try {
  console.log('Reference', (await connection.runAndReadAll('SELECT version()')).getRowsJS()[0][0]);
  for (const sql of queries) {
    try {
      const expected = comparable((await connection.runAndReadAll(sql)).getRowsJS());
      const actual = comparable((await db.query(sql)).getRowsJS());
      assert.deepEqual(actual, expected);
      passed++;
    } catch (error) {
      console.error(sql, '\n', error.message.slice(0, 500));
      process.exitCode = 1;
    }
  }
  for (const sql of overflowCases) {
    await assert.rejects(connection.runAndReadAll(sql), /overflow|out of range/i, sql);
    await assert.rejects(db.query(sql), { code: 'EXECUTION', message: /overflow|HUGEINT range/i }, sql);
  }
  console.log(overflowCases.length, 'integer overflow checks matched');
  for (const sql of statements) {
    if (typeof sql === 'object') {
      const text = sql.binder ?? sql.constraint;
      await assert.rejects(connection.runAndReadAll(text), sql.binder ? /binder/i : /constraint/i);
      await assert.rejects(db.query(text), { code: sql.binder ? 'BINDER' : 'CONSTRAINT' });
      continue;
    }
    const expected = await connection.runAndReadAll(sql);
    const actual = await db.query(sql);
    assert.deepEqual(actual.columnNames(), expected.columnNames(), sql);
    assert.deepEqual(comparable(actual.getRowsJS()), comparable(expected.getRowsJS()), sql);
  }
  console.log(statements.length, 'catalog, write, constraint and transaction checks matched');
  const nativePath = join(dir, 'native.parquet'), typescriptPath = join(dir, 'typescript.parquet');
  const input = `SELECT i AS id, 'city ' || (i%4)::VARCHAR AS city,
    CASE WHEN i%3=0 THEN NULL ELSE i::DOUBLE / 2 END AS price,
    DATE '2026-01-01' AS day, [i,i+1] AS pair FROM range(4097) t(i)`;
  const expected = comparable((await connection.runAndReadAll(input + ' ORDER BY id')).getRowsJS());
  const quote = path => "'" + path.replaceAll("'", "''") + "'";
  const early = join(dir, 'orders-1.csv'), late = join(dir, 'orders-2.csv');
  await writeFile(early, 'id,sku,price,qty\n9007199254740992,001,100,2\n9007199254740993,1,15,2\n');
  await writeFile(late, 'price,SKU,id,qty,tax\n7,003,9007199254740994,3,4\n');
  const batches = `read_csv([${quote(early)}, ${quote(late)}], header=true, union_by_name=true, filename='origin')`;
  const csvQueries = [
    `SELECT * FROM ${batches} ORDER BY id`,
    `SELECT sku, price * qty AS subtotal, subtotal + coalesce(tax,0) AS total FROM ${batches} ORDER BY id`,
    `SELECT origin, count(*) AS n, sum(price * qty) AS cents FROM ${batches} GROUP BY origin ORDER BY origin`,
    `FROM read_csv(${quote(early)}, header=true, all_varchar=true, filename=true) ORDER BY id`,
    `FROM read_csv(${quote(early)}, header=false, all_varchar=true) ORDER BY column0`,
  ];
  for (const sql of csvQueries) {
    const native = await connection.runAndReadAll(sql);
    const actual = await db.query(sql);
    assert.deepEqual(actual.columnNames(), native.columnNames(), sql);
    assert.deepEqual(comparable(actual.getRowsJS()), comparable(native.getRowsJS()), sql);
  }
  console.log(csvQueries.length, 'CSV scans matched identifiers, source files and calculated columns');
  for (const sql of ['SELECT random() AS n, n + 1 AS next_n', 'SELECT random() AS n WHERE n > 0.5',
    'SELECT random() AS n FROM range(3) ORDER BY n+1']) {
    await assert.rejects(connection.runAndReadAll(sql), /side effects/i);
    await assert.rejects(db.query(sql), { code: 'BINDER', message: /side effects/ });
  }
  console.log('3 volatile alias checks matched');
  const json = join(dir, 'payouts.jsonl');
  await writeFile(json, [
    '{"id":9223372036854775808,"qty":3}', '{"id":9223372036854775809,"qty":4}',
    '{"id":18446744073709551615,"qty":2}', '{"id":9223372036854775808,"qty":1}',
  ].join('\n'));
  const jsonQueries = [
    `SELECT id, sum(qty) AS total FROM read_json_auto(${quote(json)}) GROUP BY id ORDER BY id`,
    `SELECT id, qty FROM read_ndjson_auto(${quote(json)}, sample_size=-1)
       JOIN (SELECT 9223372036854775809::HUGEINT AS id) k USING (id)`,
  ];
  for (const sql of jsonQueries) {
    const native = await connection.runAndReadAll(sql);
    const actual = await db.query(sql);
    assert.deepEqual(actual.columnNames(), native.columnNames(), sql);
    assert.deepEqual(comparable(actual.getRowsJS()), comparable(native.getRowsJS()), sql);
  }
  console.log(jsonQueries.length, 'wide JSON key queries matched');
  await connection.run(`COPY (${input}) TO ${quote(nativePath)} (FORMAT PARQUET, COMPRESSION SNAPPY)`);
  const fromNative = await db.query('FROM read_parquet(?) ORDER BY id', [nativePath]);
  assert.deepEqual(comparable(fromNative.getRowsJS()), expected);
  await db.exec(`COPY (${input}) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)`, [typescriptPath]);
  const fromTypeScript = await connection.runAndReadAll(`FROM read_parquet(${quote(typescriptPath)}) ORDER BY id`);
  assert.deepEqual(comparable(fromTypeScript.getRowsJS()), expected);
  console.log('Parquet round trip succeeded in both directions for', expected.length, 'rows');

  const files = [0, 1, 2].map(i => quote(join(dir, 'orders-' + i + '.parquet')));
  const exports = [
    "SELECT 1::INTEGER AS id, 'Oslo' AS city, {a: 1, b: 22} AS info, [{value: 1}] AS items",
    "SELECT 'Berlin' AS City, 9007199254740993::BIGINT AS ID, 5::INTEGER AS amount, {B: 33, c: 4} AS info, [{value: 9007199254740993::BIGINT, qty: 3}, NULL] AS items",
    "SELECT 9::INTEGER AS amount, 9007199254740994::BIGINT AS id",
  ];
  for (const [i, sql] of exports.entries()) await connection.run(`COPY (${sql}) TO ${files[i]} (FORMAT PARQUET)`);
  const glob = quote(join(dir, 'orders-*.parquet'));
  const scans = [
    `FROM read_parquet(${glob}, union_by_name=true, filename=true) ORDER BY id`,
    `FROM parquet_scan([${files.toReversed()}], union_by_name=true, filename='source_file') ORDER BY id`,
    `SELECT id, amount FROM read_parquet(${glob}, union_by_name=true) WHERE city IS NULL ORDER BY id`,
    `SELECT filename, count(*) AS n FROM read_parquet([${files},${files[1]}], union_by_name=true, filename=true) GROUP BY filename ORDER BY filename`,
  ];
  for (const sql of scans) {
    const native = await connection.runAndReadAll(sql);
    const actual = await db.query(sql);
    assert.deepEqual(actual.columnNames(), native.columnNames(), sql);
    assert.deepEqual(comparable(actual.getRowsJS()), comparable(native.getRowsJS()), sql);
  }
  console.log(scans.length, 'evolving Parquet scans matched column names, paths and values');

  const database = join(dir, 'native.duckdb');
  const native = await DuckDBInstance.create(database);
  native.closeSync();
  const original = await readFile(database);
  await assert.rejects(open(database), { code: 'IO' });
  assert.deepEqual(await readFile(database), original);
  console.log('Existing DuckDB file preserved');
} finally {
  await db.close();
  connection.closeSync();
  reference.closeSync();
  await rm(dir, { recursive: true, force: true });
}
console.log(`${passed}/${queries.length} matching query results`);
