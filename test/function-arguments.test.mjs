import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

test('ordered DISTINCT extrema use only values determined by their arguments', async t => {
  const db = await open();
  t.after(() => db.close());
  const source = ' FROM (VALUES (1,2,1),(2,2,2)) t(x,k,pos)';
  await assert.rejects(db.query('SELECT arg_max(DISTINCT x,k ORDER BY pos)' + source), { code: 'BINDER' });
  assert.deepEqual(await db.get('SELECT min_by(DISTINCT x,k ORDER BY -x) AS winner' + source), { winner: 2 });
  assert.deepEqual(await db.get('SELECT arg_max(DISTINCT x,k ORDER BY t.x DESC) AS winner' + source), { winner: 2 });
});

test('count_if infers Boolean literals while typed values require a Boolean', async t => {
  const db = await open();
  t.after(() => db.close());
  for (const sql of [
    "SELECT count_if(s) FROM (VALUES ('false'), ('true')) t(s)",
    "SELECT countif('false'::VARCHAR)",
    'SELECT count_if(i) FROM range(2) t(i)',
  ]) await assert.rejects(db.query(sql), { code: 'BINDER' });
  for (const literal of ["'on'", "' true '"]) {
    await assert.rejects(db.query('SELECT count_if(' + literal + ')'), /to BOOLEAN/);
    assert.deepEqual(await db.get('SELECT count_if(' + literal + ') AS n FROM range(0)'), { n: null });
  }
});

test('date_diff keeps clock times separate from calendar dates', async t => {
  const db = await open();
  t.after(() => db.close());
  await assert.rejects(db.query("SELECT date_diff('minute', DATE '2024-01-01', TIME '00:00:00')"),
    { code: 'BINDER' });
  await assert.rejects(db.query("SELECT datediff('day', TIME '00:00:00', TIME '23:59:59')"),
    /TIME has no day boundaries/);
});

test('date_diff resolves a literal from a typed endpoint', async t => {
  const db = await open();
  t.after(() => db.close());
  for (const endpoints of ["'2024-01-01', '2024-01-02'", "NULL, (NULL)", "('2024-01-01'), NULL"])
    await assert.rejects(db.query("SELECT date_diff('day', " + endpoints + ")"), { code: 'BINDER' });
  assert.deepEqual(await db.get("SELECT datediff('day', DATE '2024-01-01', NULL) AS n"), { n: null });
  assert.deepEqual(await db.get(`SELECT date_diff('hour', d, ('2024-01-01 21:00:00')) AS days,
    datediff('hour', ts, '2024-01-01 21:00:00') AS stamps,
    date_diff('minute', ('04:00:00'), clock) AS minutes
    FROM (VALUES (DATE '2024-01-01', TIMESTAMP '2024-01-01', TIME '03:59:59')) t(d, ts, clock)`),
  { days: 0, stamps: 21, minutes: -1 });
});

test('date_diff requires explicit conversion of VARCHAR endpoints', async t => {
  const db = await open();
  t.after(() => db.close());
  for (const sql of [
    "SELECT date_diff('day', DATE '2024-01-01', s) FROM (VALUES ('2024-01-02')) t(s)",
    "SELECT datediff('hour', s, TIME '04:00:00') FROM (VALUES ('03:00:00')) t(s)",
    "SELECT date_diff('day', ('2024-01-01'), s) FROM (VALUES ('2024-01-02')) t(s)",
    "SELECT date_diff('day', '2024-01-01'::VARCHAR, TIMESTAMP '2024-01-02')",
    "SELECT datediff('day', DATE '2024-01-01', CAST(NULL AS VARCHAR))",
  ]) await assert.rejects(db.query(sql), { code: 'BINDER' });
  assert.deepEqual(await db.get(`SELECT date_diff('day', DATE '2024-01-01', s::DATE) AS n
    FROM (VALUES ('2024-01-02')) t(s)`), { n: 1 });
});
