import assert from 'node:assert/strict';
import { test } from 'node:test';
import { open } from 'duckdb-typescript';

const cases = [
  [
    "PIVOT (VALUES ('A',NULL,1),('A','NULL',2),('A','null',4)) s(id,k,v) ON k IN (NULL, 'NULL', 'null') USING sum(v)",
    ['id', 'NULL', 'NULL_1', 'null_2'], [['A', 1, 2, 4]],
  ],
  [
    `PIVOT (VALUES ('A',-2,1),('A',3,2),('B',NULL,4)) s(id,k,v)
     ON k IN (-2 AS "Past, Year", +3 AS Now, NULL AS Missing)
     USING sum(v) AS Paid, count(*) GROUP BY id ORDER BY id`,
    ['id', 'Past, Year_Paid', 'Past, Year_count_star()', 'Now_Paid', 'Now_count_star()', 'Missing_Paid', 'Missing_count_star()'],
    [['A', 1, 1, 2, 1, null, 0], ['B', null, 0, null, 0, 4, 1]],
  ],
  [
    "PIVOT (VALUES ('A',2.00,1),('A',-0.50,2)) s(id,k,v) ON k IN (2, 2.00, -0.50, '2.00') USING sum(v)",
    ['id', '2', '2.00', '-0.50', '2.00_1'], [['A', null, 1, 2, 1]],
  ],
  [
    "PIVOT (VALUES ('-2.50',1),('1000',2),('100.0',4),('1e-07',8)) s(k,v) ON k IN ((-2.50), 1_000, 1e2, 1e-7) USING sum(v)",
    ['-2.50', '1000', '100.0', '1e-07'], [[1, 2, 4, 8]],
  ],
  [
    `PIVOT (VALUES (1e-7::DOUBLE,4),(1e-5::DOUBLE,5),(1e16::DOUBLE,6),(1e2::DOUBLE,7),(NULL,99)) s(k,v)
     ON k IN (1e-7, 1e-5, 1e16, 1e2, NULL) USING sum(v)`,
    ['1e-07', '1e-05', '1e+16', '100.0', 'NULL'], [[4, 5, 6, 7, 99]],
  ],
  [
    `PIVOT (VALUES (1e-7::DOUBLE,4),(1e-5::DOUBLE,5),(1e16::DOUBLE,6),(1e2::DOUBLE,7),
                   (0.0::DOUBLE,2),(-0.0::DOUBLE,3),(NULL,99)) s(k,v) ON k USING sum(v)`,
    ['-0.0', '0.0', '100.0', '1e+16', '1e-05', '1e-07'], [[3, 2, 7, 6, 5, 4]],
  ],
  [
    `PIVOT (VALUES ('1e-7',1.3e-5,1),('1e-7',2.3E+17,2),('1e-7',.5e5,4)) s("0.5",k,v) ON k USING sum(v)`,
    ['0.5', '1.3e-05', '2.3e+17', '50000.0'], [['1e-7', 1, 2, 4]],
  ],
  [
    `PIVOT (VALUES (1.250e-5::FLOAT,1),(1.23456789::FLOAT,2),(0.0::FLOAT,4),(-0.0::FLOAT,8),(NULL,99)) s(k,v)
     ON k USING sum(v)`,
    ['-0.0', '0.0', '1.2345679', '1.25e-05'], [[8, 4, 2, 1]],
  ],
  [
    `PIVOT (VALUES (NULL,1),('NaN'::DOUBLE,2),('Infinity'::DOUBLE,4),('-Infinity'::DOUBLE,8)) t(k,v)
     ON k USING sum(v)`,
    ['-inf', 'inf', 'nan'], [[8, 4, 2]],
  ],
  [
    "PIVOT (VALUES (1e-7,7),(2.50,9)) s(k,v) ON k IN (1e-7,2.5) USING sum(v)",
    ['1e-07', '2.5'], [[7, 9]],
  ],
  [
    "PIVOT (VALUES (2.50::DECIMAL(4,2),9),(1e16::DOUBLE,7),(NULL,6)) s(k,v) ON k USING sum(v)",
    ['1e+16', '2.5'], [[7, 9]],
  ],
  [
    "PIVOT (VALUES (1e-7::FLOAT,7),(-2.50::DECIMAL(4,2),9)) s(k,v) ON k USING sum(v)",
    ['-2.5', '1e-07'], [[9, 7]],
  ],
  [
    "PIVOT (VALUES (.5,2),(-.5,3)) s(k,v) ON k USING sum(v)",
    ['-.5', '.5'], [[3, 2]],
  ],
  [
    "PIVOT (VALUES (0.5,2),(-.5,3)) s(k,v) ON k IN (0.5,-0.5) USING sum(v)",
    ['0.5', '-0.5'], [[2, 3]],
  ],
  [
    "PIVOT (VALUES ('B',NULL,2),('A',NULL,1),('B',NULL,3)) s(id,k,v) ON k USING sum(v) GROUP BY id ORDER BY id",
    ['id'], [['A'], ['B']],
  ],
  [
    "PIVOT (VALUES (9223372036854775807,4),(-9223372036854775807,8)) s(k,v) ON k IN (-9223372036854775807, 9223372036854775807) USING sum(v)",
    ['-9223372036854775807', '9223372036854775807'], [[8, 4]],
  ],
  [
    "PIVOT (VALUES (TRUE,1),(FALSE,2),(NULL,4)) s(k,v) ON k IN (TRUE, FALSE, NULL, 'true') USING sum(v)",
    ['true', 'false', 'NULL', 'true_1'], [[1, 2, 4, 1]],
  ],
  [
    `PIVOT (VALUES ('n',DATE '2024-02-29',2),('n',DATE '2024-03-01',3)) t(team,d,v)
     ON d IN (DATE '2024-2-29', '2024-02-29', DATE '2024-03-01' AS March, DATE '2024-03-02') USING sum(v)`,
    ['team', '2024-02-29', '2024-02-29_1', 'March', '2024-03-02'], [['n', 2, 2, 3, null]],
  ],
  [
    `PIVOT (VALUES ('n',TIMESTAMP '2024-02-29 10:20:30.001230',2),('n',TIMESTAMP '2024-02-29',3)) t(team,d,v)
     ON d IN (TIMESTAMP '2024-02-29T10:20:30.001230', TIMESTAMP '2024-02-29', '2024-02-29 10:20:30.00123')
     USING sum(v)`,
    ['team', '2024-02-29 10:20:30.00123', '2024-02-29 00:00:00', '2024-02-29 10:20:30.00123_1'], [['n', 2, 3, 2]],
  ],
  [
    `PIVOT (VALUES ('n',TIMESTAMP '2024-02-29 10:20:30.001230',2),('n',TIMESTAMP '2024-02-29',3),
                   ('n',TIMESTAMP '2024-02-29 10:20:30.001230999',11)) t(team,d,v) ON d USING sum(v)`,
    ['team', '2024-02-29 00:00:00', '2024-02-29 10:20:30.00123'], [['n', 3, 13]],
  ],
  [
    `PIVOT (SELECT 'm' AS k, 5 AS "order", 6 AS "value", 7 AS "other", 8 AS "Rate $$")
     ON k USING SUM("order"), MAX(value), FIRST("other"), LAST("Rate $$")`,
    ['m_sum("order")', 'm_max("value")', 'm_"first"(other)', 'm_"last"("Rate $$")'], [[5, 6, 7, 8]],
  ],
  [
    `PIVOT (VALUES ('O''Brien',2),('Oslo',3),('oslo',5)) s(k,v)
     ON k IN ('O''Brien' AS "a""b", Oslo, 'oslo') USING SUM(v)`,
    ['a"b', 'Oslo', 'oslo_1'], [[2, 3, 5]],
  ],
  [
    `PIVOT (VALUES ('a','id',2),('a','ID',4),('a','id_1',8),('a','Id',16),('a','',32),('a',NULL,64)) s(id,k,v)
     ON k USING sum(v)`,
    ['id', "''", 'ID_1', 'Id_2', 'id_3', 'id_1_1'], [['a', 32, 4, 16, 2, 8]],
  ],
  [
    `PIVOT (SELECT 'A' AS team, 'Q1' AS QuarterName, i AS NetPaid FROM range(1,4) t(i))
     ON quartername USING SUM(netpaid), MAX(NetPaid), count(*)`,
    ['team', 'Q1_sum(netpaid)', 'Q1_max(NetPaid)', 'Q1_count_star()'], [['A', 6, 3, 3]],
  ],
  [
    `PIVOT (VALUES ('A','x',1),('B','y',2)) s(id,k,v) ON k IN ('x' AS id, 'y' AS ID)
     USING sum(v) GROUP BY id ORDER BY ID_2 LIMIT 1`,
    ['id', 'id_1', 'ID_2'], [['B', null, 2]],
  ],
];

for (const [sql, names, rows] of cases) {
  test(sql, async t => {
    const db = await open();
    t.after(() => db.close());
    const result = await db.query(sql);
    assert.deepEqual(result.columnNames(), names);
    assert.deepEqual(result.getRowsJS(), rows);
  });
}

test('PIVOT checks repeated values separately from output names', async t => {
  const db = await open();
  t.after(() => db.close());
  const pivot = keys => db.query(`PIVOT (VALUES ('a',1),('b',2)) s(k,v) ON k IN (${keys}) USING sum(v)`);
  for (const keys of ["'a' AS first, 'a' AS second", 'NULL, NULL', '-2, -02', 'TRUE, true', "a, 'a'",
    '1_000, 1000', '-0, 0.00', '.5, 0.5', '0,0e0', '0.0,-0e0', '0e0,-0e0', '0e0,false']) {
    await assert.rejects(pivot(keys), { code: 'BINDER', message: /specified multiple times/ });
  }
  for (const keys of ["'a',, 'b'", "'a' AS", '1 +', '()']) await assert.rejects(pivot(keys), { code: 'PARSER' });
  const result = await pivot("'a' AS Amount, 'b' AS amount");
  assert.deepEqual(result.rows, [{ Amount: 1, amount_1: 2 }]);
  await assert.rejects(db.query('PIVOT (VALUES (NULL),(NULL)) t(k) ON k'), { code: 'BINDER' });
});

test('prepared PIVOT binds the source and keys in order on every execution', async t => {
  const db = await open();
  t.after(() => db.close());
  const query = await db.prepare(`PIVOT (SELECT * FROM (VALUES ('x',1),('2',2),(NULL,4)) t(k,v) WHERE v >= ?)
    ON k IN (? AS FirstKey, ? AS SecondKey) USING sum(v)`);
  t.after(() => query.close());
  assert.deepEqual(await query.get([1, null, 'x']), { FirstKey: 4, SecondKey: 1 });
  assert.deepEqual(await query.get([2, 'x', 2n]), { FirstKey: null, SecondKey: 2 });
  await assert.rejects(query.get([1, null, null]), { code: 'BINDER' });
  await assert.rejects(query.get([1, 'x']), { code: 'PARAMETER' });
  assert.deepEqual(await query.get([1, 2, '2']), { FirstKey: 2, SecondKey: 2 });
});

test('PIVOT validates temporal literals and binds Date parameters', async t => {
  const db = await open();
  t.after(() => db.close());
  const pivot = keys => `PIVOT (SELECT TIMESTAMP '2024-02-29 12:34:56.789' AS k, 3 AS v) ON k IN (${keys}) USING sum(v)`;
  await assert.rejects(db.query(pivot("DATE '2024-02-30'")), /2024-02-30/);
  await assert.rejects(db.query(pivot("DATE '2024-2-29', DATE '2024-02-29'")), { code: 'BINDER' });
  await assert.rejects(db.query(pivot("TIMESTAMP '2024-02-29', TIMESTAMP '2024-02-29 00:00:00'")), { code: 'BINDER' });
  assert.deepEqual(await db.get(pivot('? AS event'), [new Date('2024-02-29T12:34:56.789Z')]), { event: 3 });
});
