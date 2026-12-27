import { test } from 'node:test';
import assert from 'node:assert/strict';
import { open } from 'duckdb-typescript';
import { cases } from './cases.mjs';

for (const [sql, expected] of cases) {
  test(sql, async t => {
    const db = await open();
    t.after(() => db.close());
    const result = await db.query(sql);
    assert.deepEqual(result.getRowsJS(), expected);
  });
}
