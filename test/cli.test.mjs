import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
function run(args, input = '', status = 0) {
  const result = spawnSync(process.execPath, [cli, ...args], { input, encoding: 'utf8', timeout: 30000 });
  assert.equal(result.status, status, result.stderr || result.error?.message);
  return status ? result.stderr : result.stdout;
}
test('commands, scripts and read-only reopen share state', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'duckdb-ts-cli-'));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const path = join(dir, 'orders.dtsdb'), file = join(dir, 'setup.sql');
  await writeFile(file, "CREATE TABLE items(id INT, name VARCHAR); INSERT INTO items VALUES (1,'a,b'),(2,'duck');");
  assert.equal(run([path, '-csv', '-f', file, '-c', 'FROM items ORDER BY id']), 'id,name\n1,"a,b"\n2,duck\n');
  assert.deepEqual(JSON.parse(run([path, '-readonly', '-json', '-c', 'SELECT count(*) AS n FROM items'])), [{ n: 2 }]);
  assert.match(run([path, '-readonly', '-c', 'DROP TABLE items'], '', 1), /READ_ONLY/);
  assert.equal(run([path, '-list', '-noheader'], '.tables\nSELECT id FROM items\nORDER BY id;'), 'items\n1\n2\n');
});

test('piped SQL, shell commands and errors', () => {
  assert.equal(run(['-json', '-c', 'BEGIN; CREATE TABLE t AS SELECT 1; TRUNCATE t; DROP TABLE t; COMMIT; SELECT 4 AS n']), '[{"n":4}]\n');
  assert.equal(run([], ".mode json\nSELECT 'a;b' AS v;\nSELECT 2 AS i\n"), '[{"v":"a;b"}]\n[{"i":2}]\n');
  assert.equal(run(['-csv'], 'SELECT 1 AS i WHERE false;'), 'i\n');
  assert.match(run(['-c', 'SELECT 1 AS i']), /1 row/);
  assert.match(run(['--help']), /duckdb-ts/);
  assert.match(run(['-c', 'SELECT * FROM missing'], '', 1), /missing/);
  assert.match(run(['--bad'], '', 1), /Unknown argument/);
});
