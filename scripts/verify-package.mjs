import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { copyFile, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { promisify } from 'node:util';

const run = promisify(execFile);
const dir = await mkdtemp(join(tmpdir(), 'duckdb-typescript-install-'));
const npm = (args, cwd = dir) => run(process.execPath, [process.env.npm_execpath, ...args], { cwd });

try {
  const { stdout } = await npm(['pack', '--json', '--ignore-scripts', '--pack-destination', dir], process.cwd());
  const [pkg] = JSON.parse(stdout);
  console.log(pkg.filename, pkg.size, 'bytes');
  const files = new Set(pkg.files.map(f => f.path));
  for (const path of ['dist/index.js', 'dist/index.d.ts', 'dist/cli.js', 'README.md', 'FEATURES.md', 'LICENSE', 'examples/orders.ts'])
    assert.ok(files.has(path), 'Missing ' + path);
  await writeFile(join(dir, 'package.json'), JSON.stringify({ type: 'module', private: true }));
  await npm(['install', '--prefer-offline', '--no-fund', '--no-audit', '--ignore-scripts', './' + pkg.filename]);
  const project = join(dir, 'node_modules', 'duckdb-typescript');
  await copyFile(join(project, 'examples', 'orders.ts'), join(dir, 'orders.ts'));
  await copyFile(join(project, 'examples', 'parquet.mjs'), join(dir, 'parquet.mjs'));
  const tsc = join(process.cwd(), 'node_modules', '.bin', 'tsc');
  const types = join(process.cwd(), 'node_modules', '@types');
  await run(tsc, ['--strict', '--module', 'nodenext', '--target', 'es2023', '--typeRoots', types, '--types', 'node', 'orders.ts'], { cwd: dir });
  const orders = await run(process.execPath, ['orders.js'], { cwd: dir });
  assert.match(orders.stdout, /Oslo.*26/);
  assert.match(orders.stdout, /Paris.*21/);
  const parquet = await run(process.execPath, ['parquet.mjs'], { cwd: dir });
  assert.match(parquet.stdout, /reading: 29997/);
  const commonJS = await run(process.execPath, ['-e',
    "const { open } = require('duckdb-typescript'); open().then(async db => { console.log((await db.get('SELECT 1 AS i')).i); await db.close(); });"
  ], { cwd: dir });
  assert.equal(commonJS.stdout.trim(), '1');
  const cli = join(dir, 'node_modules', '.bin', 'duckdb-ts');
  const result = await run(cli, ['-json', '-c', 'SELECT sum(i) AS total FROM range(10) t(i)'], { cwd: dir });
  assert.deepEqual(JSON.parse(result.stdout), [{ total: 45 }]);
  console.log('Installed package, strict TypeScript, CommonJS, Parquet example and CLI passed');
} finally { await rm(dir, { recursive: true, force: true }); }
