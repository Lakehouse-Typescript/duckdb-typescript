import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { open } from 'duckdb-typescript';

const directory = await mkdtemp(join(tmpdir(), 'duckdb-ts-example-'));
const db = await open();
try {
  const path = join(directory, 'observations.parquet');
  await db.exec(`
    COPY (SELECT i AS id, i%3 AS sensor, 3*i AS reading FROM range(10000) t(i))
    TO ? (FORMAT PARQUET, COMPRESSION ZSTD)
  `, [path]);

  const latest = `
    SELECT sensor, id, reading FROM read_parquet($path)
    QUALIFY row_number() OVER (PARTITION BY sensor ORDER BY id DESC) = 1
    ORDER BY sensor
  `;
  for await (const row of db.stream(latest, { path })) console.log(row);
} finally {
  await db.close();
  await rm(directory, { recursive: true, force: true });
}
