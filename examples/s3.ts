import { open, openDalStore } from 'duckdb-typescript';
import { Operator } from 'opendal-typescript';

const [bucket, key, region = 'us-east-1'] = process.argv.slice(2);
if (!bucket || !key) throw new Error('Usage: node examples/s3.ts BUCKET KEY [REGION]');
const origin = 's3://' + bucket;
const operator = Operator.fromUri(origin, { region });
const db = await open();
try {
  db.registerStore(origin, openDalStore(operator));
  console.table(await db.all('SELECT * FROM read_parquet(?) LIMIT 5', [origin + '/' + key]));
} finally {
  await db.close();
  await operator.close();
}
