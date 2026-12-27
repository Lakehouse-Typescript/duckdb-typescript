import { link, open, readFile, rename, rm, writeFile, type FileHandle } from 'node:fs/promises';
import { hostname } from 'node:os';
import { dirname, resolve } from 'node:path';
import { createHash, randomUUID } from 'node:crypto';
import { SessionContext, type RecordBatch } from 'datafusion-typescript';
import { MemTable } from 'datafusion-typescript/engine';
import { IpcStreamReader, IpcWriter } from 'datafusion-typescript/files';
import { fresh, parts, schemaOf, validate, type Catalog, type Entry } from './catalog.js';
import { DuckDBError } from './errors.js';
import { installFunctions } from './functions.js';
import type { Check, Macro } from './definitions.js';

const MAGIC = Buffer.from('DTSDB\x00\x01\n');
interface Directory {
  schemas: string[];
  macros?: [string, Macro][];
  items: { key: string; length: number; definition?: Entry['definition']; checks?: Check[] }[];
}

// Each table occupies an Arrow IPC stream. The directory and checksum follow the data.
async function writeSnapshot(handle: FileHandle, catalog: Catalog) {
  const directory: Directory = { schemas: [...catalog.schemas], macros: [...catalog.macros], items: [] };
  const hash = createHash('sha256');
  async function write(bytes: Uint8Array) {
    hash.update(bytes);
    await handle.writeFile(bytes);
    return bytes.byteLength;
  }
  await write(MAGIC);
  for (const [key, entry] of catalog.entries) {
    const writer = new IpcWriter(schemaOf(entry), { format: 'stream' });
    let length = 0;
    if (entry.kind === 'table') {
      for (const partition of entry.table.partitions)
        for (const batch of partition) length += await write(writer.encode(batch));
    }
    length += await write(writer.finish());
    directory.items.push({ key, length, definition: entry.definition, checks: entry.kind === 'table' ? entry.checks : undefined });
  }
  const size = Buffer.alloc(4);
  size.writeUInt32LE(await write(Buffer.from(JSON.stringify(directory))));
  await write(size);
  await handle.writeFile(hash.digest());
  await handle.sync();
}

async function readSnapshot(data: Buffer): Promise<Catalog> {
  if (!data.subarray(0, MAGIC.length).equals(MAGIC))
    throw new DuckDBError('IO', 'Expected a duckdb-typescript snapshot. Use Parquet or Arrow to import other databases');
  const end = data.length - 36;
  if (end < MAGIC.length || !createHash('sha256').update(data.subarray(0, -32)).digest().equals(data.subarray(-32)))
    throw new DuckDBError('IO', 'Snapshot checksum mismatch');
  const offset = end - data.readUInt32LE(end);
  const directory: Directory = JSON.parse(data.toString('utf8', offset, end));
  const catalog: Catalog = { schemas: new Set(directory.schemas), entries: new Map(), macros: new Map(directory.macros) };
  let start = MAGIC.length;
  await using context = new SessionContext({ settings: {
    'sql_parser.dialect': 'duckdb', 'sql_parser.parse_float_as_decimal': true, 'execution.time_zone': 'UTC',
  } });
  installFunctions(context);
  for (const { key, length, definition, checks } of directory.items) {
    const [schema, name] = parts(key);
    if (!catalog.schemas.has(schema) || catalog.entries.has(key) || length < 1 || start + length > offset)
      throw new DuckDBError('IO', 'Invalid snapshot directory');
    const reader = await IpcStreamReader.open([data.subarray(start, start + length)]);
    start += length;
    const batches: RecordBatch[] = [];
    for await (const b of reader.batches()) batches.push(b.checked());
    if (definition?.k === 'createView') {
      catalog.entries.set(key, { kind: 'view', definition, schema: reader.schema });
      continue;
    }
    let table: MemTable;
    if (definition) {
      if (definition.k !== 'createTable' || definition.query !== null)
        throw new DuckDBError('IO', 'Invalid snapshot table definition');
      const plan = await context.state.plan(definition);
      if (plan.kind !== 'ddl' || plan.op.k !== 'createMemoryTable') throw new DuckDBError('IO', 'Invalid table');
      table = new MemTable(reader.schema, [batches], { constraints: plan.op.constraints, defaults: plan.op.defaults });
    } else table = new MemTable(reader.schema, [batches]);
    validate(table, name);
    catalog.entries.set(key, { kind: 'table', definition, table, checks });
  }
  if (start !== offset || !catalog.schemas.has('main')) throw new DuckDBError('IO', 'Invalid snapshot layout');
  return catalog;
}

async function acquire(path: string): Promise<string> {
  const id = randomUUID(), owner = JSON.stringify({ format: 'DTSDB', id, host: hostname(), pid: process.pid });
  const tmp = path + '.' + id;
  // Link a fully written owner record. A crash during creation leaves the database unlocked.
  await writeFile(tmp, owner, { flag: 'wx', mode: 0o600 });
  try {
    try { await link(tmp, path); }
    catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
      const previous = await readFile(path, 'utf8');
      let lock;
      try { lock = JSON.parse(previous); } catch { throw error; }
      if (lock?.format !== 'DTSDB' || lock.host !== hostname() || !Number.isSafeInteger(lock.pid) || lock.pid < 1)
        throw error;
      let alive = true;
      try { process.kill(lock.pid, 0); }
      catch (probe) { alive = (probe as NodeJS.ErrnoException).code !== 'ESRCH'; }
      if (alive) throw error;
      // Two processes can notice the same dead owner. Only one may remove its record.
      const recovery = path + '.recovery';
      await link(tmp, recovery);
      try {
        if (await readFile(path, 'utf8') !== previous) throw error;
        await rm(path);
        await link(tmp, path);
      } finally { await rm(recovery, { force: true }); }
    }
    return owner;
  } finally { await rm(tmp, { force: true }); }
}

export class Storage {
  readonly path: string;
  readonly readOnly: boolean;
  private lock?: string;
  constructor(path: string, readOnly: boolean) {
    this.path = resolve(path);
    this.readOnly = readOnly;
  }
  async load(): Promise<Catalog> {
    try {
      if (!this.readOnly) {
        this.lock = await acquire(this.path + '.lock');
      }
      let data: Buffer;
      try { data = await readFile(this.path); }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT' || this.readOnly) throw error;
        const catalog = fresh();
        await this.save(catalog);
        return catalog;
      }
      return await readSnapshot(data);
    } catch (error) {
      await this.close();
      if (error instanceof DuckDBError) throw error;
      const message = (error as NodeJS.ErrnoException).code === 'EEXIST'
        ? 'Database is locked by another writer' : (error as Error).message;
      throw new DuckDBError('IO', message, error);
    }
  }
  async save(catalog: Catalog) {
    if (!this.lock) throw new DuckDBError('READ_ONLY', 'This database is read-only');
    const tmp = this.path + '.' + randomUUID() + '.tmp';
    try {
      const handle = await open(tmp, 'wx', 0o600);
      try { await writeSnapshot(handle, catalog); }
      finally { await handle.close(); }
      await rename(tmp, this.path);
      if (process.platform !== 'win32') {
        const dir = await open(dirname(this.path), 'r');
        try { await dir.sync(); } finally { await dir.close(); }
      }
    } finally { await rm(tmp, { force: true }); }
  }
  async close() {
    if (!this.lock) return;
    const path = this.path + '.lock';
    try {
      if (await readFile(path, 'utf8') === this.lock) await rm(path, { force: true });
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    }
    this.lock = undefined;
  }
}
