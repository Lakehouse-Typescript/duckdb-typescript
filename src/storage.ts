import { link, lstat, open, readFile, realpath, rename, rm, writeFile, type FileHandle } from 'node:fs/promises';
import type { BigIntStats } from 'node:fs';
import { hostname } from 'node:os';
import { basename, dirname, join, resolve } from 'node:path';
import { createHash, randomUUID, type Hash } from 'node:crypto';
import { SessionContext, type RecordBatch } from 'datafusion-typescript';
import { MemTable } from 'datafusion-typescript/engine';
import { IpcStreamReader, IpcWriter } from 'datafusion-typescript/files';
import { fresh, parts, schemaOf, validate, type Catalog, type Entry } from './catalog.js';
import { DuckDBError } from './errors.js';
import { commit, journalMagic, replay, type Journal } from './journal.js';
import { installFunctions } from './functions.js';
import type { Check, Macro } from './definitions.js';

const MAGIC = Buffer.from('DTSDB\x00\x01\n');
interface Directory {
  schemas: string[];
  macros?: [string, Macro][];
  items: { key: string; length: number; definition?: Entry['definition']; checks?: Check[] }[];
}

type Extents = Map<Entry, { start: number; end: number; prefix?: Hash }>;
interface StoredJournal extends Journal { extents: Extents }

// Each table occupies an Arrow IPC stream. The directory and checksum follow the data.
async function writeSnapshot(catalog: Catalog, emit: (bytes: Uint8Array) => Promise<void>,
  extents?: Extents, previous?: StoredJournal) {
  const directory: Directory = { schemas: [...catalog.schemas], macros: [...catalog.macros], items: [] };
  let hash = createHash('sha256');
  let samePrefix = true;
  async function write(bytes: Uint8Array) {
    hash.update(bytes);
    await emit(bytes);
    return bytes.byteLength;
  }
  let start = await write(MAGIC);
  for (const [key, entry] of catalog.entries) {
    if (entry.kind === 'scan') { throw new DuckDBError('IO', 'Registered snapshots belong to a connection'); }
    // Published entries are immutable. Track byte ranges in just the latest
    // snapshot, so reusing an old table never retains an older database.
    const original = previous?.extents.get(entry);
    samePrefix &&= original?.start === start;
    let length = 0;
    if (previous && original) {
      const bytes = previous.snapshot.subarray(original.start, original.end);
      if (samePrefix && original.prefix) {
        hash = original.prefix.copy();
        await emit(bytes);
        length = bytes.length;
      } else length = await write(bytes);
    } else {
      const writer = new IpcWriter(schemaOf(entry), { format: 'stream' });
      if (entry.kind === 'table') {
        for (const partition of entry.table.partitions)
          for (const batch of partition) length += await write(writer.encode(batch));
      }
      length += await write(writer.finish());
    }
    // Resume the snapshot checksum only when every preceding byte matches.
    // Keep a checkpoint at the end of large tables in incremental mode.
    extents?.set(entry, { start, end: start + length, prefix: length >= 65536 ? hash.copy() : undefined });
    start += length;
    directory.items.push({ key, length, definition: entry.definition, checks: entry.kind === 'table' ? entry.checks : undefined });
  }
  const size = Buffer.alloc(4);
  size.writeUInt32LE(await write(Buffer.from(JSON.stringify(directory))));
  await write(size);
  await emit(hash.digest());
}

async function readSnapshot(data: Buffer, extents?: Extents): Promise<Catalog> {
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
      const entry: Entry = { kind: 'view', definition, schema: reader.schema };
      catalog.entries.set(key, entry);
      extents?.set(entry, { start: start - length, end: start });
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
    const entry: Entry = { kind: 'table', definition, table, checks };
    catalog.entries.set(key, entry);
    extents?.set(entry, { start: start - length, end: start });
  }
  if (start !== offset || !catalog.schemas.has('main')) throw new DuckDBError('IO', 'Invalid snapshot layout');
  return catalog;
}

const missing = (error: unknown) => (error as NodeJS.ErrnoException).code === 'ENOENT';

async function writerPath(path: string) {
  try { return await realpath(path); }
  catch (error) {
    if (!missing(error)) throw error;
    // A dangling symlink is an existing directory entry, not a new database.
    if (await inspect(path)) throw new DuckDBError('IO', 'The database link has no target');
    return join(await realpath(dirname(path)), basename(path));
  }
}

async function inspect(path: string) {
  try { return await lstat(path, { bigint: true }); }
  catch (error) { if (!missing(error)) throw error; return undefined; }
}

function sameVersion(a: BigIntStats, b: BigIntStats) {
  return a.dev === b.dev && a.ino === b.ino && a.size === b.size &&
    a.mtimeNs === b.mtimeNs && a.ctimeNs === b.ctimeNs && b.nlink === 1n;
}

async function claim(tmp: string, path: string): Promise<void> {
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
    // A crash can leave a dead recovery owner too. Reclaim each level
    // using the same exclusion rule, then recheck the original owner.
    const recovery = path + '.recovery';
    await claim(tmp, recovery);
    try {
      if (await readFile(path, 'utf8') !== previous) throw error;
      await rm(path);
      await link(tmp, path);
    } finally { await rm(recovery, { force: true }); }
  }
}

async function acquire(path: string): Promise<string> {
  const id = randomUUID(), owner = JSON.stringify({ format: 'DTSDB', id, host: hostname(), pid: process.pid });
  const tmp = path + '.' + id;
  await writeFile(tmp, owner, { flag: 'wx', mode: 0o600 });
  try {
    await claim(tmp, path);
    return owner;
  } finally { await rm(tmp, { force: true }); }
}

export class Storage {
  private filename: string;
  get path() { return this.filename; }
  readonly readOnly: boolean;
  private lock?: string;
  private journal?: StoredJournal;
  private version?: BigIntStats;
  private failed = false;
  constructor(path: string, readOnly: boolean, private readonly persistence?: 'snapshot' | 'incremental') {
    if (persistence !== undefined && persistence !== 'snapshot' && persistence !== 'incremental')
      throw new DuckDBError('IO', 'Expected snapshot or incremental persistence');
    this.filename = resolve(path);
    this.readOnly = readOnly;
  }
  async load(): Promise<Catalog> {
    try {
      if (this.readOnly) this.filename = await realpath(this.path);
      else {
        this.filename = await writerPath(this.path);
        this.lock = await acquire(this.path + '.lock');
      }
      let handle: FileHandle;
      try { handle = await open(this.path, this.readOnly ? 'r' : 'r+'); }
      catch (error) {
        if (!missing(error) || this.readOnly) throw error;
        const catalog = fresh();
        await this.save(catalog);
        return catalog;
      }
      try {
        if (!this.readOnly) {
          this.version = await handle.stat({ bigint: true });
          if (this.version.nlink !== 1n)
            throw new DuckDBError('IO', 'Open hard-linked database files in read-only mode');
        }
        const data = await handle.readFile();
        if (!data.subarray(0, journalMagic.length).equals(journalMagic)) return await readSnapshot(data);
        this.journal = { ...replay(data), extents: new Map() };
        const catalog = await readSnapshot(this.journal.snapshot, this.journal.extents);
        if (!this.readOnly && this.journal.end < data.length) {
          await this.confirm(handle);
          await handle.truncate(this.journal.end);
          await handle.sync();
          this.version = await handle.stat({ bigint: true });
        }
        return catalog;
      } finally { await handle.close(); }
    } catch (error) {
      await this.close();
      if (error instanceof DuckDBError) throw error;
      const message = (error as NodeJS.ErrnoException).code === 'EEXIST'
        ? 'Database is locked by another writer' : (error as Error).message;
      throw new DuckDBError('IO', message, error);
    }
  }
  // Size alone cannot distinguish two valid databases. Check the open
  // descriptor as well as the current directory entry before appending.
  private async confirm(handle?: FileHandle) {
    const [owner, file, opened] = await Promise.all([
      readFile(this.path + '.lock', 'utf8').catch(error => {
        if (!missing(error)) throw error;
        return undefined;
      }),
      inspect(this.path),
      handle?.stat({ bigint: true }),
    ]);
    const matches = this.version
      ? file && sameVersion(this.version, file) && (!opened || sameVersion(this.version, opened))
      : !file;
    if (owner !== this.lock || !matches) {
      this.failed = true;
      throw new DuckDBError('CONFLICT', 'Database file or writer changed. Reopen the database');
    }
  }

  async save(catalog: Catalog) {
    if (!this.lock) throw new DuckDBError('READ_ONLY', 'This database is read-only');
    if (this.failed) throw new DuckDBError('IO', 'Reopen the database after a failed write');
    if (this.persistence === 'incremental' || (this.journal && this.persistence !== 'snapshot')) {
      const chunks: Uint8Array[] = [];
      const extents: Extents = new Map();
      await writeSnapshot(catalog, async bytes => { chunks.push(bytes); }, extents, this.journal);
      const { bytes, append, journal } = commit(Buffer.concat(chunks), this.journal);
      if (append) await this.append(bytes, this.journal!.end);
      else await this.replace(write => write(bytes));
      this.journal = { ...journal, extents };
    } else {
      await this.replace(write => writeSnapshot(catalog, write));
      this.journal = undefined;
    }
  }
  private async append(bytes: Buffer, end: number) {
    const handle = await open(this.path, 'r+');
    try {
      await this.confirm(handle);
      if (this.version?.size !== BigInt(end)) throw new DuckDBError('IO', 'Unexpected journal length');
      try {
        for (let i = 0; i < bytes.length;) {
          const { bytesWritten } = await handle.write(bytes, i, bytes.length - i, end + i);
          if (!bytesWritten) throw new DuckDBError('IO', 'Incomplete journal write');
          i += bytesWritten;
        }
        await handle.sync();
        this.version = await handle.stat({ bigint: true });
      } catch (error) {
        try {
          await handle.truncate(end);
          await handle.sync();
          this.version = await handle.stat({ bigint: true });
        } catch { this.failed = true; }
        throw error;
      }
    } finally {
      try { await handle.close(); }
      catch (error) { this.failed = true; throw error; }
    }
  }
  private async replace(encode: (write: (bytes: Uint8Array) => Promise<void>) => Promise<void>) {
    const tmp = this.path + '.' + randomUUID() + '.tmp';
    try {
      const handle = await open(tmp, 'wx', 0o600);
      try { await encode(bytes => handle.writeFile(bytes)); await handle.sync(); }
      finally { await handle.close(); }
      await this.confirm();
      await rename(tmp, this.path);
      // A failure after publication leaves the commit outcome uncertain.
      this.failed = true;
      this.version = await lstat(this.path, { bigint: true });
      if (process.platform !== 'win32') {
        const dir = await open(dirname(this.path), 'r');
        try { await dir.sync(); } finally { await dir.close(); }
      }
    } finally { await rm(tmp, { force: true }); }
    this.failed = false;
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
