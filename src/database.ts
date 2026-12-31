import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { type AnyFunction, type DataFrame, type InputRow, type Literal, type Parameters, type RecordBatch,
  type Row, type SchemaLike } from 'datafusion-typescript';
import { TableRef } from 'datafusion-typescript/engine';
import { fromBatches, fresh, keyOf, mergeCatalog, type Catalog, type Entries, type Entry } from './catalog.js';
import { asError, DuckDBError } from './errors.js';
import { Executor, session, type Environment, type Options, type Prepared } from './executor.js';
import { columnsOf, empty, ownedBatch, QueryResult, rowsOf } from './result.js';
import { bind, ident, nameOf, quote, splitSQL, tokens } from './sql.js';
import { duckLakeTable, paimonTable, type DuckLakeSnapshot, type PaimonSnapshot } from './files/snapshots.js';
import { Storage } from './storage.js';
import { storeOrigin, type StoreRegistration } from './stores.js';

export interface QueryOptions { signal?: AbortSignal }

class Queue {
  private tail = Promise.resolve();
  run<T>(task: () => Promise<T>): Promise<T> {
    const result = this.tail.then(task);
    this.tail = result.then(() => {}, () => {});
    return result;
  }
  idle() { return this.tail; }
}

class Store {
  readonly storage?: Storage;
  readonly options: Options;
  readonly writers = new Queue();
  readonly connections = new Set<Connection>();
  readonly stores = new Map<string, StoreRegistration>();
  catalog = fresh();
  closed = false;
  constructor(path: string, options: Options) {
    this.options = { ...options };
    if (path !== ':memory:') this.storage = new Storage(path, options.readOnly ?? false, options.persistence);
  }
  async publish(base: Catalog, next: Catalog) {
    if (base === next) return;
    if (this.options.readOnly) throw new DuckDBError('READ_ONLY', 'This database is read-only');
    const merged = mergeCatalog(base, next, this.catalog);
    await this.storage?.save(merged);
    this.catalog = merged;
  }
}

interface Transaction {
  base: Catalog;
  catalog: Catalog;
  temporary: Entries;
  failed: boolean;
}

function single(sql: string) {
  const parts = splitSQL(sql);
  if (parts.length !== 1) throw new DuckDBError('PARSER', 'Expected one SQL statement');
  return parts[0];
}
function abortError() { return new DuckDBError('INTERRUPTED', 'Query interrupted'); }
function queryError(tx: Transaction | undefined, signal: AbortSignal, error: unknown) {
  if (tx) tx.failed = true;
  return signal.aborted ? abortError() : asError(error);
}

async function readArrow(executor: Executor, data: Uint8Array | AsyncIterable<Uint8Array>) {
  const { ctx, signal } = executor;
  if (data instanceof Uint8Array) return ctx.fromArrow(data);
  const input = data[Symbol.asyncIterator]();
  let ended = false;
  const source = {
    async next() {
      signal.throwIfAborted();
      const result = await input.next();
      ended = result.done === true;
      signal.throwIfAborted();
      return result;
    },
    [Symbol.asyncIterator]() { return this; },
  };
  let cancel: () => void;
  const interrupted = new Promise<never>((_, reject) => {
    cancel = () => reject(abortError());
    signal.addEventListener('abort', cancel, { once: true });
  });
  try {
    return await Promise.race([ctx.fromArrow(source), interrupted]);
  } finally {
    signal.removeEventListener('abort', cancel!);
    if (!ended) {
      // An async generator can queue return() behind a blocked read.
      const closing = Promise.resolve().then(() => input.return?.()).catch(() => {});
      if (!signal.aborted) await closing;
    }
  }
}

export class PreparedStatement<T extends object = Row> implements AsyncDisposable {
  readonly sql: string;
  private execute?: (parameters: Parameters, options: QueryOptions) => Promise<QueryResult<T>>;
  /** @internal */
  constructor(sql: string, execute: (parameters: Parameters, options: QueryOptions) => Promise<QueryResult<T>>) {
    this.sql = sql;
    this.execute = execute;
  }
  async query(parameters: Parameters = [], options: QueryOptions = {}): Promise<QueryResult<T>> {
    if (!this.execute) throw new DuckDBError('CLOSED', 'Prepared statement is closed');
    return this.execute(parameters, options);
  }
  run(parameters?: Parameters, options?: QueryOptions) { return this.query(parameters, options); }
  async all(parameters?: Parameters, options?: QueryOptions) { return (await this.query(parameters, options)).rows; }
  async get(parameters?: Parameters, options?: QueryOptions): Promise<T | undefined> { return (await this.query(parameters, options)).rows[0]; }
  async close() { this.execute = undefined; }
  [Symbol.asyncDispose]() { return this.close(); }
}

export class Connection implements AsyncDisposable {
  private readonly queue = new Queue();
  private readonly scope = new AsyncLocalStorage<Connection>();
  private readonly running = new Set<AbortController>();
  private readonly store: Store;
  private readonly options: Options;
  private functions = new Set<AnyFunction>();
  private temporary: Entries = new Map();
  private tx?: Transaction;
  private managed?: 'active' | 'draining';
  private closing?: Promise<void>;

  /** @internal */
  constructor(store: Store) {
    this.store = store;
    this.options = { ...store.options };
    store.connections.add(this);
  }
  private checkOpen() {
    if (this.closed) throw new DuckDBError('CLOSED', 'Connection is closed');
  }
  get closed() { return !!this.closing || this.store.closed || this.managed === 'draining'; }
  get inTransaction() { return !!this.scope.getStore()?.tx || !!this.tx; }

  private environment(): Environment {
    return {
      catalog: this.tx?.catalog ?? this.store.catalog, temporary: this.tx?.temporary ?? this.temporary,
      options: this.options, functions: this.functions, path: this.store.storage?.path, stores: this.store.stores,
    };
  }
  private enqueue<T>(task: (signal: AbortSignal) => Promise<T>, options: QueryOptions = {}): Promise<T> {
    if (this.closed) return Promise.reject(new DuckDBError('CLOSED', 'Connection is closed'));
    return this.queue.run(async () => {
      const controller = new AbortController();
      const signal = options.signal ? AbortSignal.any([controller.signal, options.signal]) : controller.signal;
      this.running.add(controller);
      try {
        signal.throwIfAborted();
        return await task(signal);
      } catch (error) {
        throw queryError(this.tx, signal, error);
      } finally { this.running.delete(controller); }
    });
  }
  interrupt() {
    for (const controller of this.running) controller.abort(abortError());
    this.scope.getStore()?.interrupt();
  }

  private begin() {
    if (this.tx) throw new DuckDBError('TRANSACTION', 'A transaction is already active');
    const base = this.store.catalog;
    this.tx = { base, catalog: base, temporary: this.temporary, failed: false };
  }
  private async finish(commit: boolean) {
    const tx = this.tx;
    if (!tx) throw new DuckDBError('TRANSACTION', 'There is no active transaction');
    this.tx = undefined;
    if (!commit) return;
    if (tx.failed) throw new DuckDBError('TRANSACTION', 'The transaction was aborted and rolled back');
    if (tx.base !== tx.catalog) await this.store.writers.run(() => this.store.publish(tx.base, tx.catalog));
    this.temporary = tx.temporary;
  }
  private async execute(executor: Executor, prepared: Prepared): Promise<QueryResult> {
    const s = prepared.statement;
    if (s.k === 'commit' || s.k === 'rollback' || s.k === 'begin') {
      if (this.managed) throw new DuckDBError('TRANSACTION', 'The callback manages this transaction');
      if (s.k === 'begin') {
        if (s.modes.length) throw new DuckDBError('UNSUPPORTED', 'Transaction modes are unsupported');
        this.begin();
      } else {
        if (s.savepoint || s.chain) throw new DuckDBError('UNSUPPORTED', 'Expected a plain COMMIT or ROLLBACK');
        await this.finish(s.k === 'commit');
      }
      return empty('Success');
    }
    if (this.tx?.failed) throw new DuckDBError('TRANSACTION', 'Transaction aborted. Run ROLLBACK');
    if (s.k === 'set') {
      const key = nameOf(s.name[0]), value = s.values[0];
      if (s.name.length !== 1 || s.values.length !== 1 || value.k !== 'value' || !('text' in value.value))
        throw new DuckDBError('BINDER', 'Expected one literal setting value');
      const text = value.value.text;
      const next = { ...this.options };
      if (key === 'timezone') next.timeZone = text;
      else if (key === 'memory_limit') next.memoryLimit = text;
      else if (key === 'threads' && Number.isInteger(+text) && +text >= 1) next.threads = +text;
      else throw new DuckDBError('UNSUPPORTED', 'Unknown setting or invalid value ' + key);
      await session(next).close();
      Object.assign(this.options, next);
      return empty('Success');
    }
    const result = await executor.run(prepared);
    executor.signal.throwIfAborted();
    if (this.tx) {
      if (this.options.readOnly && this.tx.catalog !== executor.catalog) throw new DuckDBError('READ_ONLY', 'This database is read-only');
      this.tx.catalog = executor.catalog;
      this.tx.temporary = executor.temporary;
    } else {
      await this.store.publish(executor.env.catalog, executor.catalog);
      this.temporary = executor.temporary;
    }
    return result;
  }

  private async statement(text: string, parameters: Parameters, signal: AbortSignal,
    plan?: Prepared, setup?: (executor: Executor) => void): Promise<QueryResult> {
    const run = async () => {
      await using executor = new Executor(this.environment(), signal);
      setup?.(executor);
      const prepared = plan ? bind(plan, parameters) : executor.parse(text, parameters);
      return await this.execute(executor, prepared);
    };
    // Autocommit writers take their snapshot after earlier writers have published.
    const first = tokens(text)[0]?.upper;
    return !this.tx && ['CREATE', 'DROP', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'COPY'].includes(first)
      ? this.store.writers.run(run) : run();
  }

  query<T extends object = Row>(sql: string, parameters: Parameters = [], options: QueryOptions = {}): Promise<QueryResult<T>> {
    const scoped = this.scope.getStore();
    if (scoped) return scoped.query<T>(sql, parameters, options);
    return this.enqueue(async signal => {
      const parts = splitSQL(sql);
      if (parts.length !== 1 && Object.keys(parameters).length)
        throw new DuckDBError('PARAMETER', 'Bind parameters to a single statement');
      let result = empty();
      for (const text of parts) result = await this.statement(text, parameters, signal);
      return result as QueryResult<T>;
    }, options);
  }
  sql<T extends object = Row>(sql: string, parameters?: Parameters): Promise<QueryResult<T>>;
  sql<T extends object = Row>(sql: TemplateStringsArray, ...values: Literal[]): Promise<QueryResult<T>>;
  sql<T extends object = Row>(sql: string | TemplateStringsArray, ...values: unknown[]) {
    if (typeof sql === 'string') return this.query<T>(sql, values[0] as Parameters);
    return this.query<T>(sql.reduce((s, part, i) => s + '$' + i + part), values as Literal[]);
  }
  run<T extends object = Row>(sql: string, parameters?: Parameters) { return this.query<T>(sql, parameters); }
  runAndReadAll<T extends object = Row>(sql: string, parameters?: Parameters) { return this.query<T>(sql, parameters); }
  async exec(sql: string, parameters?: Parameters) { await this.query(sql, parameters); }
  async all<T extends object = Row>(sql: string, parameters?: Parameters) { return (await this.query<T>(sql, parameters)).rows; }
  async get<T extends object = Row>(sql: string, parameters?: Parameters): Promise<T | undefined> { return (await this.query<T>(sql, parameters)).rows[0]; }

  async prepare<T extends object = Row>(sql: string): Promise<PreparedStatement<T>> {
    const scoped = this.scope.getStore();
    if (scoped) return scoped.prepare<T>(sql);
    return this.enqueue(async signal => {
      const text = single(sql);
      await using executor = new Executor(this.environment(), signal);
      const plan = tokens(text)[0].upper === 'COPY' ? undefined : executor.parse(text);
      return new PreparedStatement<T>(text, (params, options) => {
        const target = this.scope.getStore() ?? this;
        return target.enqueue(async s => await target.statement(text, params, s, plan) as QueryResult<T>, options);
      });
    });
  }

  async transaction<T>(callback: (connection: Connection) => Promise<T> | T): Promise<T> {
    if (this.scope.getStore() || this.managed) throw new DuckDBError('TRANSACTION', 'Nested transaction');
    return this.enqueue(async signal => {
      if (this.tx) throw new DuckDBError('TRANSACTION', 'A transaction is already active');
      const child = new Connection(this.store);
      Object.assign(child.options, this.options);
      child.temporary = this.temporary;
      child.functions = new Set(this.functions);
      child.managed = 'active';
      child.begin();
      const cancel = () => child.interrupt();
      signal.addEventListener('abort', cancel, { once: true });
      try {
        const value = await this.scope.run(child, () => callback(child));
        // Seal the queue before taking its tail. Work started later cannot
        // escape into autocommit while the callback's writes are publishing.
        child.managed = 'draining';
        await child.queue.idle();
        signal.throwIfAborted();
        await child.finish(true);
        this.temporary = child.temporary;
        return value;
      } finally {
        signal.removeEventListener('abort', cancel);
        // Queued transaction control must remain blocked even after a throw.
        await child.close();
        child.managed = undefined;
      }
    });
  }

  private async readFrame(sql: string, parameters: Parameters, signal: AbortSignal, executor: Executor, tx: Transaction | undefined) {
    signal.throwIfAborted();
    if (tx?.failed) throw new DuckDBError('TRANSACTION', 'Transaction aborted. Run ROLLBACK');
    const prepared = executor.parse(single(sql), parameters);
    if (prepared.to) throw new DuckDBError('UNSUPPORTED', 'Stream a SELECT query');
    return executor.read(prepared.statement, prepared);
  }
  private async *scan(sql: string, parameters: Parameters, options: QueryOptions) {
    const controller = new AbortController();
    const signal = options.signal ? AbortSignal.any([options.signal, controller.signal]) : controller.signal;
    this.running.add(controller);
    let tx: Transaction | undefined;
    try {
      const env = await this.enqueue(async () => {
        tx = this.tx;
        return this.environment();
      }, options);
      await using executor = new Executor(env, signal);
      const frame = await this.readFrame(sql, parameters, signal, executor, tx);
      // A buffered batch can outlive its transaction while the consumer pauses.
      for await (const batch of frame.batches({ signal })) yield { batch, signal, tx };
    } catch (error) { throw queryError(tx, signal, error); }
    finally { this.running.delete(controller); }
  }
  async *batches(sql: string, parameters: Parameters = [], options: QueryOptions = {}): AsyncGenerator<RecordBatch> {
    const target = this.scope.getStore() ?? this;
    for await (const { batch } of target.scan(sql, parameters, options)) yield ownedBatch(batch);
  }
  async *stream<T extends object = Row>(sql: string, parameters: Parameters = [], options: QueryOptions = {}): AsyncGenerator<T> {
    const target = this.scope.getStore() ?? this;
    for await (const { batch, signal, tx } of target.scan(sql, parameters, options)) {
      for (const row of rowsOf<T>(batch, columnsOf(batch.schema), target.options)) {
        if (signal.aborted || target.closed) {
          if (tx) tx.failed = true;
          throw abortError();
        }
        yield row;
      }
    }
  }
  async toArrow(sql: string, parameters: Parameters = [], options: QueryOptions = {}): Promise<Uint8Array> {
    const scoped = this.scope.getStore();
    if (scoped) return scoped.toArrow(sql, parameters, options);
    return this.enqueue(async signal => {
      await using executor = new Executor(this.environment(), signal);
      return (await this.readFrame(sql, parameters, signal, executor, this.tx)).toArrow({ signal });
    }, options);
  }

  private async registerEntry(name: string, input: (x: Executor, signal: AbortSignal) => Entry | Promise<Entry>,
    options: QueryOptions = {}): Promise<void> {
    const scoped = this.scope.getStore();
    if (scoped) { return scoped.registerEntry(name, input, options); }
    return this.enqueue(async signal => {
      await using x = new Executor(this.environment(), signal);
      const table = /^[\w$]+$/.test(name) ? name : TableRef.parse(name).table;
      const key = keyOf('main', x.objects.table([ident(table)])[0].value);
      const temporary = new Map(x.temporary);
      temporary.set(key, await input(x, signal));
      signal.throwIfAborted();
      if (this.tx) this.tx.temporary = temporary;
      else this.temporary = temporary;
    }, options);
  }
  private registerFrame(name: string, input: (x: Executor) => DataFrame<object> | Promise<DataFrame<object>>,
    options?: QueryOptions) {
    return this.registerEntry(name, async (x, signal) => {
      const frame = await input(x);
      return fromBatches(frame.schema, await frame.collect({ signal }));
    }, options);
  }
  /** Bind an open DuckLake pinned table to this connection. The caller owns the lake. */
  registerDuckLake(name: string, table: DuckLakeSnapshot) {
    return this.registerEntry(name, () => ({ kind: 'scan', provider: duckLakeTable(table) }));
  }
  /** Bind the current version of a Paimon handle. Register a fresh handle to advance. */
  registerPaimon<R extends Record<string, unknown>>(name: string, table: PaimonSnapshot<R>) {
    return this.registerEntry(name, () => ({ kind: 'scan', provider: paimonTable(table) }));
  }
  register<T extends object>(name: string, rows: readonly T[]): Promise<void>;
  register<const S extends SchemaLike>(name: string, rows: readonly InputRow<S>[], schema: S): Promise<void>;
  register(name: string, rows: readonly object[], schema?: SchemaLike) {
    return this.registerFrame(name, x => schema ? x.ctx.fromRows(rows, schema) : x.ctx.fromRows(rows));
  }
  registerArrow(name: string, data: Uint8Array | AsyncIterable<Uint8Array>, options: QueryOptions = {}) {
    return this.registerFrame(name, x => readArrow(x, data), options);
  }
  registerFunction(fn: AnyFunction) {
    this.checkOpen();
    (this.scope.getStore() ?? this).functions.add(fn);
  }
  async append<T extends object>(name: string, rows: readonly T[]): Promise<number> {
    const scoped = this.scope.getStore();
    if (scoped) { return scoped.append(name, rows); }
    // Validate in queue order so a bad batch aborts the same transaction as a failed INSERT.
    return this.enqueue(async signal => {
      if (!rows.length) { return 0; }
      const ref = TableRef.parse(name), fields = Object.keys(rows[0]);
      if (!fields.length) { throw new DuckDBError('PARAMETER', 'Expected named columns'); }
      for (const row of rows) {
        if (Object.keys(row).length !== fields.length || fields.some(k => !Object.hasOwn(row, k))) {
          throw new DuckDBError('PARAMETER', 'Every row must have the same columns');
        }
      }
      // One columnar scan keeps SQL planning independent of the number of appended rows.
      const input = '__append_' + randomUUID().replaceAll('-', '');
      const sql = `INSERT INTO ${ref.quoted()} (${fields.map(quote).join(',')}) SELECT * FROM ${input}`;
      const result = await this.statement(sql, [], signal, undefined, executor => {
        executor.ctx.register(input, executor.ctx.fromRows(rows));
      });
      return result.rowsChanged;
    });
  }

  // A callback cannot wait for its own queue, even indirectly through database shutdown.
  protected callbackActive(database = false) {
    const connections = database ? this.store.connections : [this];
    for (const c of connections) {
      const child = c.scope.getStore();
      if (child?.managed) return true;
    }
    return false;
  }
  close(): Promise<void> {
    if (this.callbackActive()) return Promise.reject(new DuckDBError('TRANSACTION', 'Close the connection after the transaction callback'));
    if (!this.closing) {
      this.interrupt();
      this.closing = this.queue.idle().then(() => {
        this.tx = undefined;
        this.temporary = new Map();
        this.functions.clear();
        this.store.connections.delete(this);
      });
    }
    return this.closing;
  }
  [Symbol.asyncDispose]() { return this.close(); }
}

export class DuckDB extends Connection {
  private readonly database: Store;
  private shutdown?: Promise<void>;
  private constructor(store: Store) { super(store); this.database = store; }
  static async open(path = ':memory:', options: Options = {}): Promise<DuckDB> {
    if (!path) throw new DuckDBError('IO', 'Expected a database path or :memory:');
    try { await session(options).close(); } catch (error) { throw asError(error); }
    const store = new Store(path, options);
    if (store.storage) store.catalog = await store.storage.load();
    return new DuckDB(store);
  }
  static create(path?: string, options?: Options) { return DuckDB.open(path, options); }
  /** Register or replace an origin for all connections on this database. */
  registerStore(url: string, store: StoreRegistration): this {
    if (this.closed) throw new DuckDBError('CLOSED', 'Database is closed');
    if (this.database.options.externalAccess === false)
      throw new DuckDBError('READ_ONLY', 'External file access is disabled');
    this.database.stores.set(storeOrigin(url), store);
    return this;
  }
  unregisterStore(url: string): boolean {
    if (this.closed) throw new DuckDBError('CLOSED', 'Database is closed');
    return this.database.stores.delete(storeOrigin(url));
  }
  connect(): Connection {
    if (this.closed) throw new DuckDBError('CLOSED', 'Database is closed');
    return new Connection(this.database);
  }
  override close(): Promise<void> {
    if (this.callbackActive(true)) return Promise.reject(new DuckDBError('TRANSACTION', 'Close the database after the transaction callback'));
    if (!this.shutdown) {
      this.database.closed = true;
      this.database.stores.clear();
      const tasks = [...this.database.connections].map(c => c === this ? super.close() : c.close());
      this.shutdown = Promise.all(tasks).then(() => this.database.storage?.close());
    }
    return this.shutdown;
  }
}
export const open = DuckDB.open;
