import { randomUUID } from 'node:crypto';
import { DataFrame, DataType, Schema, SessionContext, type AnyFunction, type Parameters, type Row } from 'datafusion-typescript';
import { Engine, MemTable, MemorySchema, nodes, plans, TableRef, type LogicalPlan, type Statement } from 'datafusion-typescript/engine';
import type { StoreRegistration } from './stores.js';
import { checkWrite, copyTable, keyOf, newTable, parts, rowCount, schemaOf, tableKey, validate,
  type Catalog, type Entries, type Entry, type Table, type WriteDelta } from './catalog.js';
import { promoteDoubles } from './sql/numeric-promotion.js';
import { adapt } from './dialect.js';
import { checkedArithmetic } from './sql/arithmetic.js';
import { parseStars } from './sql/wildcard.js';
import { columnSyntax } from './sql/columns.js';
import { expandMacros, extractChecks, parseMacro, type Check, type MacroStatement } from './definitions.js';
import { defaultText, metadata } from './metadata.js';
import { Names, ObjectNames } from './names.js';
import { DuckDBError } from './errors.js';
import { parseCopy, resolveFiles, writeFile, type Copy } from './files/files.js';
import { installFunctions } from './functions.js';
import { wideInteger } from './hugeint.js';
import { bindConflict, conflictTarget, indexed, insert, modify, updatedColumns, type Conflict, type Mutation } from './sql/mutations.js';
import { parseReshape, pivotSource, reshapeSQL, type Reshape } from './sql/reshape.js';
import { changed, columnsOf, empty, QueryResult, rowsOf, sqlType, type ResultOptions } from './result.js';
import { bind, cast, edit, fold, ident, nameOf, normalizeSQL, tokens, transform, type Of, type Expr, type Ident } from './sql.js';

export interface Options extends ResultOptions {
  readOnly?: boolean;
  /** New files default to snapshots. Existing files keep their format until explicitly changed. */
  persistence?: 'snapshot' | 'incremental';
  externalAccess?: boolean;
  threads?: number;
  memoryLimit?: string;
  timeZone?: string;
}
export function session(options: Options): SessionContext {
  return new SessionContext({
    threads: options.threads,
    settings: {
      'sql_parser.dialect': 'duckdb', 'sql_parser.default_null_ordering': 'nulls_last',
      'sql_parser.parse_float_as_decimal': true, 'catalog.default_catalog': 'memory',
      'catalog.default_schema': 'main', 'catalog.information_schema': true,
      'runtime.memory_limit': options.memoryLimit, 'execution.time_zone': options.timeZone ?? 'UTC',
    },
  });
}
export interface Environment {
  stores: ReadonlyMap<string, StoreRegistration>;
  catalog: Catalog;
  temporary: Entries;
  functions: Set<AnyFunction>;
  options: Options;
  path?: string;
}

export interface Prepared {
  statement: Statement | MacroStatement;
  to?: Copy['to'];
  pragma?: boolean;
  byName?: boolean;
  returning?: Of<'query'>;
  conflict?: Conflict;
  reshape?: Reshape;
  percent?: boolean;
  checks?: Check[];
}

const unsupported = (what: string): never => { throw new DuckDBError('UNSUPPORTED', 'Unsupported ' + what); };

// A plain projection and sort keep the exact cardinality of the current
// snapshot. A known LIMIT lets the planner keep just the best rows.
function inputRows(plan: LogicalPlan): number | undefined {
  if (plan.kind === 'subqueryAlias' || (plan.kind === 'sort' && plan.fetch === null)) return inputRows(plan.input);
  if (plan.kind === 'projection' && plan.exprs.every(e => e.kind === 'column' ||
      (e.kind === 'alias' && e.expr.kind === 'column'))) return inputRows(plan.input);
  if (plan.kind === 'tableScan' && plan.source instanceof MemTable && !plan.filters.length &&
      plan.fetch === null && !plan.skip) return rowCount(plan.source);
  return undefined;
}

function contains(node: unknown, kind: 'fullQuery' | 'values'): boolean {
  return !!node && typeof node === 'object' &&
    (('k' in node && node.k === kind) || Object.values(node).some(child => contains(child, kind)));
}

function describe(schema: Schema, table?: Table, pragma = false): QueryResult {
  const rows: Row[] = schema.fields.map((field, i) => {
    const key = table?.table.constraints.find(c => c.columns.includes(i));
    const value = defaultText(table, i);
    const type = sqlType(field.type), pk = key?.kind === 'primaryKey';
    return pragma
      ? { cid: i, name: field.name, type, notnull: !field.nullable, dflt_value: value, pk }
      : { column_name: field.name, column_type: type, null: field.nullable ? 'YES' : 'NO',
          key: pk ? 'PRI' : key ? 'UNI' : null, default: value, extra: null };
  });
  const names = pragma ? ['cid', 'name', 'type', 'notnull', 'dflt_value', 'pk']
    : ['column_name', 'column_type', 'null', 'key', 'default', 'extra'];
  return new QueryResult(names.map(name => ({
    name, type: name === 'cid' ? 'INTEGER' : name === 'pk' || name === 'notnull' ? 'BOOLEAN' : 'VARCHAR', nullable: true,
  })), rows);
}

export class Executor implements AsyncDisposable {
  readonly ctx: SessionContext;
  readonly engine: Engine;
  readonly signal: AbortSignal;
  readonly env: Environment;
  readonly visible: Entries;
  readonly objects: ObjectNames;
  readonly loadedViews = new Set<string>();
  catalog: Catalog;
  temporary: Entries;

  constructor(env: Environment, signal: AbortSignal) {
    this.env = env;
    this.signal = signal;
    this.catalog = env.catalog;
    this.temporary = env.temporary;
    this.visible = new Map([...this.catalog.entries, ...this.temporary]);
    this.objects = new ObjectNames(this.catalog.schemas, this.visible);
    const stores = Array.from(env.stores, ([url, store]) =>
      [url, typeof store === 'function' ? store(signal) : store] as const);
    this.ctx = session(env.options);
    for (const [url, store] of stores) this.ctx.registerStore(url, store);
    this.engine = new Engine(this.ctx.state);
    installFunctions(this.ctx);
    for (const fn of env.functions) this.ctx.register(fn);
    const catalog = this.ctx.state.catalog('memory');
    for (const name of this.catalog.schemas) catalog.registerSchema!(name, new MemorySchema());
    for (const [key, entry] of this.visible) {
      const [schema, name] = parts(key);
      if (entry.kind === 'table') catalog.schema(schema)!.register!(name, copyTable(entry.table));
      if (entry.kind === 'scan') { catalog.schema(schema)!.register!(name, entry.provider); }
    }
  }
  [Symbol.asyncDispose]() { return this.ctx.close(); }

  parse(raw: string, parameters?: Parameters): Prepared {
    let sql = columnSyntax(normalizeSQL(raw)), params = parameters, to: Copy['to'], pragma = false, byName = false;
    let top = tokens(sql).filter(t => !t.depth);
    let returning: Of<'query'> | undefined, conflict: Conflict | undefined, reshape: Reshape | undefined;
    let checks: Check[] | undefined;
    if (top[0]?.upper === 'CREATE' || top[0]?.upper === 'DROP') {
      const macro = parseMacro(this.engine, sql);
      if (macro) return { statement: params ? bind(macro, params) : macro };
      if (top[0].upper === 'CREATE' && top.some(t => t.upper === 'TABLE'))
        ({ sql, checks } = extractChecks(this.engine, sql));
    }
    if (['INSERT', 'UPDATE', 'DELETE'].includes(top[0]?.upper)) {
      const clause = top.find(t => t.upper === 'RETURNING');
      if (clause) {
        returning = parseStars(this.engine, 'SELECT ' + sql.slice(clause.end) + '\nFROM __affected') as Of<'query'>;
        if (returning.query.body.k !== 'select' || returning.query.body.distinct !== 'none')
          throw new DuckDBError('PARSER', 'Expected a list of RETURNING expressions');
        sql = sql.slice(0, clause.start);
        top = top.slice(0, top.indexOf(clause));
      }
    }
    if (top[0]?.upper === 'PIVOT' || top[0]?.upper === 'UNPIVOT') {
      ({ sql, reshape } = parseReshape(sql));
    } else if (top[0]?.upper === 'COPY') {
      if (this.env.options.externalAccess === false) throw new DuckDBError('READ_ONLY', 'External file access is disabled');
      const copy = parseCopy(sql, params ?? []);
      sql = normalizeSQL(copy.sql);
      params = copy.params;
      to = copy.to;
    } else if (top[0]?.upper === 'PRAGMA') {
      const match = /^pragma\s+table_info\s*\(\s*('(?:''|[^'])*'|[\w.]+)\s*\)$/i.exec(sql);
      if (match) {
        pragma = true;
        const ref = TableRef.parse(match[1].replace(/^'|'$/g, '').replaceAll("''", "'"));
        sql = 'DESCRIBE ' + ref.quoted();
      } else if (/^pragma\s+show_tables$/i.test(sql)) sql = 'SHOW TABLES';
      else unsupported('PRAGMA');
    } else if (top[0]?.upper === 'INSERT') {
      const changes = [];
      if (top[1]?.upper === 'OR' && ['IGNORE', 'REPLACE'].includes(top[2]?.upper)) {
        conflict = top[2].upper === 'IGNORE' ? 'ignore' : 'replace';
        changes.push({ start: top[1].start, end: top[2].end, value: '' });
      }
      const targeted = top.slice(-6).map(t => t.upper).join(' ') === 'ON CONFLICT ( ) DO NOTHING';
      if (targeted || top.slice(-4).map(t => t.upper).join(' ') === 'ON CONFLICT DO NOTHING') {
        if (conflict) throw new DuckDBError('PARSER', 'Choose one conflict clause');
        conflict = targeted ? conflictTarget(sql.slice(top.at(-4)!.end, top.at(-3)!.start)) : 'ignore';
        changes.push({ start: top.at(targeted ? -6 : -4)!.start, end: sql.length, value: '' });
      }
      const i = top.findIndex((t, j) => t.upper === 'BY' && top[j + 1]?.upper === 'NAME');
      if (i > 1 && !top.slice(0, i).some(t => ['SELECT', 'WITH', 'VALUES', 'FROM'].includes(t.upper))) {
        byName = true;
        changes.push({ start: top[i].start, end: top[i + 1].end, value: '' });
      }
      sql = edit(sql, changes);
    }
    let percent = false;
    if (sql.includes('%')) {
      const clauses = tokens(sql).filter(t => !t.depth);
      const end = clauses.findIndex(t => t.upper === 'OFFSET');
      const last = end === -1 ? clauses.length - 1 : end - 1;
      if (clauses[last]?.text === '%' && clauses.slice(0, last).some(t => t.upper === 'LIMIT')) {
        sql = edit(sql, [{ ...clauses[last], value: '' }]);
        percent = true;
      }
    }
    const parsed = parseStars(this.engine, sql);
    if (percent && parsed.k !== 'query') return unsupported('percentage limit on a write');
    const plan = { statement: parsed, returning, pragma, byName, conflict, reshape, checks, percent };
    if (to && parsed.k !== 'query') throw new DuckDBError('PARSER', 'COPY TO expects a query');
    return { ...(params ? bind(plan, params) : plan), to };
  }

  private async resolve(statement: Statement, visiting = new Set<string>()): Promise<Statement> {
    statement = expandMacros(statement, this.catalog.macros);
    const refs = new Set<string>();
    statement = transform(statement, node => {
      if (node.k === 'table' && node.args === null && Array.isArray(node.name) && node.name[0]?.quote !== "'") {
        const name = this.objects.table(node.name);
        refs.add(tableKey(name));
        return { ...node, name };
      }
      return node;
    });
    for (const key of refs) {
      const entry = this.visible.get(key);
      if (entry?.kind !== 'view' || this.loadedViews.has(key)) continue;
      if (visiting.has(key)) throw new DuckDBError('BINDER', 'Recursive view ' + parts(key)[1]);
      visiting.add(key);
      const view = await this.resolve(entry.definition, visiting);
      await this.engine.begin(await this.plan(view));
      visiting.delete(key);
      this.loadedViews.add(key);
    }
    const tables = metadata(this.ctx, statement, this.catalog, this.visible, this.temporary);
    const files = await resolveFiles(this.ctx, tables, this.env.options.externalAccess !== false, this.signal);
    const names = new Names(this.ctx);
    return adapt(names.bind(files), names);
  }

  private async plan(statement: Statement) {
    return checkedArithmetic(promoteDoubles(await this.ctx.state.plan(statement)), this.ctx.state.functions.scalar);
  }

  private frame(plan: LogicalPlan) {
    return new DataFrame({ engine: this.engine, signal: this.signal }, plan);
  }
  async read(statement: Statement | MacroStatement, { reshape, percent }: Pick<Prepared, 'reshape' | 'percent'> = {}): Promise<DataFrame> {
    if (statement.k !== 'query' && statement.k !== 'explain') return unsupported('statement in a read query');
    if (statement.k === 'explain' && statement.statement.k !== 'query') return unsupported('EXPLAIN for writes');
    if (percent && statement.k === 'query') {
      const { limit, offset } = statement.query;
      const numeric = (e: Expr | null) => e?.k === 'value' && e.value.k === 'number' ? Number(e.value.text) : NaN;
      const portion = numeric(limit), skip = offset ? numeric(offset) : 0;
      if (!(portion >= 0 && portion <= 100) || !Number.isSafeInteger(skip) || skip < 0)
        throw new DuckDBError('BINDER', 'Expected a limit between 0% and 100% and a nonnegative integer offset');
      const source = await this.read({ ...statement, query: { ...statement.query, limit: null, offset: null } });
      const known = inputRows(source.plan);
      if (known !== undefined) return source.limit(Math.floor(known * portion / 100), skip);
      // Use a single evaluation for both the cardinality and the returned rows.
      const cached = await source.cache({ signal: this.signal });
      const count = await cached.count({ signal: this.signal });
      return cached.limit(Math.floor(count * portion / 100), skip);
    }
    const input = reshape?.kind === 'pivot' ? pivotSource(statement) : statement;
    const plan = await this.plan(await this.resolve(input));
    if (['ddl','dml','copy','statement'].includes(plan.kind)) return unsupported('writes inside a query');
    const frame = this.frame(plan);
    if (!reshape) return frame;
    const sql = await reshapeSQL(this.ctx, frame, reshape, this.signal);
    return this.read(this.engine.parseOne(sql));
  }
  private async collect(frame: DataFrame): Promise<QueryResult> {
    const columns = columnsOf(frame.schema), rows: Row[] = [];
    for await (const batch of frame.batches()) {
      for (const row of rowsOf<Row>(batch, columns, this.env.options)) rows.push(row);
    }
    return new QueryResult(columns, rows);
  }
  private set(key: string, entry: Entry | undefined, temp = this.temporary.has(key)) {
    const entries = new Map(temp ? this.temporary : this.catalog.entries);
    if (entry) entries.set(key, entry);
    else entries.delete(key);
    if (temp) this.temporary = entries;
    else this.catalog = { ...this.catalog, entries };
  }

  private async validate(entry: Table, name: string, delta?: WriteDelta) {
    checkWrite(entry.table);
    validate(entry.table, name, delta);
    if (!entry.checks?.length) return;
    this.ctx.register('__checked', delta ? new MemTable(entry.table.schema, [delta.batches]) : entry.table);
    for (const check of entry.checks) {
      const query = this.engine.parseOne('SELECT 1 FROM __checked LIMIT 1') as Of<'query'>;
      const body = query.query.body;
      if (body.k !== 'select') throw new DuckDBError('PARSER', 'Expected a SELECT');
      const where: Expr = { k: 'is', expr: check.expr, what: 'FALSE', negated: false };
      const frame = await this.read({ k: 'query', query: { ...query.query, body: { ...body, where } } });
      if (await frame.first()) throw new DuckDBError('CONSTRAINT', `CHECK constraint failed on ${name} (${check.text})`);
    }
  }

  private async create(s: Of<'createTable'> | Of<'createView'>, checks?: Check[]): Promise<QueryResult> {
    const key = tableKey(s.name), [schema, name] = parts(key);
    if (!this.catalog.schemas.has(schema)) throw new DuckDBError('CATALOG', 'Unknown schema ' + schema);
    if (s.temporary && schema !== 'main') return unsupported('schema-qualified temporary tables');
    if (s.ifNotExists && s.orReplace) throw new DuckDBError('PARSER', 'Choose IF NOT EXISTS or OR REPLACE');
    const old = (s.temporary ? this.temporary : this.catalog.entries).get(key);
    if (old && s.ifNotExists) return empty('Count');
    if (old && !s.orReplace) throw new DuckDBError('CATALOG', name + ' already exists');
    if (old && (s.k === 'createView') !== (old.kind === 'view'))
      throw new DuckDBError('CATALOG', 'Cannot replace a different object type');
    const definition = { ...s, temporary: false, orReplace: true, ifNotExists: false };
    const statement = await this.resolve(definition);
    await this.engine.begin(await this.plan(statement));
    const provider = await this.ctx.state.schema(new TableRef(name, schema)).table(name);
    if (!provider) throw new DuckDBError('CATALOG', 'Missing new table ' + name);
    if (definition.k === 'createView') {
      this.set(key, { kind: 'view', definition, schema: provider.schema }, s.temporary);
      return empty('Count');
    }
    if (!(provider instanceof MemTable) || !provider.schema.fields.length) throw new DuckDBError('CATALOG', 'Expected a table with columns');
    const entry = newTable(provider, statement as Of<'createTable'>);
    entry.checks = checks?.map(check => ({ ...check, expr: expandMacros(check.expr, this.catalog.macros) }));
    await this.validate(entry, name);
    this.set(key, entry, s.temporary);
    return definition.query ? changed(rowCount(entry.table), this.env.options) : empty('Count');
  }

  private drop(s: Of<'drop'>) {
    for (const object of s.names) {
      const key = tableKey(object), [, name] = parts(key);
      if (s.object === 'SCHEMA') {
        if (name === 'main') throw new DuckDBError('CATALOG', 'The main schema is required');
        const schemas = new Set(this.catalog.schemas);
        if (!schemas.delete(name) && !s.ifExists) throw new DuckDBError('CATALOG', 'Unknown schema ' + name);
        for (const k of this.catalog.entries.keys()) if (parts(k)[0] === name) {
          if (!s.cascade) throw new DuckDBError('CATALOG', 'Schema still contains tables');
          this.set(k, undefined, false);
        }
        this.catalog = { ...this.catalog, schemas };
      } else {
        if (s.object !== 'VIEW' && s.object !== 'TABLE') return unsupported('DROP ' + s.what);
        const entry = this.visible.get(key);
        if ((entry?.kind === 'scan' ? 'table' : entry?.kind) !== s.object.toLowerCase()) {
          if (s.ifExists) continue;
          throw new DuckDBError('CATALOG', 'Unknown ' + s.object.toLowerCase() + ' ' + name);
        }
        this.set(key, undefined);
      }
    }
    return empty('Success');
  }

  private defaults(s: Of<'insert'> | Of<'update'>): Of<'insert'> | Of<'update'> {
    const target = s.k === 'insert' ? s.table : s.table.relation.k === 'table'
      ? this.objects.table(s.table.relation.name) : undefined;
    if (!target) return s;
    const entry = this.visible.get(tableKey(target));
    if (entry?.kind !== 'table') return s;
    const fields = entry.table.schema.fields;
    const index = (id: Ident) => fields.findIndex(f => fold(f.name) === fold(id.value));
    const fallback = (i: number): Expr => {
      const d = entry.definition?.columns[i]?.options.find(o => o.k === 'default');
      return d?.k === 'default' ? d.expr : { k: 'value', value: { k: 'null' } };
    };
    const assignment = (e: Expr, i: number): Expr => {
      if (e.k === 'ident' && !e.id.quote && nameOf(e.id) === 'default') e = fallback(i);
      // BOOLEAN needs an integer intermediary before the planner can bind
      // an assignment to the decimal storage used for HUGEINT.
      return fields[i] && wideInteger(fields[i].type) ? cast(e, 'HUGEINT') : e;
    };
    if (s.k === 'update') {
      return { ...s, assignments: s.assignments.map(a => a.tuple ? a :
        { ...a, value: assignment(a.value, index((a.target as readonly Ident[]).at(-1)!)) }) };
    }
    if (s.defaultValues) {
      const q = this.engine.parseOne('VALUES (NULL)') as Of<'query'>;
      const row = fields.map((_, i) => assignment(fallback(i), i));
      return { ...s, defaultValues: false, source: { ...q.query, body: { k: 'values', rows: [row], explicitRow: false } } };
    }
    if (s.source?.body.k !== 'values') return s;
    const body = s.source.body;
    const positions = s.columns.map(column => index(column[0]));
    const rows = body.rows.map(row => row.map((e, i) => assignment(e, positions[i] ?? i)));
    return { ...s, source: { ...s.source, body: { ...body, rows } } };
  }

  private async insertSource(s: Of<'insert'>, byName?: boolean): Promise<Of<'insert'>> {
    if (!s.source) return s;
    const entry = this.visible.get(tableKey(s.table));
    if (entry?.kind !== 'table') return s;
    const fields = entry.table.schema.fields;
    // A nested VALUES has its own width and row types. Plan the SELECT
    // independently so only its final result receives the destination casts.
    if (!byName && (s.source.body.k === 'values' ||
        (!fields.some(f => wideInteger(f.type)) && !contains(s.source, 'values')))) return s;
    let source = await this.plan({ k: 'query', query: s.source });
    if (byName) s = new Names(this.ctx).bind({ ...s,
      columns: source.schema.toArrow().names().map(n => [ident(n)]) }) as Of<'insert'>;
    const targets = s.columns.length ? s.columns.map(([id]) => fields.find(f => f.name === nameOf(id))) : fields;
    const columns = plans.columnsIn(source.schema).map((col, i) =>
      source.schema.field(i).type.kind === 'Boolean' && targets[i] && wideInteger(targets[i].type)
        ? col.cast(DataType.Int8).alias(col.name) : col);
    if (columns.some(c => c.kind === 'alias')) source = new nodes.Projection(columns, source);
    const input = '__source_' + randomUUID().replaceAll('-', '');
    this.ctx.register(input, this.frame(source));
    const query = this.engine.parseOne('SELECT * FROM ' + input) as Of<'query'>;
    return { ...s, source: query.query };
  }

  private conflictWrite(s: Of<'insert'>) {
    const key = tableKey(s.table), [, name] = parts(key), entry = this.visible.get(key);
    if (entry?.kind !== 'table') throw new DuckDBError('CATALOG', 'Unknown target table ' + name);
    // VALUES inherits target nullability. Check NOT NULL after duplicate rows
    // are skipped and OR REPLACE has filled omitted columns from the original.
    const target = ident('__insert_' + randomUUID().replaceAll('-', ''));
    const schema = new Schema(entry.table.schema.fields.map(field => field.withNullable(true)));
    this.ctx.register(target.value, copyTable(entry.table, [[]], schema));
    return { key, name, alias: ident(name), statement: { ...s, table: [target] } };
  }

  private indexedWrite(s: Of<'update'> | Of<'delete'>) {
    if (s.k === 'delete' && (s.tables.length || s.limit || s.from.length !== 1))
      return unsupported('DELETE with multiple targets or a limit');
    const group = s.k === 'update' ? s.table : s.from[0], target = group.relation;
    if (target.k !== 'table' || target.args || group.joins.length) return unsupported('write target');
    const key = tableKey(target.name), [, name] = parts(key), entry = this.visible.get(key);
    if (entry?.kind !== 'table') throw new DuckDBError('CATALOG', 'Unknown target table ' + name);
    // Keep the original table visible to subqueries, including SELECT * on the same table.
    const source = ident('__target_' + randomUUID().replaceAll('-', ''));
    this.ctx.register(source.value, indexed(entry.table));
    const alias = target.alias ?? { name: ident(name), columns: [] };
    const table = { ...group, relation: { ...target, name: [source], alias } };
    // Plan only the matching rows. An empty assignment list keeps the original
    // values for DELETE and lets the planner bind the target alias in its predicate.
    const statement: Of<'update'> = s.k === 'update' ? { ...s, table }
      : { k: 'update', table, assignments: [], from: [], where: s.where, unsupported: null };
    return { key, name, alias: alias.name, statement };
  }

  private async returning(query: Of<'query'>, schema: Schema, alias: Ident) {
    // Bind before evaluating the write, then supply exactly its affected rows.
    const target = ident('__affected_' + randomUUID().replaceAll('-', ''));
    const table = new MemTable(schema, [[]]);
    this.ctx.register(target.value, table);
    const frame = await this.read(transform(query, node => node.k === 'table' && node.args === null &&
      Array.isArray(node.name) && node.name[0]?.value === '__affected'
      ? { ...node, name: [target], alias: { name: alias, columns: [] } } : node));
    if (nodes.hasSubqueries(frame.plan) || nodes.planSome(frame.plan, node =>
      node.kind === 'aggregate' || node.kind === 'window' || node.kind === 'unnest'))
      throw new DuckDBError('BINDER', 'RETURNING requires scalar expressions over the affected row');
    return { table, frame };
  }

  private async write(s: Of<'insert'> | Of<'update'> | Of<'delete'> | Of<'truncate'>, options: Prepared) {
    const { byName, returning, conflict } = options;
    let target: readonly Ident[] | undefined;
    if (s.k === 'insert') { target = s.table; }
    else if (s.k === 'truncate') { target = s.names[0]; }
    else {
      const relation = s.k === 'update' ? s.table.relation : s.from[0]?.relation;
      if (relation?.k === 'table') { target = relation.name; }
    }
    if (target && this.visible.get(tableKey(target))?.kind === 'scan') {
      throw new DuckDBError('READ_ONLY', 'Registered snapshots are read-only');
    }
    if (s.k === 'truncate') {
      if (s.unsupported) return unsupported(s.unsupported);
      if (s.names.length !== 1) throw new DuckDBError('PARSER', 'TRUNCATE expects one table');
      const key = tableKey(s.names[0]), entry = this.visible.get(key);
      if (entry?.kind !== 'table') throw new DuckDBError('CATALOG', 'Unknown table ' + parts(key)[1]);
      this.set(key, { ...entry, table: copyTable(entry.table, [[]]) });
      return changed(rowCount(entry.table), this.env.options);
    }
    if (s.unsupported) return unsupported(s.unsupported);
    const updated = s.k === 'update' && updatedColumns(s);
    if (s.k === 'insert' || s.k === 'update') s = this.defaults(s);
    const resolved = await this.resolve(s);
    const statement = resolved.k === 'insert' ? await this.insertSource(resolved, byName) : resolved;
    // Subqueries can become joins, which the ordinary table filter cannot represent.
    const matched = statement.k === 'insert' && conflict
      ? this.conflictWrite(statement)
      : (statement.k === 'update' || statement.k === 'delete') && (returning || contains(statement, 'fullQuery'))
        ? this.indexedWrite(statement) : undefined;
    const plan = await this.engine.begin(await this.plan(matched?.statement ?? statement));
    if (plan.kind !== 'dml' || !(plan.target instanceof MemTable)) return unsupported('write target');
    const name = matched?.name ?? plan.table.table;
    const key = matched?.key ?? keyOf(plan.table.schema ?? 'main', name), entry = this.visible.get(key);
    if (entry?.kind !== 'table') throw new DuckDBError('CATALOG', 'Unknown target table');
    // Reuse immutable key sets only if every indexed column keeps its value.
    const base = entry.table;
    const keepKeys = updated && base.constraints.every(c =>
      c.columns.every(i => !updated.has(fold(base.schema.fields[i].name))));
    if (matched || returning || conflict) {
      const bound = bindConflict(entry.table, conflict);
      const output = returning && await this.returning(returning, entry.table.schema, matched?.alias ?? ident(name));
      const batches = await this.frame(plan.input).collect();
      let result: Mutation;
      if (statement.k === 'insert') {
        if (statement.overwrite) return unsupported('OVERWRITE with RETURNING');
        const specified = new Set(statement.columns.map(c => nameOf(c[0])));
        result = insert(entry.table, batches, bound, specified);
      } else result = modify(entry.table, batches, statement.k === 'delete');
      const count = result.affected.reduce((n, batch) => n + batch.numRows, 0);
      if (count) {
        const kind = keepKeys ? 'nonKeyUpdate' : statement.k === 'insert' ? 'append' : undefined;
        const delta: WriteDelta | undefined = result.appended
          ? { kind: 'replace', base, batches: result.affected, appended: result.appended }
          : kind && { kind, base, batches: result.affected };
        await this.validate({ ...entry, table: result.table }, name, delta);
        this.set(key, { ...entry, table: result.table });
      }
      if (!output) return changed(count, this.env.options);
      output.table.partitions[0] = result.affected;
      const rows = await this.collect(output.frame);
      return new QueryResult(rows.columns, rows.rows, count);
    }
    const batches = await this.frame(plan).collect();
    const total = batches.reduce((n, b) => n + Number(b.columns[0].get(0)), 0);
    if (total || plan.op.k === 'overwrite') {
      const kind = keepKeys ? 'nonKeyUpdate' : plan.op.k === 'append' ? 'append' : undefined;
      const delta: WriteDelta | undefined = kind && { kind, base, batches: plan.target.partitions.flatMap((p, i) => keepKeys
        ? p.filter((batch, j) => batch !== base.partitions[i][j]) : p.slice(base.partitions[i].length)) };
      await this.validate({ ...entry, table: plan.target }, plan.table.table, delta);
      this.set(key, { ...entry, table: plan.target });
    }
    return changed(total, this.env.options);
  }

  async run(prepared: Prepared): Promise<QueryResult> {
    const { statement, to, pragma } = prepared;
    const s = statement.k === 'macro' ? statement : this.objects.target(statement);
    this.signal.throwIfAborted();
    switch (s.k) {
      case 'query': case 'explain': {
        const frame = await this.read(s, prepared);
        if (to) return changed(await writeFile(frame, to, this.signal, this.env.path), this.env.options);
        return this.collect(frame);
      }
      case 'createSchema': {
        const name = nameOf(s.name.at(-1)!);
        if (s.name.length !== 1 || name === 'information_schema') return unsupported('schema name');
        if (this.catalog.schemas.has(name)) {
          if (s.ifNotExists) return empty('Count');
          throw new DuckDBError('CATALOG', 'Schema already exists ' + name);
        }
        this.catalog = { ...this.catalog, schemas: new Set([...this.catalog.schemas, name]) };
        return empty('Count');
      }
      case 'macro': {
        const macros = new Map(this.catalog.macros);
        if (s.definition) {
          if (macros.has(s.name) && s.optional) return empty('Count');
          if (macros.has(s.name) && !s.replace) throw new DuckDBError('CATALOG', 'Macro already exists ' + s.name);
          macros.set(s.name, s.definition);
          expandMacros(s.definition.expr, macros, [s.name]);
        } else if (!macros.delete(s.name) && !s.optional) throw new DuckDBError('CATALOG', 'Unknown macro ' + s.name);
        this.catalog = { ...this.catalog, macros };
        return empty(s.definition ? 'Count' : 'Success');
      }
      case 'createTable': case 'createView': return this.create(s, prepared.checks);
      case 'drop': return this.drop(s);
      case 'insert': case 'update': case 'delete': case 'truncate': return this.write(s, prepared);
      case 'showTables': {
        if (s.rest) return unsupported('SHOW TABLES options');
        const names = [...this.visible.keys()].map(parts).filter(([schema]) => schema === 'main').map(([, name]) => name).sort();
        return new QueryResult([{ name: 'name', type: 'VARCHAR', nullable: false }], names.map(name => ({ name })));
      }
      case 'describe': case 'showColumns': {
        const key = tableKey(s.table), entry = this.visible.get(key);
        if (!entry) throw new DuckDBError('CATALOG', 'Unknown table ' + parts(key)[1]);
        return describe(schemaOf(entry), entry.kind === 'table' ? entry : undefined, pragma);
      }
      case 'describeQuery': return describe((await this.read({ k: 'query', query: s.query })).schema);
      default: return unsupported('statement ' + s.k);
    }
  }
}
