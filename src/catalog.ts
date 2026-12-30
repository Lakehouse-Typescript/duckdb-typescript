import { DataType, Schema, type RecordBatch } from 'datafusion-typescript';
import { MemTable, nodes, type LogicalExpr, type TableProvider } from 'datafusion-typescript/engine';
import { vectorValues } from 'datafusion-typescript/arrow';
import { DuckDBError } from './errors.js';
import { checkRange, wideInteger } from './hugeint.js';
import type { Check, Macro } from './definitions.js';
import { fold, nameOf, type Ident, type Of } from './sql.js';

export interface Table {
  kind: 'table';
  table: MemTable;
  definition?: Of<'createTable'>;
  checks?: Check[];
}
export interface View {
  kind: 'view';
  definition: Of<'createView'>;
  schema: Schema;
}
export interface ExternalTable {
  kind: 'scan';
  provider: TableProvider;
  definition?: never;
}
export type Entry = Table | View | ExternalTable;
export type Entries = Map<string, Entry>;
export interface Catalog {
  schemas: Set<string>;
  entries: Entries;
  macros: Map<string, Macro>;
}
export const fresh = (): Catalog => ({ schemas: new Set(['main']), entries: new Map(), macros: new Map() });
export const keyOf = (schema: string, name: string) => JSON.stringify([schema, name]);
export const parts = (key: string): [string, string] => JSON.parse(key);
export function tableKey(name: readonly Ident[]): string {
  if (!name.length || name.length > 3 || (name.length === 3 && nameOf(name[0]) !== 'memory'))
    throw new DuckDBError('CATALOG', 'Expected a table name in the current database');
  return keyOf(name.length > 1 ? nameOf(name.at(-2)!) : 'main', nameOf(name.at(-1)!));
}
export function schemaOf(entry: Entry) {
  if (entry.kind === 'view') { return entry.schema; }
  return entry.kind === 'scan' ? entry.provider.schema : entry.table.schema;
}
export function rowCount(table: MemTable): number {
  return table.partitions.reduce((count, p) => p.reduce((n, b) => n + b.numRows, count), 0);
}

export function copyTable(source: MemTable, batches = source.partitions, schema = source.schema): MemTable {
  const defaults: Record<string, LogicalExpr> = Object.create(null);
  for (const { name, type } of schema.fields) {
    const value = source.columnDefault(name);
    if (!value) continue;
    // Omitted columns use the stored default directly at bind time.
    defaults[name] = wideInteger(type) &&
      new nodes.Projection([value], new nodes.EmptyRelation(false)).schema.field(0).type.kind === 'Boolean'
      ? value.cast(DataType.Int8) : value;
  }
  // A writer replaces partition arrays. Batches are immutable and stay shared with readers.
  return new MemTable(schema, batches, { constraints: source.constraints, defaults });
}

export function newTable(source: MemTable, definition: Of<'createTable'>): Table {
  const keys = source.constraints.filter(c => c.kind === 'primaryKey');
  if (keys.length > 1) throw new DuckDBError('CONSTRAINT', 'A table can have one primary key');
  const fields = source.schema.fields.map((f, i) => f.withNullable(
    !keys[0]?.columns.includes(i) && (definition.query !== null || f.nullable)));
  const schema = new Schema(fields);
  if (new Set(schema.names().map(fold)).size !== fields.length)
    throw new DuckDBError('CATALOG', 'Duplicate column name');
  const table = copyTable(source, source.partitions.map(p => p.map(b => b.withSchema(schema))), schema);
  return { kind: 'table', table, definition: definition.query ? undefined : definition };
}

function keyPart(v: unknown): unknown {
  if (typeof v === 'bigint' || typeof v === 'number') return String(v);
  if (v instanceof Uint8Array) return Buffer.from(v).toString('base64');
  if (v instanceof Map) return Array.from(v, ([k, x]) => [keyPart(k), keyPart(x)]);
  if (Array.isArray(v)) return v.map(keyPart);
  if (v && typeof v === 'object') return Object.values(v).map(keyPart);
  return v;
}

export type UniqueValue = string | number | bigint | boolean;
export function keysFor(batch: RecordBatch, indices: readonly number[]) {
  const columns = indices.map(i => vectorValues(batch.columns[i], { integers: 'bigint', dates: 'string' }));
  // A column has a fixed type. Primitive values already compare by value in
  // a Map and need no tuple allocation or decimal string for each input row.
  if (columns.length === 1) {
    const [values] = columns;
    return (row: number): UniqueValue | null => {
      const value = values[row];
      if (value === null || typeof value === 'number' || typeof value === 'bigint' ||
          typeof value === 'string' || typeof value === 'boolean') return value;
      return JSON.stringify(keyPart(value));
    };
  }
  return (row: number) => columns.some(col => col[row] === null) ? null :
    JSON.stringify(columns.map(col => keyPart(col[row])));
}

// Positions follow the table's scan order. Immutable layers let a small append
// keep the old index and let a replacement find just the batches it touches.
class KeyIndex {
  constructor(private readonly layers: readonly ReadonlyMap<UniqueValue, number>[] = []) {}
  position(key: UniqueValue) {
    for (const layer of this.layers) {
      const position = layer.get(key);
      if (position !== undefined) return position;
    }
    return undefined;
  }
  has(key: UniqueValue) { return this.position(key) !== undefined; }
  append(added: Map<UniqueValue, number>) {
    if (!added.size) return this;
    let i = 0;
    while (i < this.layers.length && this.layers[i].size <= 2 * added.size) {
      for (const [key, position] of this.layers[i++]) added.set(key, position);
    }
    return new KeyIndex([added, ...this.layers.slice(i)]);
  }
}
const indexes = new WeakMap<MemTable, KeyIndex[]>();
export function keyIndex(table: MemTable, constraint: MemTable['constraints'][number]) {
  const keys = indexes.get(table) ?? validate(table, 'table');
  return keys[table.constraints.indexOf(constraint)];
}

export type WriteDelta = { base: MemTable; batches: RecordBatch[] } & (
  { kind: 'append' | 'nonKeyUpdate' } | { kind: 'replace'; appended: RecordBatch[] }
);
export function validate(table: MemTable, name: string, delta?: WriteDelta): KeyIndex[] {
  // A multi-partition sink can append to an earlier partition. Rebuild its
  // positions rather than assuming every new row follows all existing rows.
  const previous = delta && !(delta.kind === 'append' && table.partitions.length > 1)
    ? indexes.get(delta.base) : undefined;
  const changed = delta && previous ? delta.batches : table.partitions.flat();
  for (const batch of changed) {
    for (const [i, field] of table.schema.fields.entries()) {
      if (!field.nullable && batch.columns[i].nullCount)
        throw new DuckDBError('CONSTRAINT', `NOT NULL constraint failed on ${name}.${field.name}`);
    }
  }
  // Replaced rows retain the position and key used to find them. A nullable
  // unique key never matches, so those rows always belong to the append.
  let added = changed;
  if (previous && delta?.kind === 'nonKeyUpdate') added = [];
  if (previous && delta?.kind === 'replace') added = delta.appended;
  const seen = table.constraints.map(() => new Map<UniqueValue, number>());
  let start = delta && previous && added.length && seen.length ? rowCount(delta.base) : 0;
  for (const batch of added) {
    for (const [k, constraint] of table.constraints.entries()) {
      const getKey = keysFor(batch, constraint.columns);
      for (let i = 0; i < batch.numRows; i++) {
        const key = getKey(i);
        if (key === null) continue;
        if (seen[k].has(key) || previous?.[k].has(key)) {
          const names = constraint.columns.map(j => table.schema.fields[j].name);
          throw new DuckDBError('CONSTRAINT', `Duplicate key for ${name} (${names.join(', ')})`);
        }
        seen[k].set(key, start + i);
      }
    }
    start += batch.numRows;
  }
  const keys = seen.map((entries, k) => (previous?.[k] ?? new KeyIndex()).append(entries));
  indexes.set(table, keys);
  return keys;
}

// Writers share immutable batches. Check each batch once, before publication,
// and keep older snapshots available for repair.
const checkedBatches = new WeakSet<RecordBatch>();
export function checkWrite(table: MemTable) {
  for (const partition of table.partitions) {
    for (const batch of partition) {
      if (checkedBatches.has(batch)) continue;
      for (const column of batch.columns) checkRange(column);
      checkedBatches.add(batch);
    }
  }
}

export function fromBatches(schema: Schema, batches: RecordBatch[]): Table {
  const table = new MemTable(schema, [batches]);
  checkWrite(table);
  return { kind: 'table', table };
}

export function mergeCatalog(base: Catalog, next: Catalog, current: Catalog): Catalog {
  if (current === base) return next;
  const combined = { schemas: new Set(current.schemas), entries: new Map(current.entries), macros: new Map(current.macros) };
  const conflict = (name: string): never => {
    throw new DuckDBError('CONFLICT', `Concurrent change to ${name}. Retry the transaction`);
  };
  for (const name of new Set([...base.macros.keys(), ...next.macros.keys()])) {
    const macro = next.macros.get(name);
    if (base.macros.get(name) === macro) continue;
    if (base.macros.get(name) !== current.macros.get(name)) conflict(name);
    if (macro) combined.macros.set(name, macro);
    else combined.macros.delete(name);
  }
  for (const name of new Set([...base.schemas, ...next.schemas])) {
    if (base.schemas.has(name) === next.schemas.has(name)) continue;
    if (base.schemas.has(name) !== current.schemas.has(name)) conflict(name);
    if (next.schemas.has(name)) combined.schemas.add(name);
    else {
      for (const [key, entry] of current.entries)
        if (parts(key)[0] === name && base.entries.get(key) !== entry) conflict(name);
      combined.schemas.delete(name);
    }
  }
  for (const key of new Set([...base.entries.keys(), ...next.entries.keys()])) {
    if (base.entries.get(key) === next.entries.get(key)) continue;
    const [schema, name] = parts(key), entry = next.entries.get(key);
    if (base.entries.get(key) !== current.entries.get(key) || (entry && !combined.schemas.has(schema)))
      conflict(schema + '.' + name);
    if (entry) combined.entries.set(key, entry);
    else combined.entries.delete(key);
  }
  // Concurrent CREATEs can have distinct spellings for one SQL identifier.
  if (new Set(Array.from(combined.schemas, fold)).size !== combined.schemas.size) conflict('schema');
  const names = new Set<string>();
  for (const key of combined.entries.keys()) {
    const [schema, name] = parts(key), normalized = keyOf(fold(schema), fold(name));
    if (names.has(normalized)) conflict(schema + '.' + name);
    names.add(normalized);
  }
  return combined;
}
