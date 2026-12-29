import { randomUUID } from 'node:crypto';
import { DataType, Field, RecordBatch, Schema, Vector } from 'datafusion-typescript';
import { concatBatches } from 'datafusion-typescript/arrow';
import { MemTable } from 'datafusion-typescript/engine';
import { copyTable, keysFor } from './catalog.js';
import { DuckDBError } from './errors.js';
import { fold, tokens } from './sql.js';

export type Conflict = 'ignore' | 'replace' | { target: string[] };
interface BoundConflict { replace: boolean; constraints: MemTable['constraints'] }
export interface Mutation { table: MemTable; affected: RecordBatch[] }

// DuckDB v2.0.1, duckdb_keywords() with keyword_category = 'reserved'.
const reserved = new Set(`all analyse analyze and any array as asc asymmetric both case cast check collate column
constraint create default deferrable desc describe distinct do else end except false fetch for foreign from group
having in initially intersect into lambda lateral leading limit not null offset on only or order pivot pivot_longer
pivot_wider placing primary qualify references returning select show some summarize symmetric table then to trailing
true union unique unpivot using variadic when where window with`.split(/\s+/));

export function conflictTarget(text: string): Conflict {
  const target: string[] = [], items = tokens(text);
  for (const [i, token] of items.entries()) {
    if (i % 2 === 1) {
      if (token.text !== ',') throw new DuckDBError('PARSER', 'Expected a comma in ON CONFLICT');
    } else if (token.kind === 'identifier' && token.text.length > 2) {
      const quote = token.text[0];
      target.push(token.text.slice(1, -1).replaceAll(quote + quote, quote));
    } else if (token.kind === 'word' && !/^\d/.test(token.text) && !reserved.has(fold(token.text))) target.push(token.text);
    else throw new DuckDBError('PARSER', 'Expected a column name in ON CONFLICT');
  }
  if (!target.length) throw new DuckDBError('PARSER', 'ON CONFLICT requires at least one target column');
  return { target };
}

export function bindConflict(table: MemTable, conflict?: Conflict): BoundConflict | undefined {
  if (!conflict) return;
  const { constraints } = table;
  if (!constraints.length) throw new DuckDBError('BINDER', 'Conflict handling requires a UNIQUE or PRIMARY KEY constraint');
  if (conflict === 'replace' && constraints.length > 1)
    throw new DuckDBError('BINDER', 'OR REPLACE requires a single conflict key');
  if (typeof conflict === 'string') return { replace: conflict === 'replace', constraints };

  // A prepared statement can outlive its table. Resolve names against the current schema.
  const columns = new Set(conflict.target.map(name => {
    const index = table.schema.fields.findIndex(field => fold(field.name) === fold(name));
    if (index < 0) throw new DuckDBError('BINDER', 'Unknown ON CONFLICT column ' + name);
    return index;
  }));
  const key = constraints.find(c => c.columns.length === columns.size && c.columns.every(i => columns.has(i)));
  if (!key) throw new DuckDBError('BINDER', 'ON CONFLICT target must match a UNIQUE or PRIMARY KEY constraint');
  // Only this key skips rows. The ordinary table validation enforces every other constraint.
  return { replace: false, constraints: [key] };
}

function combined(table: MemTable): RecordBatch {
  const batches = table.partitions.flat();
  return batches.length ? concatBatches(table.schema, batches) : RecordBatch.empty(table.schema);
}

// Give each original row a position so that a predicate and volatile assignments run just once.
export function indexed(table: MemTable): MemTable {
  const base = combined(table);
  const field = new Field('__row_' + randomUUID().replaceAll('-', ''), DataType.Int64, false);
  const schema = new Schema([...table.schema.fields, field]);
  const index = Vector.from(DataType.Int64, Int32Array.from({ length: base.numRows }, (_, i) => i));
  return new MemTable(schema, [[new RecordBatch(schema, [...base.columns, index])]]);
}

export function modify(table: MemTable, changed: RecordBatch[], remove: boolean): Mutation {
  const before = combined(table), fields = table.schema.fields.length;
  const affected: RecordBatch[] = [], positions = Int32Array.from({ length: before.numRows }, (_, i) => i);
  let next = before.numRows;
  for (const batch of changed) {
    affected.push(new RecordBatch(table.schema, batch.columns.slice(0, fields)));
    for (const id of batch.columns[fields]) positions[Number(id)] = remove ? -1 : next++;
  }
  const result = remove ? before.take(positions.filter(i => i !== -1))
    : concatBatches(table.schema, [before, ...affected]).take(positions);
  return { table: copyTable(table, [[result]]), affected };
}

export function insert(table: MemTable, input: RecordBatch[], conflict?: BoundConflict, specified?: Set<string>): Mutation {
  if (!conflict) {
    const batches = input.map(b => b.withSchema(table.schema));
    return { table: copyTable(table, [[...table.partitions.flat(), ...batches]]), affected: batches };
  }

  const before = combined(table);
  const indexes = conflict.constraints.map(c => {
    const index = new Map<string, number>(), key = keysFor(before, c.columns);
    for (let i = 0; i < before.numRows; i++) {
      const value = key(i);
      if (value !== null) index.set(value, i);
    }
    return index;
  });
  const added: RecordBatch[] = [], retained = conflict.replace ? new Uint8Array(before.numRows).fill(1) : undefined;
  for (const batch of input) {
    const keys = conflict.constraints.map(c => keysFor(batch, c.columns));
    const accepted: number[] = [], original: number[] = [];
    for (let i = 0; i < batch.numRows; i++) {
      const values = keys.map(key => key(i));
      const row = values.map((v, j) => v === null ? undefined : indexes[j].get(v)).find(r => r !== undefined);
      if (row !== undefined && (!conflict.replace || row < 0)) continue;
      if (row !== undefined && retained) retained[row] = 0;
      values.forEach((v, j) => { if (v !== null) indexes[j].set(v, -1); });
      accepted.push(i);
      original.push(row ?? -1);
    }
    if (!accepted.length) continue;
    const incoming = batch.take(Int32Array.from(accepted)).withSchema(table.schema);
    if (specified?.size && original.some(i => i >= 0)) {
      const all = concatBatches(table.schema, [before, incoming]);
      const indices = Int32Array.from(original, (id, i) => id < 0 ? before.numRows + i : id);
      added.push(new RecordBatch(table.schema, incoming.columns.map((column, i) =>
        specified.has(table.schema.fields[i].name) ? column : all.columns[i].take(indices))));
    } else added.push(incoming);
  }
  const remaining = retained
    ? [before.take(Int32Array.from({ length: before.numRows }, (_, i) => i).filter(i => retained[i] === 1))]
    : table.partitions.flat();
  return { table: copyTable(table, [[...remaining, ...added]]), affected: added };
}
