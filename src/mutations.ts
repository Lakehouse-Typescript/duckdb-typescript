import { randomUUID } from 'node:crypto';
import { DataType, Field, RecordBatch, Schema, Vector } from 'datafusion-typescript';
import { concatBatches } from 'datafusion-typescript/arrow';
import { MemTable } from 'datafusion-typescript/engine';
import { copyTable, keysFor } from './catalog.js';
import { DuckDBError } from './errors.js';

export type Conflict = 'ignore' | 'replace';
export interface Mutation { table: MemTable; affected: RecordBatch[] }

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

export function insert(table: MemTable, input: RecordBatch[], conflict?: Conflict, specified?: Set<string>): Mutation {
  const batches = input.map(b => b.withSchema(table.schema));
  if (!conflict) return { table: copyTable(table, [[...table.partitions.flat(), ...batches]]), affected: batches };
  if (!table.constraints.length) throw new DuckDBError('BINDER', 'Conflict handling requires a UNIQUE or PRIMARY KEY constraint');
  if (conflict === 'replace' && table.constraints.length > 1)
    throw new DuckDBError('BINDER', 'OR REPLACE requires a single conflict key');

  const before = combined(table);
  const indexes = table.constraints.map(c => {
    const index = new Map<string, number>(), key = keysFor(before, c.columns);
    for (let i = 0; i < before.numRows; i++) {
      const value = key(i);
      if (value !== null) index.set(value, i);
    }
    return index;
  });
  const added: RecordBatch[] = [], retained = new Uint8Array(before.numRows).fill(1);
  for (const batch of batches) {
    const keys = table.constraints.map(c => keysFor(batch, c.columns));
    const accepted: number[] = [], original: number[] = [];
    for (let i = 0; i < batch.numRows; i++) {
      const values = keys.map(key => key(i));
      const row = values.map((v, j) => v === null ? undefined : indexes[j].get(v)).find(r => r !== undefined);
      if (row !== undefined && (conflict === 'ignore' || row < 0)) continue;
      if (row !== undefined) retained[row] = 0;
      values.forEach((v, j) => { if (v !== null) indexes[j].set(v, -1); });
      accepted.push(i);
      original.push(row ?? -1);
    }
    if (!accepted.length) continue;
    const incoming = batch.take(Int32Array.from(accepted));
    if (specified?.size && original.some(i => i >= 0)) {
      const all = concatBatches(table.schema, [before, incoming]);
      const indices = Int32Array.from(original, (id, i) => id < 0 ? before.numRows + i : id);
      added.push(new RecordBatch(table.schema, incoming.columns.map((column, i) =>
        specified.has(table.schema.fields[i].name) ? column : all.columns[i].take(indices))));
    } else added.push(incoming);
  }
  const remaining = before.take(Int32Array.from({ length: before.numRows }, (_, i) => i).filter(i => retained[i] === 1));
  return { table: copyTable(table, [[remaining, ...added]]), affected: added };
}
