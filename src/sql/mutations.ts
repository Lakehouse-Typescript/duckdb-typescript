import { randomUUID } from 'node:crypto';
import { DataType, Field, RecordBatch, Schema, Vector } from 'datafusion-typescript';
import { concatBatches } from 'datafusion-typescript/arrow';
import { MemTable } from 'datafusion-typescript/engine';
import { copyTable, keyIndex, keysFor, type UniqueValue } from '../catalog.js';
import { DuckDBError } from '../errors.js';
import { fold, tokens, type Ident, type Of } from '../sql.js';

export type Conflict = 'ignore' | 'replace' | { target: string[] };
interface BoundConflict { replace: boolean; constraints: MemTable['constraints'] }
export interface Mutation { table: MemTable; affected: RecordBatch[]; appended?: RecordBatch[] }

export function updatedColumns(statement: Of<'update'>): Set<string> {
  const columns = new Set<string>();
  for (const assignment of statement.assignments) {
    if (assignment.tuple) throw new DuckDBError('UNSUPPORTED', 'Tuple assignments are unsupported');
    const target = assignment.target as readonly Ident[];
    if (target.length !== 1) throw new DuckDBError('PARSER', 'Expected an unqualified column in UPDATE SET');
    const name = fold(target[0].value);
    if (columns.has(name)) throw new DuckDBError('BINDER', 'Multiple assignments to column ' + target[0].value);
    columns.add(name);
  }
  return columns;
}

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
  if (!changed.some(batch => batch.numRows)) return { table, affected: [] };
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

function skipConflicts(table: MemTable, input: RecordBatch[], constraints: MemTable['constraints']) {
  const keys = constraints.map(c => ({ stored: keyIndex(table, c), seen: new Set<UniqueValue>() }));
  const added: RecordBatch[] = [];
  for (const batch of input) {
    const read = constraints.map(c => keysFor(batch, c.columns));
    const accepted: number[] = [];
    rows: for (let i = 0; i < batch.numRows; i++) {
      // Resolve duplicates within the input before checking stored keys. A row
      // skipped by one constraint can still be the first occurrence of another.
      let exists = false;
      for (let j = 0; j < keys.length; j++) {
        const value = read[j](i);
        if (value === null) continue;
        const { seen, stored } = keys[j];
        if (seen.has(value)) continue rows;
        seen.add(value);
        exists ||= stored.has(value);
      }
      if (!exists) accepted.push(i);
    }
    if (accepted.length) added.push(accepted.length === batch.numRows ? batch : batch.take(Int32Array.from(accepted)));
  }
  return added;
}

export function insert(table: MemTable, input: RecordBatch[], conflict?: BoundConflict, specified?: Set<string>): Mutation {
  if (!conflict?.replace) {
    const kept = conflict ? skipConflicts(table, input, conflict.constraints) : input;
    if (!kept.length) return { table, affected: [] };
    const batches = kept.map(b => b.withSchema(table.schema));
    return { table: copyTable(table, [[...table.partitions.flat(), ...batches]]), affected: batches };
  }

  return replace(table, input, conflict.constraints[0], specified);
}

interface Edits { rows: number[]; incoming: number[] }

function replace(table: MemTable, input: RecordBatch[], key: MemTable['constraints'][number],
  specified?: Set<string>): Mutation {
  const index = keyIndex(table, key), seen = new Set<UniqueValue>();
  const batches = table.partitions.flat();
  const ends: number[] = [];
  let total = 0;
  for (const batch of batches) ends.push(total += batch.numRows);
  const edits = new Map<number, Edits>(), fresh: number[] = [];
  const accepted: RecordBatch[] = [];
  let count = 0;
  for (const batch of input) {
    const read = keysFor(batch, key.columns), keep: number[] = [];
    for (let row = 0; row < batch.numRows; row++) {
      const value = read(row);
      if (value !== null) {
        if (seen.has(value)) continue;
        seen.add(value);
      }
      const position = value === null ? undefined : index.position(value);
      if (position === undefined) fresh.push(count);
      else {
        let lo = 0, hi = ends.length;
        while (lo < hi) {
          const mid = (lo + hi) >>> 1;
          if (position < ends[mid]) hi = mid;
          else lo = mid + 1;
        }
        let group = edits.get(lo);
        if (!group) edits.set(lo, group = { rows: [], incoming: [] });
        group.rows.push(position - (ends[lo - 1] ?? 0));
        group.incoming.push(count);
      }
      keep.push(row);
      count++;
    }
    if (keep.length) accepted.push((keep.length === batch.numRows ? batch : batch.take(Int32Array.from(keep))).withSchema(table.schema));
  }
  if (!count) return { table, affected: [] };
  if (!edits.size) return { table: copyTable(table, [[...batches, ...accepted]]), affected: accepted, appended: accepted };

  let incoming = accepted.length === 1 ? accepted[0] : concatBatches(table.schema, accepted);
  if (specified?.size && specified.size < table.schema.fields.length) {
    // Omitted fields inherit the matched row. New rows retain their defaults.
    const source = [incoming], picks = Int32Array.from({ length: count }, (_, i) => i);
    let next = count;
    for (const [i, group] of edits) {
      source.push(batches[i].take(Int32Array.from(group.rows)));
      for (const row of group.incoming) picks[row] = next++;
    }
    const values = concatBatches(table.schema, source);
    incoming = new RecordBatch(table.schema, incoming.columns.map((column, i) =>
      specified.has(table.schema.fields[i].name) ? column : values.columns[i].take(picks)));
  }
  for (const [i, group] of edits) {
    const before = batches[i], changes = incoming.take(Int32Array.from(group.incoming));
    const picks = Int32Array.from({ length: before.numRows }, (_, j) => j);
    for (let j = 0; j < group.rows.length; j++) picks[group.rows[j]] = before.numRows + j;
    batches[i] = concatBatches(table.schema, [before, changes]).take(picks);
  }
  const appended = fresh.length ? [incoming.take(Int32Array.from(fresh))] : [];
  return { table: copyTable(table, [[...batches, ...appended]]), affected: [incoming], appended };
}
