import { DataType as D, Field, RecordBatch, Schema, Vector, type DataType } from 'datafusion-typescript';
import { vectorOf } from 'datafusion-typescript/arrow';
import { StreamingTableExec, type LogicalExpr, type TableProvider } from 'datafusion-typescript/engine';
import type { DeltaType } from 'delta-typescript';
import type { DeepReadonly, IcebergType } from 'iceberg-typescript';
import { DuckDBError } from '../errors.js';

type Format = 'iceberg' | 'delta';
type Type = DeepReadonly<IcebergType> | DeltaType;
type Value = boolean | string | number | bigint;
type Comparison = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';
type Predicate =
  | { op: 'and' | 'or'; predicates: Predicate[] }
  | { op: 'is-null' | 'not-null'; column: string }
  | { op: 'in'; column: string; values: Value[] }
  | { op: Comparison; column: string; value: Value };
interface Read {
  columns: string[];
  where?: Predicate;
  limit?: number;
  signal?: AbortSignal;
}
type Rows = AsyncIterable<Record<string, unknown>>;

function arrowType(type: Type, format: Format): DataType {
  if (typeof type !== 'string') {
    switch (type.type) {
      case 'struct': return D.Struct(type.fields.map(field => new Field(field.name,
        arrowType(field.type, format), 'nullable' in field ? field.nullable : !field.required)));
      case 'array': return D.List(new Field('item', arrowType(type.elementType, format), type.containsNull));
      case 'list': return D.List(new Field('item', arrowType(type.element, format), !type['element-required']));
      case 'map': return 'keyType' in type
        ? D.Map(arrowType(type.keyType, format), arrowType(type.valueType, format))
        : D.Map(arrowType(type.key, format), arrowType(type.value, format));
    }
  }
  switch (type) {
    case 'void': case 'unknown': return D.Null;
    case 'boolean': return D.Boolean;
    case 'byte': return D.Int8;
    case 'short': return D.Int16;
    case 'integer': case 'int': return D.Int32;
    case 'long': return D.Int64;
    case 'float': return D.Float32;
    case 'double': return D.Float64;
    case 'string': case 'uuid': return D.Utf8;
    case 'binary': return D.Binary;
    case 'date': return D.Date32;
    case 'time': return D.Time64('Microsecond');
    case 'timestamp_ntz': return D.Timestamp('Microsecond');
    case 'timestamp': return D.Timestamp('Microsecond', format === 'delta' ? 'UTC' : null);
    case 'timestamptz': return D.Timestamp('Microsecond', 'UTC');
    case 'timestamp_ns': return D.Timestamp('Nanosecond');
    case 'timestamptz_ns': return D.Timestamp('Nanosecond', 'UTC');
  }
  const decimal = /^decimal\((\d+),\s*(\d+)\)$/.exec(type);
  if (decimal) return D.Decimal128(Number(decimal[1]), Number(decimal[2]));
  const fixed = /^fixed\[(\d+)\]$/.exec(type);
  if (fixed) return D.FixedSizeBinary(Number(fixed[1]));
  throw new DuckDBError('UNSUPPORTED', 'Unsupported ' + format + ' type ' + type);
}

// Preserve integer time units even inside nested fields. JavaScript Date would lose sub-millisecond digits.
function vector(type: DataType, values: unknown[], format: Format | 'snapshot'): Vector {
  if (type.kind === 'Timestamp' || type.kind === 'Time64' || (type.kind === 'Date32' && format !== 'delta'))
    return Vector.from(type, values as (number | bigint | null)[]);
  if (type.kind === 'Struct' || type.kind === 'List' || type.kind === 'Map') {
    const validity = values.some(v => v == null) ? Uint8Array.from(values, v => Number(v != null)) : null;
    if (type.kind === 'Struct') {
      const fields = type.fields.map(field => vector(field.type, values.map(row =>
        row == null ? null : (row as Record<string, unknown>)[field.name]), format));
      return Vector.struct(type, fields, values.length, validity);
    }
    const items: unknown[] = [], offsets = new Int32Array(values.length + 1);
    for (const [i, value] of values.entries()) {
      if (value != null) {
        if (type.kind === 'List') for (const item of value as unknown[]) items.push(item);
        else for (const [key, item] of value as Map<unknown, unknown>) items.push({ key, value: item });
      }
      offsets[i + 1] = items.length;
    }
    return Vector.list(type, offsets, vector(type.kind === 'Map' ? type.entries.type : type.item.type, items, format), validity);
  }
  return vectorOf(type, values);
}

const comparisons = new Map<string, [Comparison, Comparison]>([
  ['=', ['eq', 'eq']], ['!=', ['neq', 'neq']], ['<', ['lt', 'gt']], ['<=', ['lte', 'gte']],
  ['>', ['gt', 'lt']], ['>=', ['gte', 'lte']],
]);

// Only push literals with the same ordering in the source and in SQL.
function literal(type: Type, expr: LogicalExpr, format: Format): Value | undefined {
  if (expr.kind !== 'literal') return;
  const { value } = expr.value;
  if (type === 'string' && typeof value === 'string') return value;
  if (type === 'boolean' && typeof value === 'boolean') return value;
  if (typeof value !== 'number' && typeof value !== 'bigint') return;
  if (type === 'date' && expr.value.type.kind === 'Date32' && typeof value === 'number') {
    if (format === 'iceberg') return value;
    const date = new Date(value * 86400000);
    if (date.getUTCFullYear() >= 1 && date.getUTCFullYear() <= 9999) return date.toISOString().slice(0, 10);
    return;
  }
  if (!/^Int(8|16|32|64)$/.test(expr.value.type.kind)) return;
  const bits = type === 'long' ? 64 : type === 'integer' || type === 'int' ? 32 : type === 'short' ? 16 : type === 'byte' ? 8 : 0;
  if (!bits || BigInt.asIntN(bits, BigInt(value)) !== BigInt(value)) return;
  return bits === 64 ? BigInt(value) : Number(value);
}

function predicate(expr: LogicalExpr, types: ReadonlyMap<string, Type>, format: Format): Predicate | undefined {
  if (expr.kind === 'binary') {
    if (expr.op === 'AND' || expr.op === 'OR') {
      const left = predicate(expr.left, types, format), right = predicate(expr.right, types, format);
      if (left && right) return { op: expr.op === 'AND' ? 'and' : 'or', predicates: [left, right] };
      return;
    }
    const ops = comparisons.get(expr.op);
    if (!ops) return;
    const reversed = expr.right.kind === 'column';
    const field = reversed ? expr.right : expr.left;
    if (field.kind !== 'column') return;
    const type = types.get(field.name);
    if (!type) return;
    const value = literal(type, reversed ? expr.left : expr.right, format);
    if (value !== undefined) return { op: ops[Number(reversed)], column: field.name, value };
  }
  if (expr.kind === 'unary' && expr.expr.kind === 'column' && (expr.op === 'isNull' || expr.op === 'isNotNull')) {
    const column = expr.expr.name;
    if (typeof types.get(column) === 'string') return { op: expr.op === 'isNull' ? 'is-null' : 'not-null', column };
  }
  if (expr.kind === 'inList' && !expr.negated && expr.expr.kind === 'column') {
    const column = expr.expr.name, type = types.get(column);
    if (!type) return;
    const values = expr.list.map(v => literal(type, v, format));
    if (values.length && values.every(v => v !== undefined)) return { op: 'in', column, values };
  }
  return undefined;
}

function provider(format: Format, fields: readonly { name: string; type: Type; nullable: boolean }[],
  read: (options: Read) => Rows): TableProvider {
  const schema = new Schema(fields.map(f => new Field(f.name, arrowType(f.type, format), f.nullable)));
  const types = new Map(fields.filter(f => format === 'delta' || !f.name.includes('.')).map(f => [f.name, f.type]));
  return projectedTable(schema, f => predicate(f, types, format), (columns, predicates, limit, signal) => {
    const where: Predicate | undefined = predicates.length > 1 ? { op: 'and', predicates } : predicates[0];
    return read({ columns, where, limit, signal });
  }, format);
}

export function projectedTable<P>(schema: Schema, predicateOf: (expr: LogicalExpr) => P | undefined,
  read: (columns: string[], filters: P[], limit?: number, signal?: AbortSignal) => Rows,
  format: Format | 'snapshot' = 'snapshot'): TableProvider {
  return {
    schema,
    // Keep the SQL check for null semantics, especially on Iceberg inequality predicates.
    supportsFilters: filters => filters.map(f => predicateOf(f) !== undefined ? 'inexact' : 'unsupported'),
    async scan(_, { projection, filters, limit }) {
      const output = projection === null ? schema : schema.project(projection);
      const predicates = filters.map(predicateOf).filter((p): p is P => p !== undefined);
      const columns = output.names();
      return new StreamingTableExec(output, [{
        schema: output,
        async *open(ctx) {
          const signal = ctx.signal ?? undefined;
          signal?.throwIfAborted();
          if (limit === 0) { return; }
          const rows = read(columns, predicates, limit ?? undefined, signal);
          const batchSize = Math.min(ctx.batchSize, limit ?? Infinity, 4096);
          const buffer: Record<string, unknown>[] = [];
          const batch = () => new RecordBatch(output, output.fields.map(f =>
            vector(f.type, buffer.map(row => row[f.name]), format)), buffer.length);
          let remaining = limit ?? Infinity;
          for await (const row of rows) {
            signal?.throwIfAborted();
            buffer.push(row);
            if (--remaining === 0) { break; }
            if (buffer.length === batchSize) {
              yield batch();
              buffer.length = 0;
            }
          }
          if (buffer.length) yield batch();
        },
      }], { fetch: limit });
    },
  };
}

function missing(name: string, cause: unknown): never {
  if (cause instanceof Error && 'code' in cause && cause.code === 'ERR_MODULE_NOT_FOUND' &&
      cause.message.includes("'" + name + "'"))
    throw new DuckDBError('UNSUPPORTED', 'Install ' + name + ' to query these tables', cause);
  throw cause;
}

export async function lakeTable(format: Format, path: string, options: Map<string, string>): Promise<TableProvider> {
  const [key, value = ''] = options.entries().next().value ?? [];
  if (options.size > 1) throw new DuckDBError('BINDER', 'Choose one snapshot selector');
  const byId = key === 'version' || (format === 'iceberg' && (key === 'snapshot_from_id' || key === 'snapshot_id'));
  const byTime = key === 'timestamp' || (format === 'iceberg' && key === 'snapshot_from_timestamp');
  if (key && !byId && !byTime) throw new DuckDBError('BINDER', 'Unknown ' + format + ' scan option ' + key);
  if (byId && !/^\d+$/.test(value)) throw new DuckDBError('BINDER', 'Expected a nonnegative integer for ' + key);
  const id = byId ? BigInt(value) : undefined;
  // An unzoned SQL TIMESTAMP is in UTC, independent of the host timezone.
  const unzoned = /^\d{4}-\d\d-\d\d[ T]\d\d:\d\d(?::\d\d(?:\.\d+)?)?$/.test(value);
  const timestamp = byTime ? new Date(unzoned ? value.replace(' ', 'T') + 'Z' : value) : undefined;
  if (timestamp && !Number.isFinite(timestamp.getTime())) throw new DuckDBError('BINDER', 'Invalid snapshot timestamp');
  if (format === 'delta') {
    const { DeltaTable } = await import('delta-typescript').catch(e => missing('delta-typescript', e));
    const table = await DeltaTable.open(path, { version: id, timestamp });
    return provider(format, table.schema.fields, options => table.scan(options));
  }
  const { LocalTable, IcebergTable } = await import('iceberg-typescript/table').catch(e => missing('iceberg-typescript', e));
  const { selectSnapshot, schemaFor } = await import('iceberg-typescript/metadata');
  const table = /\.metadata\.json(?:\.gz)?$/i.test(path)
    ? await IcebergTable.fromMetadata(path) : await LocalTable.open(path);
  const selection = { snapshotId: id, asOf: timestamp };
  const snapshot = selectSnapshot(table.metadata, selection);
  const schema = key && snapshot ? schemaFor(table.metadata, snapshot['schema-id']) : table.schema;
  const fields = schema.fields.map(f => ({ name: f.name, type: f.type, nullable: !f.required }));
  return provider(format, fields, options => table.scan({
    ...selection, ...options, columns: options.columns.map(name => [name]),
  }));
}
