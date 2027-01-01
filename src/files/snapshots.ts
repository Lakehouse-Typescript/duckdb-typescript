import { DataType as D, Field, Schema, type DataType } from 'datafusion-typescript';
import type { LogicalExpr } from 'datafusion-typescript/engine';
import { DuckDBError } from '../errors.js';
import { fold } from '../sql.js';
import { projectedTable } from './lakehouse.js';

type Scalar = boolean | string | number | bigint | null;
interface Snapshot {
  readonly snapshotId: number;
  scan(options: {
    columns: string[];
    where?: Record<string, Scalar>;
    limit?: number;
    signal?: AbortSignal;
  }): AsyncIterable<Record<string, unknown>>;
}

export interface DuckLakeSnapshot extends Snapshot {
  readonly columns: readonly { readonly name: string; readonly type: string; readonly nullable: boolean }[];
}

type PaimonType = string | {
  readonly type: string;
  readonly fields?: readonly PaimonField[];
  readonly element?: PaimonType;
  readonly key?: PaimonType;
  readonly value?: PaimonType;
};
export interface PaimonField { readonly name: string; readonly type: PaimonType }
export interface PaimonSnapshot<R extends Record<string, unknown> = Record<string, unknown>> {
  readonly snapshotId: number;
  scan(options: {
    columns: readonly (keyof R & string)[];
    where?: Partial<R>;
    limit?: number;
    signal?: AbortSignal;
  }): AsyncIterable<R>;
  readonly schema: { readonly fields: readonly PaimonField[] };
}

const scalarTypes = new Map<string, DataType>([
  ['null', D.Null], ['boolean', D.Boolean],
  ['tinyint', D.Int8], ['smallint', D.Int16], ['int', D.Int32], ['bigint', D.Int64],
  ['int8', D.Int8], ['int16', D.Int16], ['int32', D.Int32], ['int64', D.Int64],
  ['uint8', D.UInt8], ['uint16', D.UInt16], ['uint32', D.UInt32], ['uint64', D.UInt64],
  ['float', D.Float32], ['float32', D.Float32], ['double', D.Float64], ['float64', D.Float64],
  ['string', D.Utf8], ['varchar', D.Utf8], ['json', D.Utf8], ['uuid', D.Utf8],
  ['blob', D.Binary], ['bytes', D.Binary], ['date', D.Date32], ['time', D.Time64('Microsecond')],
  ['timestamp', D.Timestamp('Microsecond')], ['timestamptz', D.Timestamp('Microsecond', 'UTC')],
  ['timestamp_s', D.Timestamp('Microsecond')], ['timestamp_ms', D.Timestamp('Microsecond')],
  ['timestamp_ns', D.Timestamp('Nanosecond')], ['timestamptz_ns', D.Timestamp('Nanosecond', 'UTC')],
]);

function scalar(name: string, source: string): DataType {
  const type = scalarTypes.get(name);
  if (type) { return type; }
  const decimal = /^decimal\((\d+),\s*(\d+)\)$/.exec(name);
  if (decimal) { return D.Decimal128(Number(decimal[1]), Number(decimal[2])); }
  if (/^(var)?char\(\d+\)$/.test(name)) { return D.Utf8; }
  if (/^(var)?binary\(\d+\)$/.test(name)) { return D.Binary; }
  const stamp = /^timestamp\(([0-9])\)( with local time zone)?$/.exec(name);
  if (stamp) { return D.Timestamp(Number(stamp[1]) > 6 ? 'Nanosecond' : 'Microsecond', stamp[2] ? 'UTC' : null); }
  throw new DuckDBError('UNSUPPORTED', 'Unsupported ' + source + ' type ' + name);
}

function paimonField({ name, type }: PaimonField): Field {
  const raw = typeof type === 'string' ? type : type.type;
  const base = raw.replace(/ NOT NULL$/, '');
  const nullable = base === raw;
  if (typeof type === 'string') { return new Field(name, scalar(base.toLowerCase(), 'Paimon'), nullable); }
  if (base === 'ROW' && type.fields) { return new Field(name, D.Struct(type.fields.map(paimonField)), nullable); }
  if (base === 'ARRAY' && type.element) {
    return new Field(name, D.List(paimonField({ name: 'item', type: type.element })), nullable);
  }
  if (base === 'MAP' && type.key && type.value) {
    return new Field(name, D.Map(paimonField({ name: 'key', type: type.key }).type,
      paimonField({ name: 'value', type: type.value }).type), nullable);
  }
  throw new DuckDBError('UNSUPPORTED', 'Unsupported Paimon type ' + base);
}

type Condition = [string, Scalar];
function equality(expr: LogicalExpr, types: ReadonlyMap<string, DataType>): Condition | undefined {
  if (expr.kind === 'unary' && expr.op === 'isNull' && expr.expr.kind === 'column' && types.has(expr.expr.name)) {
    return [expr.expr.name, null];
  }
  if (expr.kind !== 'binary' || expr.op !== '=') { return; }
  const [column, literal] = expr.left.kind === 'column' ? [expr.left, expr.right] : [expr.right, expr.left];
  if (column.kind !== 'column' || literal.kind !== 'literal') { return; }
  const kind = types.get(column.name)?.kind;
  const { value, type } = literal.value;
  if (kind === 'Utf8' && typeof value === 'string' && !/[\uD800-\uDFFF]/u.test(value)) { return [column.name, value]; }
  if (kind === 'Boolean' && typeof value === 'boolean') { return [column.name, value]; }
  if (kind === 'Date32' && type.kind === 'Date32' && typeof value === 'number') { return [column.name, value]; }
  if (kind && /^U?Int/.test(type.kind) && (typeof value === 'bigint' || typeof value === 'number')) {
    return integerCondition(column.name, kind, BigInt(value));
  }
  return undefined;
}

function integerCondition(name: string, kind: string, n: bigint): Condition | undefined {
  const integer = /^(U?)Int(8|16|32|64)$/.exec(kind);
  if (integer) {
    const bits = Number(integer[2]);
    if ((integer[1] ? BigInt.asUintN(bits, n) : BigInt.asIntN(bits, n)) === n) {
      return [name, bits === 64 ? n : Number(n)];
    }
  }
  return undefined;
}

function snapshotTable(table: Snapshot, fields: Field[], text: Set<string>) {
  if (!fields.length || new Set(fields.map(f => fold(f.name))).size !== fields.length) {
    throw new DuckDBError('CATALOG', 'Expected distinct snapshot columns');
  }
  // JSON, UUID and bounded character readers validate literals more strictly than SQL VARCHAR.
  const types = new Map(fields.filter(f => f.type.kind === 'Utf8' ? text.has(f.name) :
    !['List', 'Map', 'Struct'].includes(f.type.kind)).map(f => [f.name, f.type]));
  return projectedTable(new Schema(fields), f => equality(f, types), (columns, filters, limit, signal) =>
    table.scan({ columns, ...(filters.length ? { where: Object.fromEntries(filters) } : {}),
      ...(limit === undefined ? {} : { limit }), ...(signal && { signal }) }));
}

export function duckLakeTable(table: DuckLakeSnapshot) {
  const text = new Set(table.columns.filter(f => f.type === 'varchar').map(f => f.name));
  return snapshotTable(table, table.columns.map(f => new Field(f.name, scalar(f.type, 'DuckLake'), f.nullable)), text);
}

export function paimonTable<R extends Record<string, unknown>>(table: PaimonSnapshot<R>) {
  const fields = table.schema.fields.map(paimonField);
  const text = new Set(table.schema.fields.filter(f => f.type === 'STRING' || f.type === 'STRING NOT NULL').map(f => f.name));
  // Projections and comparisons come from the bound schema, including the inferred keys of typed tables.
  return snapshotTable({
    snapshotId: table.snapshotId,
    scan: ({ columns, where, ...options }) => table.scan({
      ...options, columns: columns as (keyof R & string)[], ...(where && { where: where as Partial<R> }),
    }),
  }, fields, text);
}
