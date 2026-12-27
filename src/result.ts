import { type DataType, RecordBatch, type Row, Schema, Vector } from 'datafusion-typescript';
import { isDecimal, vectorValues, typeToString } from 'datafusion-typescript/arrow';
import { DuckDBError } from './errors.js';

export interface Column { name: string; type: string; nullable: boolean }
export interface ResultOptions {
  integers?: 'auto' | 'bigint';
  decimals?: 'string' | 'number';
  dates?: 'date' | 'string';
}

const simple: Record<string, string> = {
  Null: 'NULL', Boolean: 'BOOLEAN', Int8: 'TINYINT', Int16: 'SMALLINT', Int32: 'INTEGER',
  Int64: 'BIGINT', UInt8: 'UTINYINT', UInt16: 'USMALLINT', UInt32: 'UINTEGER', UInt64: 'UBIGINT',
  Float16: 'FLOAT', Float32: 'FLOAT', Float64: 'DOUBLE', Date32: 'DATE', Date64: 'TIMESTAMP',
  Binary: 'BLOB', BinaryView: 'BLOB', FixedSizeBinary: 'BLOB', LargeBinary: 'BLOB',
  Utf8: 'VARCHAR', Utf8View: 'VARCHAR', LargeUtf8: 'VARCHAR', Interval: 'INTERVAL', Time32: 'TIME', Time64: 'TIME',
};
export function wideInteger(type: DataType) {
  return type.kind === 'Decimal256' && type.precision > 38 && type.scale === 0;
}

export function sqlType(type: DataType): string {
  if (wideInteger(type)) return 'HUGEINT';
  switch (type.kind) {
    case 'Decimal32': case 'Decimal64': case 'Decimal128': case 'Decimal256':
      return `DECIMAL(${type.precision},${type.scale})`;
    case 'Timestamp': return type.tz ? 'TIMESTAMP WITH TIME ZONE' : 'TIMESTAMP';
    case 'List': case 'ListView': case 'LargeList': case 'LargeListView': return sqlType(type.item.type) + '[]';
    case 'FixedSizeList': return `${sqlType(type.item.type)}[${type.size}]`;
    case 'Struct': return 'STRUCT(' + type.fields.map(f => f.name + ' ' + sqlType(f.type)).join(', ') + ')';
    case 'Dictionary': return sqlType(type.value);
    case 'Map': if (type.entries.type.kind === 'Struct')
      return 'MAP(' + type.entries.type.fields.map(f => sqlType(f.type)).join(', ') + ')';
  }
  return simple[type.kind] ?? typeToString(type);
}

export function columnsOf(schema: Schema): Column[] {
  // Remember the next suffix per base name, including aliases that already contain a suffix.
  const nextSuffix = new Map<string, number>();
  return schema.fields.map(f => {
    let name = f.name;
    let n = nextSuffix.get(name);
    if (n !== undefined) {
      do { name = f.name + ':' + n++; } while (nextSuffix.has(name));
      nextSuffix.set(f.name, n);
    }
    nextSuffix.set(name, 1);
    return { name, type: sqlType(f.type), nullable: f.nullable };
  });
}

// A projection can point straight into a stored table. Give only the public batch
// API its own buffers. Row iteration can continue to read the original vectors.
export function ownedBatch(batch: RecordBatch): RecordBatch {
  function copy<T>(value: T): T {
    if (!value || typeof value !== 'object') return value;
    if (value instanceof Uint8Array) return Uint8Array.from(value) as T;
    if (Array.isArray(value)) return value.map(copy) as T;
    const result = Object.create(Object.getPrototypeOf(value));
    for (const [key, part] of Object.entries(value)) {
      Object.defineProperty(result, key, { value: copy(part), writable: true, configurable: true, enumerable: true });
    }
    return result;
  }
  function vector(v: Vector): Vector {
    const data = Array.isArray(v.data) ? copy(v.data) : v.data.slice();
    return new Vector(copy(v.type), v.length, data, v.validity?.slice(), v.offsets?.slice(),
      v.children.map(vector), v.codes?.slice(), v.dict ? vector(v.dict) : null);
  }
  return new RecordBatch(copy(batch.schema), batch.columns.map(vector), batch.numRows);
}

function convert(value: unknown, type: DataType, options: ResultOptions): unknown {
  if (value == null) return value;
  if (type.kind === 'Dictionary') return convert(value, type.value, options);
  if (type.kind === 'RunEndEncoded') return convert(value, type.values.type, options);
  if (wideInteger(type)) {
    const n = BigInt(value as string | bigint);
    if (BigInt.asIntN(128, n) !== n) throw new DuckDBError('EXECUTION', 'Integer exceeds the signed HUGEINT range');
    value = n;
  } else if (isDecimal(type) && options.decimals === 'number') return Number(value);
  if (typeof value === 'bigint') {
    if (options.integers === 'bigint') return value;
    const n = Number(value);
    return Number.isSafeInteger(n) ? n : value;
  }
  if ('item' in type && Array.isArray(value)) return value.map(v => convert(v, type.item.type, options));
  if (type.kind === 'Map' && type.entries.type.kind === 'Struct' && value instanceof Map) {
    const [key, item] = type.entries.type.fields;
    return new Map(Array.from(value, ([k, v]) => [convert(k, key.type, options), convert(v, item.type, options)]));
  }
  if (type.kind === 'Struct') return Object.fromEntries(type.fields.map(f =>
    [f.name, convert((value as Row)[f.name], f.type, options)]));
  return value;
}

export function* rowsOf<T extends object>(batch: RecordBatch, columns: Column[], options: ResultOptions): Generator<T> {
  const values = batch.columns.map(v => wideInteger(v.type)
    ? Array.from(v, x => x === null ? null : BigInt(x as bigint | number))
    : vectorValues(v, { integers: 'bigint', decimals: 'string',
      dates: options.dates === 'string' ? 'string' : undefined }));
  for (let i = 0; i < batch.numRows; i++) {
    const row: Row = {};
    for (let j = 0; j < columns.length; j++) {
      const key = columns[j].name, v = values[j][i];
      const value = convert(v, batch.columns[j].type, options);
      if (key === '__proto__') Object.defineProperty(row, key, { value, enumerable: true, writable: true, configurable: true });
      else row[key] = value;
    }
    yield row as T;
  }
}

export function jsonValue(value: unknown): unknown {
  if (typeof value === 'bigint' || (typeof value === 'number' && !Number.isFinite(value))) return String(value);
  if (value instanceof Date) return value.toISOString();
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (Array.isArray(value)) return value.map(jsonValue);
  if (value instanceof Map) return Array.from(value, ([k, v]) => ({ key: jsonValue(k), value: jsonValue(v) }));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([k, v]) => [k, jsonValue(v)]));
  return value;
}

export class QueryResult<T extends object = Row> implements Iterable<T> {
  readonly columns: Column[];
  readonly rows: T[];
  readonly rowsChanged: number;
  constructor(columns: Column[], rows: T[], rowsChanged = 0) {
    this.columns = columns;
    this.rows = rows;
    this.rowsChanged = rowsChanged;
  }
  get rowCount() { return this.rows.length; }
  get columnCount() { return this.columns.length; }
  columnNames(): string[] { return this.columns.map(c => c.name); }
  columnTypes(): string[] { return this.columns.map(c => c.type); }
  getRowsJS(): unknown[][] { return this.rows.map(r => this.columns.map(c => (r as Row)[c.name])); }
  getRowObjectsJS(): T[] { return this.rows; }
  getRowsJson(): unknown[][] { return this.getRowsJS().map(row => row.map(jsonValue)); }
  getRowObjectsJson(): Row[] { return this.rows.map(row => jsonValue(row) as Row); }
  toJSON() { return this.getRowObjectsJson(); }
  [Symbol.iterator]() { return this.rows[Symbol.iterator](); }
}

export const empty = (status?: 'Count' | 'Success'): QueryResult =>
  new QueryResult(status ? [{ name: status, type: status === 'Count' ? 'BIGINT' : 'BOOLEAN', nullable: false }] : [], []);
export const changed = (n: number, options: ResultOptions) =>
  new QueryResult([{ name: 'Count', type: 'BIGINT', nullable: false }],
    [{ Count: options.integers === 'bigint' ? BigInt(n) : n }], n);
