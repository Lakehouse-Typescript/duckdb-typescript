import { DataType as D, udf, type SessionContext } from 'datafusion-typescript';
import { Scalar, Vector, isDecimal, isFloat, isInteger, type Datum, type Raw } from 'datafusion-typescript/arrow';
import { signature } from 'datafusion-typescript/engine';
import { DuckDBError } from './errors.js';
import { sqlType, wideInteger } from './result.js';

function dateDiff(unit: string, a: Date, b: Date) {
  const year = b.getUTCFullYear() - a.getUTCFullYear();
  const month = year * 12 + b.getUTCMonth() - a.getUTCMonth();
  const boundary = (size: number) => Math.floor(b.getTime() / size) - Math.floor(a.getTime() / size);
  switch (unit.toLowerCase().replace(/s$/, '')) {
    case 'year': return year;
    case 'quarter': return year * 4 + Math.floor(b.getUTCMonth() / 3) - Math.floor(a.getUTCMonth() / 3);
    case 'month': return month;
    case 'week': return Math.trunc(boundary(86400000) / 7);
    case 'day': return boundary(86400000);
    case 'hour': return boundary(3600000);
    case 'minute': return boundary(60000);
    case 'second': return boundary(1000);
    case 'millisecond': return boundary(1);
    default: throw new DuckDBError('UNSUPPORTED', 'Unknown date_diff unit ' + unit);
  }
}

function lookup(json: string, path: string): unknown {
  let value: unknown = JSON.parse(json);
  if (path === '$' || path === '') return value;
  const pointer = path.startsWith('/');
  const keys: (string | number)[] = [];
  if (pointer) {
    for (const key of path.slice(1).split('/')) keys.push(key.replaceAll('~1', '/').replaceAll('~0', '~'));
  } else if (path.startsWith('$')) {
    let rest = path.slice(1);
    while (rest) {
      const m = /^(?:\."((?:[^"\\]|\\.)*)"|\.([^.[\]"]+)|\[(#?-\d+|\d+)\])/.exec(rest);
      if (!m) throw new DuckDBError('UNSUPPORTED', 'Unsupported JSON path ' + path);
      keys.push(m[1] !== undefined ? JSON.parse('"' + m[1] + '"') : m[2] ?? Number(m[3].replace('#', '')));
      rest = rest.slice(m[0].length);
    }
  } else keys.push(path);
  for (let key of keys) {
    if (value === null || typeof value !== 'object') return undefined;
    // JSON Pointer tokens depend on the container. JSONPath distinguishes .0 from [0].
    if (Array.isArray(value)) {
      if (typeof key === 'string') {
        if (!pointer || !/^(0|[1-9]\d*)$/.test(key)) return undefined;
      } else if (key < 0) key += value.length;
    } else if (typeof key === 'number') return undefined;
    if (!Object.hasOwn(value, key)) return undefined;
    value = (value as Record<string, unknown>)[key];
  }
  return value;
}

const timestamp = D.Timestamp('Millisecond');
const functions = [
  udf({ name: 'date_diff', aliases: ['datediff'], args: [D.Utf8, timestamp, timestamp], returns: D.Int64, run: dateDiff }),
  udf({ name: 'json_valid', args: [D.Utf8], returns: D.Boolean, run: text => {
    try { JSON.parse(text); return true; } catch { return false; }
  } }),
  udf({ name: 'json_extract', aliases: ['json_extract_path'], args: [D.Utf8, D.Utf8], returns: D.Utf8,
    run: (text, path) => JSON.stringify(lookup(text, path)) ?? null }),
  udf({ name: 'json_extract_string', aliases: ['json_extract_path_text'], args: [D.Utf8, D.Utf8], returns: D.Utf8,
    run: (text, path) => {
      const value = lookup(text, path);
      return value == null ? null : typeof value === 'string' ? value : JSON.stringify(value);
    } }),
  udf({ name: 'json_array_length', args: [D.Utf8, D.Utf8], returns: D.UInt64, run: (text, path) => {
    const value = lookup(text, path);
    return value === undefined ? null : Array.isArray(value) ? value.length : 0;
  } }),
  udf({ name: 'json_type', args: [D.Utf8, D.Utf8], returns: D.Utf8, run: (text, path) => {
    const x = lookup(text, path);
    if (x === undefined) return null;
    if (x === null) return 'NULL';
    if (Array.isArray(x)) return 'ARRAY';
    if (typeof x === 'number') return Number.isInteger(x) ? (x < 0 ? 'BIGINT' : 'UBIGINT') : 'DOUBLE';
    return typeof x === 'string' ? 'VARCHAR' : typeof x === 'boolean' ? 'BOOLEAN' : 'OBJECT';
  } }),
  udf({ name: 'isfinite', args: [D.Float64], returns: D.Boolean, run: Number.isFinite }),
  udf({ name: 'isinf', args: [D.Float64], returns: D.Boolean, run: x => Math.abs(x) === Infinity }),
  udf({ name: 'bar', args: [D.Float64, D.Float64, D.Float64, D.Float64], returns: D.Utf8, run: (x, min, max, width) => {
    if (width < 1 || width > 1000 || max <= min) throw new DuckDBError('BINDER', 'Expected a positive bar range and width from 1 to 1000');
    const units = Math.floor(Math.min(1, Math.max(0, (x - min) / (max - min))) * width * 8);
    return '█'.repeat(Math.floor(units / 8)) + ['', '▏', '▎', '▍', '▌', '▋', '▊', '▉'][units % 8];
  } }),
];

function mapValues(input: Datum, type: D, convert: (x: NonNullable<Raw>) => Raw) {
  const apply = (x: Raw) => x === null ? null : convert(x);
  return input instanceof Scalar ? new Scalar(type, apply(input.value)) : Vector.from(type, Array.from(input, apply));
}

// DECIMAL casts round half away from zero. Floating point casts break ties to even.
function integerInput(input: Datum): Datum {
  const type = input.type;
  if (isDecimal(type) && type.scale > 0) {
    const unit = 10n ** BigInt(type.scale);
    return mapValues(input, type, v => {
      const n = BigInt(v as bigint | number);
      return ((n + (n < 0 ? -unit : unit) / 2n) / unit) * unit;
    });
  }
  if (isFloat(type)) return mapValues(input, type, v => {
    const n = Number(v), floor = Math.floor(n);
    return n - floor === 0.5 && floor % 2 === 0 ? floor : Math.round(n);
  });
  return input;
}

export function installFunctions(ctx: SessionContext) {
  for (const f of functions) ctx.register(f);
  // DuckDB widens integer sums before the first addition. Use a scale-zero
  // Arrow decimal with room for all 39 digits of a signed 128-bit integer.
  const aggregates = ctx.state.functions.aggregate;
  const sum = aggregates.get('sum')!;
  const { sig, native, implicitly } = signature;
  aggregates.replace(sum, {
    ...sum,
    signature: signature.signature(sig.oneOf(sum.signature.types,
      sig.coercible(implicitly(native.Int64, [native.Boolean], native.Int64)))),
    splitConstant: undefined,
    returnType(types) {
      const input = types[0];
      if (isInteger(input) || wideInteger(input)) return D.Decimal256(39, 0);
      if (isDecimal(input) && input.precision <= 38) return D.Decimal128(38, input.scale);
      return sum.returnType(types);
    },
  });
  const registry = ctx.state.functions.scalar, unary = signature.signature(signature.sig.any(1));
  registry.add({ name: 'typeof', signature: unary, returnType: () => D.Utf8,
    invoke: ([arg]) => Scalar.utf8(arg.type.kind === 'Null' ? '"NULL"' : sqlType(arg.type)) });
  registry.add({ name: '__duck_integer_input', signature: unary, returnType: args => args.types[0],
    invoke: ([arg]) => integerInput(arg) });
  registry.add({ name: '__duck_length', signature: unary, returnType: () => D.Int64,
    invoke: ([arg]) => mapValues(arg, D.Int64, value => {
      if (typeof value === 'string') return [...value].length;
      if (value instanceof Vector || value instanceof Uint8Array) return value.length;
      throw new DuckDBError('BINDER', 'length expects text, a list or a blob');
    }) });
}
