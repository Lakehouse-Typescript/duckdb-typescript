import { DataType as D, columnUdf, udf, type SessionContext } from 'datafusion-typescript';
import { IntervalValue, Scalar, Vector, isDecimal, isFloat, isInteger, isString, type Datum, type Raw } from 'datafusion-typescript/arrow';
import { signature } from 'datafusion-typescript/engine';
import { DuckDBError } from './errors.js';
import { sqlType } from './result.js';
import { checkedCast, wideInteger } from './hugeint.js';
import { integerText, type IntegerKind } from './integer-text.js';

// Floor each instant independently. Integer division alone rounds pre-epoch values toward zero.
function period(ns: bigint, width: bigint) {
  return (ns < 0n ? ns - width + 1n : ns) / width;
}

function dateDiff(unit: string, start: bigint, end: bigint, clock: boolean) {
  const boundary = (width: bigint) => period(end, width) - period(start, width);
  const part = unit.toLowerCase().replace(/s$/, '');
  if (clock && ['year', 'quarter', 'month', 'week', 'day'].includes(part))
    throw new DuckDBError('UNSUPPORTED', 'TIME has no ' + part + ' boundaries');
  switch (part) {
    case 'year': case 'quarter': case 'month': {
      const a = new Date(Number(period(start, 1_000_000n)));
      const b = new Date(Number(period(end, 1_000_000n)));
      const year = b.getUTCFullYear() - a.getUTCFullYear();
      if (part === 'year') return year;
      if (part === 'quarter') return year * 4 + Math.floor(b.getUTCMonth() / 3) - Math.floor(a.getUTCMonth() / 3);
      return year * 12 + b.getUTCMonth() - a.getUTCMonth();
    }
    case 'week': return boundary(86_400_000_000_000n) / 7n;
    case 'day': return boundary(86_400_000_000_000n);
    case 'hour': return boundary(3_600_000_000_000n);
    case 'minute': return boundary(60_000_000_000n);
    case 'epoch': case 'second': return boundary(1_000_000_000n);
    case 'millisecond': return boundary(1_000_000n);
    case 'microsecond': return boundary(1_000n);
    default: throw new DuckDBError('UNSUPPORTED', 'Unknown date_diff unit ' + unit);
  }
}

// Node 22 provides the original numeric token and raw JSON output ahead of our ES2023 typings.
const tokens = JSON as JSON & {
  parse(text: string, reviver: typeof reviveNumber): unknown;
  rawJSON(text: string): unknown;
  isRawJSON(value: unknown): value is { readonly rawJSON: string };
};

function reviveNumber(_key: string, value: unknown, context: { source?: string }): unknown {
  if (typeof value !== 'number') return value;
  const source = context.source!;
  // Keep wide integers as unquoted digits even when extracting an entire object or array.
  if (!/[.eE]/.test(source)) return Number.isSafeInteger(value) ? value : tokens.rawJSON(source);
  if (!Number.isFinite(value)) return tokens.rawJSON(source);
  // DuckDB prints integral doubles with a decimal point unless it uses scientific notation.
  const text = Object.is(value, -0) ? '-0' : String(value).replace('e+', 'e');
  return tokens.rawJSON(Number.isInteger(value) && !text.includes('e') ? text + '.0' : text);
}

// JSON.parse keeps only the last occurrence of a name and enumerates array-index
// names first. Give each member an ordinal before parsing. Match complete string
// tokens so escaped quotes and colons inside a value stay untouched.
function mapNames(json: string, map: (name: string) => string): string {
  if (!json.includes('{')) return json;
  return json.replace(/"(?:[^"\\]|\\.)*"(?:[ \t\r\n]*:)?/g,
    token => token.endsWith(':') ? '"' + map(token.slice(1)) : token);
}

function originalName(name: string): string {
  return name.slice(name.indexOf(':') + 1);
}

function renderJson(value: unknown): string {
  const json = mapNames(JSON.stringify(value), originalName);
  // DuckDB uses uppercase hex for control characters. Match escaped backslashes
  // first so literal text such as "\\u001b" keeps its original spelling.
  return json.replace(/\\\\|\\u00[01][a-f]/g, escape => escape.slice(0, -1) + escape.at(-1)!.toUpperCase());
}

function lookup(json: string, path: string | number | bigint): unknown {
  let ordinal = 0;
  const ordered = mapNames(json, name => ordinal++ + ':' + name);
  let value: unknown = tokens.parse(ordered, reviveNumber);
  if (typeof path !== 'string') return Array.isArray(value) ? value.at(Number(path)) : undefined;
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
      // Quoted JSONPath names escape quotes and backslashes only.
      keys.push(m[1] !== undefined ? m[1].replace(/\\(["\\])/g, '$1') : m[2] ?? Number(m[3].replace('#', '')));
      rest = rest.slice(m[0].length);
    }
  } else keys.push(path);
  for (let key of keys) {
    if (value === null || typeof value !== 'object' || tokens.isRawJSON(value)) return undefined;
    // JSON Pointer tokens depend on the container. JSONPath distinguishes .0 from [0].
    if (Array.isArray(value)) {
      if (typeof key === 'string') {
        if (!pointer || !/^(0|[1-9]\d*)$/.test(key)) return undefined;
      } else if (key < 0) key += value.length;
    } else {
      if (typeof key === 'number') return undefined;
      const member = Object.keys(value).find(name => originalName(name) === key);
      if (member === undefined) return undefined;
      key = member;
    }
    if (!Object.hasOwn(value, key)) return undefined;
    value = (value as Record<string, unknown>)[key];
  }
  return value;
}

function jsonExtractor(name: string, alias: string, asText: boolean) {
  const { definition } = udf({ name, aliases: [alias], args: [D.Utf8, D.Utf8], returns: D.Utf8,
    run: (text, path: string | number | bigint) => {
      const value = lookup(text, path);
      if (asText && (value === null || typeof value === 'string')) return value;
      return value === undefined ? null : renderJson(value);
    } });
  // A numeric index selects an array item. The same digits as text select an object key.
  const { sig } = signature;
  const paths = sig.oneOf(sig.string(2), sig.exact(D.Utf8, D.Int64));
  return { definition: { ...definition, lenient: false, signature: signature.signature(paths) } };
}

function nanosPerTick(type: D): bigint {
  if (type.kind === 'Date32') return 86_400_000_000_000n;
  if (type.kind === 'Date64') return 1_000_000n;
  if (type.kind === 'Null') return 1n;
  if (type.kind === 'Timestamp' || type.kind === 'Time32' || type.kind === 'Time64')
    return { Second: 1_000_000_000n, Millisecond: 1_000_000n, Microsecond: 1_000n, Nanosecond: 1n }[type.unit];
  throw new DuckDBError('BINDER', 'date_diff expects dates, timestamps or times');
}

function dateDiffFunctions() {
  const { definition } = columnUdf({ name: 'date_diff', aliases: ['datediff'], args: [D.Utf8, D.Date32, D.Date32], returns: D.Int64,
    run: ([units, starts, ends], n) => {
      const from = nanosPerTick(starts.type), to = nanosPerTick(ends.type);
      const clock = starts.type.kind === 'Time32' || starts.type.kind === 'Time64';
      return Array.from({ length: n }, (_, i) => {
        const unit = units.get(i), start = starts.get(i), end = ends.get(i);
        return unit === null || start === null || end === null ? null
          : dateDiff(String(unit), BigInt(start as number | bigint) * from, BigInt(end as number | bigint) * to, clock);
      });
    } });
  // Keep each physical unit until the bigint calculation. A nanosecond vector
  // cannot represent common end dates such as 9999-12-31.
  const { sig, native, exactly, implicitly } = signature;
  const unit = exactly(native.String), date = exactly(native.Date);
  const stamp = exactly('Timestamp'), time = exactly('Time');
  const types = sig.oneOf(sig.coercible(unit, date, date), sig.coercible(unit, stamp, stamp),
    sig.coercible(unit, date, stamp), sig.coercible(unit, stamp, date), sig.coercible(unit, time, time));
  // Only the parser can distinguish an untyped string literal from VARCHAR.
  // Match its type to the other endpoint, including when that is a column.
  function withLiteral(typed: signature.Coercion, target: signature.Native) {
    const literal = implicitly(typed.to, [native.String], target);
    return [sig.coercible(unit, typed, literal), sig.coercible(unit, literal, typed)];
  }
  const literals = sig.oneOf(...withLiteral(date, native.Date),
    ...withLiteral(stamp, native.Timestamp('Microsecond')),
    ...withLiteral(time, { native: 'Time(us)', castFor: () => D.Time64('Microsecond') }));
  return [
    { definition: { ...definition, lenient: false, signature: signature.signature(types) } },
    { definition: { ...definition, name: '__duck_date_diff_literal', aliases: [],
      lenient: false, signature: signature.signature(literals) } },
  ];
}

const functions = [
  ...dateDiffFunctions(),
  // Convert only when a row reaches the aggregate. On empty input even an
  // invalid string contributes no rows and the result is NULL.
  udf({ name: '__duck_boolean_literal', args: [D.Utf8], returns: D.Boolean, volatility: 'volatile', run: value => {
    switch (value.toLowerCase()) {
      case 'true': case 't': case 'yes': case 'y': case '1': return true;
      case 'false': case 'f': case 'no': case 'n': case '0': return false;
      default: throw new DuckDBError('EXECUTION', 'Cannot convert ' + value + ' to BOOLEAN');
    }
  } }),
  udf({ name: 'json_valid', args: [D.Utf8], returns: D.Boolean, run: text => {
    try { JSON.parse(text); return true; } catch { return false; }
  } }),
  jsonExtractor('json_extract', 'json_extract_path', false),
  jsonExtractor('json_extract_string', 'json_extract_path_text', true),
  udf({ name: 'json_array_length', args: [D.Utf8, D.Utf8], returns: D.UInt64, run: (text, path) => {
    const value = lookup(text, path);
    return value === undefined ? null : Array.isArray(value) ? value.length : 0;
  } }),
  udf({ name: 'json_type', args: [D.Utf8, D.Utf8], returns: D.Utf8, run: (text, path) => {
    const x = lookup(text, path);
    if (x === undefined) return null;
    if (x === null) return 'NULL';
    if (Array.isArray(x)) return 'ARRAY';
    if (typeof x === 'number') return x < 0 || Object.is(x, -0) ? 'BIGINT' : 'UBIGINT';
    if (tokens.isRawJSON(x)) {
      const text = x.rawJSON;
      if (text.length > 20 || /[.eE]/.test(text)) return 'DOUBLE';
      const integer = BigInt(text);
      if (integer < -(1n << 63n) || integer >= 1n << 64n) return 'DOUBLE';
      return integer < 0n ? 'BIGINT' : 'UBIGINT';
    }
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

// Use the Arrow units directly so sub-millisecond digits survive conversion.
function epoch(input: Datum): Datum {
  const type = input.type;
  return mapValues(input, D.Float64, value => {
    if (value instanceof IntervalValue) {
      const days = Math.trunc(value.months / 12) * 365.25 + (value.months % 12) * 30 + value.days;
      return days * 86400 + Number(value.nanos / 1000n) / 1e6;
    }
    if (type.kind === 'Date32') return Number(value) * 86400;
    if (type.kind === 'Date64') return Number(value) / 1000;
    if (type.kind === 'Timestamp' || type.kind === 'Time32' || type.kind === 'Time64') {
      if (type.unit === 'Nanosecond') {
        // A timestamp just before 1970 belongs to the preceding microsecond.
        const ns = BigInt(value as number | bigint);
        return Number((ns < 0n ? ns - 999n : ns) / 1000n) / 1e6;
      }
      return Number(value) / (type.unit === 'Second' ? 1 : type.unit === 'Millisecond' ? 1000 : 1e6);
    }
    throw new DuckDBError('BINDER', 'epoch expects a date, time, timestamp or interval');
  });
}

// DECIMAL casts round half away from zero. Floating point casts break ties to even.
function integerInput(input: Datum, kind: IntegerKind, tolerant: boolean): Datum {
  const type = input.type;
  if (isString(type)) {
    // Plain integer columns already have the text expected by the Arrow cast.
    const plain = kind === 'unsigned' ? /^\+?\d{1,39}$/ : /^[+-]?\d{1,39}$/;
    if (input instanceof Vector && !input.dict && Array.isArray(input.data) &&
        (input.data as string[]).every((v, i) => input.validity?.[i] === 0 || plain.test(v))) return input;
    return mapValues(input, type, raw => {
      const value = integerText(String(raw), kind);
      if (value !== undefined) return value;
      if (tolerant) return null;
      throw new DuckDBError('EXECUTION', 'Cannot convert ' + JSON.stringify(raw) + ' to ' + kind.toUpperCase());
    });
  }
  if (type.kind === 'Boolean') return mapValues(input, D.Int8, Number);
  if (isDecimal(type) && type.scale > 0) {
    // Through 15 digits both the unscaled value and its rounding adjustment
    // fit exactly in a number. Keep wider values on the bigint path.
    if (type.precision <= 15 && type.scale <= 15 && input instanceof Vector && input.data instanceof Float64Array) {
      const unit = 10 ** type.scale, half = unit / 2, data = new Float64Array(input.length);
      for (let i = 0; i < data.length; i++) {
        const n = input.data[i];
        data[i] = Math.trunc((n + (n < 0 ? -half : half)) / unit) * unit;
      }
      return new Vector(type, data.length, data, input.validity);
    }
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
  // Numeric and text keys can compare equal. Merging them into one FULL
  // JOIN column requires a common type that preserves the original values.
  const coalesce = registry.get('coalesce')!;
  registry.add({
    ...coalesce, name: '__duck_join_key',
    simplify(args, info) {
      // Keep two plain columns together so a whole batch can be reused.
      return args.length === 2 && args.every(a => a.kind === 'column')
        ? null : coalesce.simplify?.(args, info) ?? null;
    },
    invoke(args, ctx) {
      const [left, right] = args;
      if (args.length === 2 && left instanceof Vector && right instanceof Vector) {
        if (left.nullCount === 0) return left.withType(ctx.returnType);
        if (left.nullCount === left.length) return right.withType(ctx.returnType);
        // Mixed numeric batches can fill the gaps in one pass. Both inputs
        // already share a logical type and the same lossless physical storage.
        if (left.validity && !left.codes && !right.codes &&
          left.data instanceof Float64Array && right.data instanceof Float64Array) {
          if (right.nullCount === right.length) return left.withType(ctx.returnType);
          const data = left.data.slice();
          const valid = right.validity ? new Uint8Array(left.validity) : null;
          for (let i = 0; i < left.length; i++) {
            if (left.validity[i]) continue;
            data[i] = right.data[i];
            if (valid) valid[i] = right.validity![i];
          }
          return new Vector(ctx.returnType, left.length, data, valid);
        }
      }
      return coalesce.invoke(args, ctx);
    },
    coerceTypes(types) {
      if (types.some(isString) && types.some(type => isInteger(type) || isDecimal(type) || isFloat(type)))
        throw new DuckDBError('BINDER', 'Cast numeric and text join keys to a common type');
      return coalesce.coerceTypes!(types);
    },
  });
  registry.add({ name: 'epoch', signature: signature.signature(sig.oneOf(
    sig.coercible(signature.exactly(native.Date)), sig.coercible(signature.exactly('Timestamp')),
    sig.coercible(signature.exactly('Time')), sig.coercible(signature.exactly('Interval')))),
    returnType: () => D.Float64, invoke: ([arg]) => epoch(arg) });
  for (const [name, unit, width] of [
    ['__duck_timestamp_s', 'Second', 1_000_000n],
    ['__duck_timestamp_ms', 'Millisecond', 1_000n],
  ] as const) {
    const type = D.Timestamp(unit);
    const half = width / 2n;
    registry.add({ name, signature: unary, returnType: () => type,
      invoke: ([arg]) => mapValues(arg, type, value => {
        // DuckDB rounds ties away from the epoch. Keep the arithmetic exact for distant dates.
        const micros = BigInt(value as bigint);
        return (micros + (micros < 0n ? -half : half)) / width;
      }) });
  }
  registry.add({ name: 'typeof', signature: unary, returnType: () => D.Utf8,
    invoke: ([arg]) => Scalar.utf8(arg.type.kind === 'Null' ? '"NULL"' : sqlType(arg.type)) });
  for (const tolerant of [false, true]) {
    for (const kind of ['integer', 'unsigned', 'hugeint'] as const) {
      registry.add({ name: '__duck_' + (tolerant ? 'try_' : '') + kind + '_input', signature: unary,
        keepCall: ([arg]) => !tolerant && typeof arg.value === 'string' && integerText(arg.value, kind) === undefined,
        returnType: args => args.types[0].kind === 'Boolean' ? D.Int8 : args.types[0],
        invoke: ([arg]) => integerInput(arg, kind, tolerant) });
    }
    registry.add({ name: tolerant ? '__duck_try_hugeint' : '__duck_hugeint', signature: unary,
      returnType: args => args.types[0], invoke: ([arg]) => checkedCast(arg, tolerant) });
  }
  registry.add({ name: '__duck_length', signature: unary, returnType: () => D.Int64,
    invoke: ([arg]) => mapValues(arg, D.Int64, value => {
      if (typeof value === 'string') return [...value].length;
      if (value instanceof Vector || value instanceof Uint8Array) return value.length;
      throw new DuckDBError('BINDER', 'length expects text, a list or a blob');
    }) });
}
