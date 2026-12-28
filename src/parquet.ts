import { existsSync } from 'node:fs';
import { isAbsolute, relative } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { DataType, Field, col, columnUdf, lit, type AnyFrame, type Expr, type SessionContext } from 'datafusion-typescript';
import { Vector, castVector, isList, typeEquals } from 'datafusion-typescript/arrow';
import { DFSchema, ListingTable, nodes } from 'datafusion-typescript/engine';
import { DuckDBError } from './errors.js';
import { fold } from './sql.js';

interface Input { url: string; path: string }

// DataFusion 0.1.0 escapes a literal hyphen outside a character class in Unicode regexes.
// Express it as a one-character class, preserving ranges such as [0-9] and literal local paths.
export function parquetLocation(path: string): string {
  const first = path.search(/[?*[]/);
  if (first < 0) return path;
  const start = path.lastIndexOf('/', first) + 1;
  const pattern = path.slice(start);
  if (!pattern.includes('-')) return path;
  if (!URL.canParse(path) && existsSync(path)) return pathToFileURL(path).href;
  return path.slice(0, start) + pattern.replace(/\[!?\]?[^\]]*\]|-/g, token => token === '-' ? '[-]' : token);
}

async function files(ctx: SessionContext, path: string, signal: AbortSignal): Promise<Input[]> {
  // Let the registered store resolve the glob before inferring each file's own schema.
  const { plan } = await ctx.readParquet(parquetLocation(path), { schema: { _: DataType.Null } });
  if (plan.kind !== 'tableScan' || !(plan.source instanceof ListingTable))
    throw new DuckDBError('IO', 'Expected a Parquet file listing');
  const inputs: Input[] = [];
  for (const location of plan.source.urls) {
    signal.throwIfAborted();
    const suffix = location.isCollection && !location.glob ? '.parquet' : '';
    for (const file of await location.files(ctx.state, suffix)) {
      const encoded = file.path.split('/').map(encodeURIComponent).join('/').replaceAll('*', '%2A');
      const url = location.origin + '/' + encoded;
      let filename = location.origin === 'file://' ? fileURLToPath(url) : location.origin + '/' + file.path;
      if (location.origin === 'file://' && !isAbsolute(path) && !URL.canParse(path))
        filename = location.isCollection || location.glob ? relative(process.cwd(), filename) : path;
      inputs.push({ url, path: filename });
    }
  }
  if (!inputs.length) throw new DuckDBError('IO', 'No Parquet files found at ' + path);
  return inputs;
}

function nested(type: DataType): boolean {
  return type.kind === 'Struct' || isList(type) || type.kind === 'Map';
}

function checkNames(fields: readonly Field[], path: string): Map<string, Field> {
  const names = new Map<string, Field>();
  for (const field of fields) {
    const key = fold(field.name);
    if (names.has(key)) throw new DuckDBError('BINDER', 'Ambiguous Parquet column ' + field.name + ' in ' + path);
    names.set(key, field);
    let type = field.type;
    while (isList(type)) type = type.item.type;
    if (type.kind === 'Map') type = type.entries.type;
    if (type.kind === 'Struct') checkNames(type.fields, path);
  }
  return names;
}

// Ordinary union coercion can pair struct children by position. Resolve the nested
// schema first so a new field never replaces a differently named one.
function mergeType(left: DataType, right: DataType): DataType {
  if (typeEquals(left, right) || right.kind === 'Null') return left;
  if (left.kind === 'Null') return right;
  if (left.kind === 'Struct' && right.kind === 'Struct') {
    const fields = new Map(left.fields.map(f => [fold(f.name), f.withNullable(true)]));
    for (const field of right.fields) {
      const key = fold(field.name), prior = fields.get(key);
      fields.set(key, prior ? prior.withType(mergeType(prior.type, field.type)) : field.withNullable(true));
    }
    return DataType.Struct([...fields.values()]);
  }
  if (isList(left) && isList(right)) {
    return DataType.List(left.item.withNullable(true).withType(mergeType(left.item.type, right.item.type)));
  }
  if (left.kind === 'Map' && right.kind === 'Map' &&
      left.entries.type.kind === 'Struct' && right.entries.type.kind === 'Struct') {
    const [lk, lv] = left.entries.type.fields, [rk, rv] = right.entries.type.fields;
    return DataType.Map(mergeType(lk.type, rk.type), mergeType(lv.type, rv.type), left.sorted && right.sorted);
  }
  if (nested(left) || nested(right))
    throw new DuckDBError('BINDER', 'Incompatible Parquet types ' + left.kind + ' and ' + right.kind);
  // Let the engine widen scalar children as it would top-level columns.
  const plans = [left, right].map(type => new nodes.EmptyRelation(false,
    new DFSchema([{ qualifier: null, field: new Field('value', type) }])));
  return new nodes.Union(plans).schema.field(0).type;
}

// Keep offsets and validity masks, and share the leaf buffers whenever their types agree.
function alignNested(v: Vector, target: DataType): Vector {
  if (typeEquals(v.type, target)) return v;
  if (target.kind === 'Struct' && v.type.kind === 'Struct') {
    const children = new Map(v.type.fields.map((f, i) => [fold(f.name), v.children[i]]));
    const result = target.fields.map(f => {
      const child = children.get(fold(f.name));
      return child ? alignNested(child, f.type) : Vector.nulls(f.type, v.length);
    });
    return Vector.struct(target, result, v.length, v.validity);
  }
  if (v.offsets && (isList(target) || target.kind === 'Map')) {
    const item = target.kind === 'Map' ? target.entries : target.item;
    return Vector.list(target, v.offsets, alignNested(v.children[0], item.type), v.validity);
  }
  return castVector(v, target);
}

function byNameColumn(field: Field, target: Field): Expr {
  const value = col(field.name);
  if (!nested(target.type) || typeEquals(field.type, target.type)) return value.as(target.name);
  const align = columnUdf({
    name: 'parquet_align_fields', args: [field.type], returns: target.type,
    run: ([input]) => alignNested(input, target.type),
  });
  return align(value).as(target.name);
}

export async function scanParquet(ctx: SessionContext, paths: string[], byName: boolean,
  filename: string | undefined, signal: AbortSignal): Promise<AnyFrame> {
  // Repeated paths contribute rows once per occurrence, with one listing per distinct path.
  const listings = new Map<string, Input[]>();
  for (const path of new Set(paths)) {
    signal.throwIfAborted();
    listings.set(path, await files(ctx, path, signal));
  }
  const inputs = paths.flatMap(path => listings.get(path)!);
  const columns = new Map<string, Field>();
  const scans: { input: AnyFrame; path: string; names: Map<string, Field> }[] = [];
  for (const { url, path } of inputs) {
    signal.throwIfAborted();
    const input = await ctx.readParquet(url);
    signal.throwIfAborted();
    const names = checkNames(input.schema.fields, path);
    for (const [key, field] of names) {
      const prior = columns.get(key);
      if (!prior && (byName || !scans.length)) columns.set(key, field);
      else if (byName && prior && (nested(prior.type) || nested(field.type)))
        columns.set(key, prior.withType(mergeType(prior.type, field.type)));
    }
    if (filename && columns.has(fold(filename)))
      throw new DuckDBError('BINDER', 'Parquet column ' + filename + ' already exists. Choose a different filename alias');
    scans.push({ input, path, names });
  }
  const frames: AnyFrame[] = [];
  for (const { input, path, names } of scans) {
    const expressions: Expr[] = [];
    if (byName) {
      for (const [key, field] of names) expressions.push(byNameColumn(field, columns.get(key)!));
    } else {
      // The first file fixes the output order and types for a regular DuckDB scan.
      for (const [key, { name, type }] of columns) {
        const source = names.get(key);
        if (source === undefined)
          throw new DuckDBError('IO', `Missing column ${name} in ${path}. Use union_by_name = true for evolving schemas`);
        const value = col(source.name);
        expressions.push((frames.length ? value.cast(type) : value).as(name));
      }
    }
    if (filename) expressions.push(lit(path).as(filename));
    if (!expressions.length) throw new DuckDBError('BINDER', 'Expected at least one Parquet column');
    frames.push(input.select(expressions as [Expr, ...Expr[]]));
  }

  // A balanced plan keeps the call stack shallow for long file lists. Each leaf remains a lazy scan.
  function combine(start: number, end: number): AnyFrame {
    if (end - start === 1) return frames[start];
    const mid = Math.floor((start + end) / 2);
    const left = combine(start, mid), right = combine(mid, end);
    return byName ? left.unionByName(right) : left.union(right);
  }
  const result = combine(0, frames.length);
  return filename && byName ? result.select([...Array.from(columns.values(), f => f.name), filename]) : result;
}
