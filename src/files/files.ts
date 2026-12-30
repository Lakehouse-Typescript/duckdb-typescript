import { randomUUID } from 'node:crypto';
import { realpath, rename, rm } from 'node:fs/promises';
import { basename, dirname, extname, join } from 'node:path';
import type { AnyFrame, FileCompression, Parameters, ParquetWriteOptions, SessionContext } from 'datafusion-typescript';
import type { Statement } from 'datafusion-typescript/engine';
import { scanJson } from '../json.js';
import { scanCsv } from './csv.js';
import { fileLocation } from './file-list.js';
import { scanParquet } from './parquet.js';
import { lakeTable } from './lakehouse.js';
import { DuckDBError } from '../errors.js';
import { ident, nameOf, str, tokens, transform, type Expr, type Relation } from '../sql.js';

type Options = Map<string, string>;
const readers = new Map(Object.entries({
  iceberg_scan: 'iceberg', delta_scan: 'delta',
  read_csv: 'csv', read_csv_auto: 'csv', csv_scan: 'csv',
  read_json: 'json', read_json_auto: 'json', read_ndjson: 'ndjson', read_ndjson_auto: 'ndjson',
  read_parquet: 'parquet', parquet_scan: 'parquet', read_arrow: 'arrow', read_avro: 'avro',
}));

function format(path: string) {
  const ext = extname(path.replace(/\.(gz|zst|zstd|bz2|xz)$/i, '')).slice(1).toLowerCase();
  if (ext === 'jsonl') return 'ndjson';
  if (ext === 'feather' || ext === 'ipc') return 'arrow';
  if (ext === 'tsv') return 'csv';
  return ext;
}
function option(opts: Options, ...names: string[]) {
  for (const key of names) {
    if (!opts.has(key)) continue;
    const value = opts.get(key);
    opts.delete(key);
    return value;
  }
  return undefined;
}
function bool(opts: Options, name: string, fallback: boolean) {
  const v = option(opts, name)?.toLowerCase();
  if (v === undefined) return fallback;
  if (v === 'true' || v === '1') return true;
  if (v === 'false' || v === '0') return false;
  throw new DuckDBError('BINDER', `${name} expects a boolean`);
}
function sampleSize(opts: Options, format: string) {
  const sample = option(opts, 'sample_size') ?? '20480';
  const rows = sample === '-1' ? Number.MAX_SAFE_INTEGER : Number(sample);
  if (!Number.isSafeInteger(rows) || rows <= 0)
    throw new DuckDBError('BINDER', format + ' sample_size expects a positive integer or -1 for the entire input');
  return rows;
}
function checkOptions(opts: Options) {
  if (opts.size) throw new DuckDBError('UNSUPPORTED', 'Unsupported file options ' + [...opts.keys()].join(', '));
}
function literalValue(expr: Expr): string {
  if (expr.k === 'value') {
    const v = expr.value;
    if (v.k === 'string' || v.k === 'number') return v.text;
    if (v.k === 'bool') return String(v.value);
  }
  if (expr.k === 'ident') return nameOf(expr.id);
  throw new DuckDBError('BINDER', 'Use a literal or bound value for file options');
}

async function read(ctx: SessionContext, paths: string[], type: string, opts: Options, signal: AbortSignal): Promise<AnyFrame> {
  const path = paths[0];
  if (!path) throw new DuckDBError('BINDER', 'Expected a file path');
  const compression = option(opts, 'compression')?.toLowerCase() as FileCompression | undefined;
  if (type === 'csv') {
    const nullText = option(opts, 'nullstr', 'null');
    const byName = bool(opts, 'union_by_name', false);
    const filename = option(opts, 'filename') || undefined;
    const allText = bool(opts, 'all_varchar', false), sample = sampleSize(opts, 'CSV');
    const csv = {
      inferRows: allText ? 0 : sample,
      header: bool(opts, 'header', true), delimiter: option(opts, 'delim', 'delimiter', 'sep') ??
        (/\.tsv(\.\w+)?$/i.test(path) ? '\t' : ','),
      quote: option(opts, 'quote'), escape: option(opts, 'escape'), comment: option(opts, 'comment'),
      nullRegex: nullText === undefined ? undefined : '^' + nullText.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '$',
      newlinesInValues: true, truncatedRows: bool(opts, 'null_padding', false), compression,
    };
    checkOptions(opts);
    return scanCsv(ctx, paths, csv, byName, filename, signal);
  }
  if (type === 'json' || type === 'ndjson') {
    const layout = option(opts, 'format')?.toLowerCase();
    const inferRows = sampleSize(opts, 'JSON');
    checkOptions(opts);
    if (layout && !['auto', 'array', 'newline_delimited'].includes(layout))
      throw new DuckDBError('BINDER', 'Expected JSON format auto, array, or newline_delimited');
    const format = type === 'ndjson' || layout === 'newline_delimited' ? 'lines' : layout === 'array' ? 'array' : 'auto';
    return scanJson(ctx, paths, compression, format, inferRows, signal);
  }
  if (compression) throw new DuckDBError('UNSUPPORTED', 'Compression is detected from this file format');
  if (type === 'parquet') {
    const explicit = opts.has('union_by_name');
    const byName = bool(opts, 'union_by_name', false);
    const filename = option(opts, 'filename') || undefined;
    checkOptions(opts);
    return explicit || filename ? scanParquet(ctx, paths, byName, filename, signal) : ctx.readParquet(paths.map(fileLocation));
  }
  checkOptions(opts);
  if (type === 'arrow') return ctx.readArrow(paths);
  if (type === 'avro') return ctx.readAvro(paths);
  throw new DuckDBError('UNSUPPORTED', 'Unknown file format for ' + path);
}

export async function resolveFiles(ctx: SessionContext, statement: Statement, enabled: boolean, signal: AbortSignal): Promise<Statement> {
  const sources: { name: string; paths: string[]; type: string; options: Options }[] = [];
  const plan = transform(statement, node => {
    if (node.k !== 'table' || !('args' in node)) return node;
    const t = node as unknown as Relation, id = t.name.at(-1)!;
    const shorthand = id.quote === "'" && t.args === null;
    const type = shorthand ? format(id.value) : t.args && readers.get(nameOf(id));
    if (type == null) return node;
    if (!enabled) throw new DuckDBError('READ_ONLY', 'External file access is disabled');
    const arg = t.args?.[0]?.value as Expr;
    if (!shorthand && !arg) throw new DuckDBError('BINDER', 'Expected a file path');
    const paths = shorthand ? [id.value] : arg.k === 'array' ? arg.items.map(literalValue) : [literalValue(arg)];
    const options: Options = new Map();
    for (const a of t.args?.slice(1) ?? []) {
      if (!a.name) throw new DuckDBError('BINDER', 'Expected a named file option');
      const name = nameOf(a.name);
      if (options.has(name)) throw new DuckDBError('BINDER', 'Duplicate file option ' + name);
      const arg = a.value as Expr;
      // Bound bigint IDs and Date values arrive as typed string literals.
      const lake = type === 'iceberg' || type === 'delta';
      const input = lake && arg.k === 'cast' && arg.type.k === 'plain' &&
        ['BIGINT', 'HUGEINT', 'TIMESTAMP'].includes(arg.type.name) ? arg.expr :
        lake && arg.k === 'typed' && arg.type.k === 'plain' && arg.type.name === 'TIMESTAMP'
          ? { k: 'value' as const, value: arg.value } : arg;
      const negativeSample = (type === 'csv' || type === 'json' || type === 'ndjson') && name === 'sample_size' &&
        input.k === 'unary' && input.op === '-' && input.expr.k === 'value' && input.expr.value.k === 'number';
      const value = negativeSample ? '-' + literalValue(input.expr) : literalValue(input);
      if ((type === 'parquet' || type === 'csv') && name === 'filename') {
        // A quoted 'false' names a column. The boolean false leaves it out.
        if (input.k === 'value' && input.value.k === 'string') {
          if (!value) throw new DuckDBError('BINDER', 'Choose a nonempty filename column name');
          options.set(name, value);
        } else if (value === 'true' || value === '1') options.set(name, 'filename');
        else if (value === 'false' || value === '0') options.set(name, '');
        else throw new DuckDBError('BINDER', 'filename expects a boolean or a column name');
      } else options.set(name, value);
    }
    const name = '__file_' + randomUUID().replaceAll('-', '');
    sources.push({ name, paths, type, options });
    const alias = t.alias ?? { name: ident(shorthand ? basename(id.value).split('.')[0] : nameOf(id)), columns: [] };
    return { ...t, name: [ident(name)], args: null, alias };
  });
  for (const { name, paths, type, options } of sources) {
    if (type === 'iceberg' || type === 'delta') {
      if (paths.length !== 1 || !paths[0]) throw new DuckDBError('BINDER', 'Expected one table path');
      ctx.register(name, await lakeTable(type, paths[0], options));
    } else ctx.register(name, await read(ctx, paths, type, options, signal));
  }
  return plan;
}

export interface Copy {
  sql: string;
  params: Parameters;
  to?: { path: string; type: string; options: Options };
}
export function parseCopy(sql: string, params: Parameters): Copy {
  const all = tokens(sql), i = all.findIndex(t => t.depth === 0 && (t.upper === 'TO' || t.upper === 'FROM'));
  const pathToken = all[i + 1];
  if (i < 2 || !pathToken) throw new DuckDBError('PARSER', 'Expected COPY source TO or FROM a file');
  const source = sql.slice(all[0].end, all[i].start).trim();
  const unquote = (s: string) => s.startsWith("'") ? s.slice(1, -1).replaceAll("''", "'") : s;
  let path: string;
  if (pathToken.kind === 'parameter') {
    const key = pathToken.text.slice(1);
    const values = new Map(Array.isArray(params) ? params.map((v, j) => [String(j + 1), v] as const) : Object.entries(params));
    const value = values.get(key);
    if (typeof value !== 'string') throw new DuckDBError('PARAMETER', 'Expected a bound file path');
    path = value;
    if (!all.slice(0, i).some(t => t.text === pathToken.text)) values.delete(key);
    params = Object.fromEntries(values);
  } else if (pathToken.text.startsWith("'")) path = unquote(pathToken.text);
  else throw new DuckDBError('PARSER', 'Quote the COPY file path or bind a parameter');
  const opts: Options = new Map(), rest = all.slice(i + 2);
  if (rest.length) {
    if (rest[0].text !== '(' || rest.at(-1)!.text !== ')') throw new DuckDBError('PARSER', 'Expected COPY options in parentheses');
    for (let j = 1; j < rest.length - 1;) {
      const token = rest[j++], name = token.text.toLowerCase();
      if (token.kind !== 'word' || opts.has(name)) throw new DuckDBError('PARSER', 'Invalid COPY option ' + name);
      if (rest[j]?.text === '=') j++;
      const value = rest[j]?.text;
      opts.set(name, value === ',' || value === ')' ? 'true' : unquote(rest[j++].text));
      if (j < rest.length - 1 && rest[j++].text !== ',') throw new DuckDBError('PARSER', 'Separate COPY options with commas');
    }
  }
  const type = option(opts, 'format')?.toLowerCase() ?? format(path);
  if (all[i].upper === 'FROM') {
    if (!readers.has('read_' + type)) throw new DuckDBError('UNSUPPORTED', 'Unknown COPY format ' + type);
    const args = [str(path), ...Array.from(opts, ([k, v]) => k + '=' + str(v))];
    return { sql: `INSERT INTO ${source} SELECT * FROM read_${type}(${args.join(', ')})`, params };
  }
  const query = source.startsWith('(') ? source.slice(1, -1) : 'SELECT * FROM ' + source;
  return { sql: query, params, to: { path, type, options: opts } };
}

export async function writeFile(df: AnyFrame, to: NonNullable<Copy['to']>, signal: AbortSignal, databasePath?: string) {
  const { type, options: opts } = to;
  // Resolve the directory once for both the guard and the final rename.
  const path = databasePath ? join(await realpath(dirname(to.path)), basename(to.path)) : to.path;
  if (databasePath) {
    const reserved = (file: string) => file === databasePath ||
      (file.startsWith(databasePath) && /^\.lock(?:\.recovery)*$/.test(file.slice(databasePath.length)));
    const target = await realpath(path).catch(error => {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
      return path;
    });
    if (reserved(path) || reserved(target))
      throw new DuckDBError('IO', 'Choose a COPY destination separate from the open database');
  }
  const tmp = join(dirname(path), '.' + randomUUID() + '-' + basename(path));
  const compression = option(opts, 'compression')?.toLowerCase();
  const common = { singleFile: true, signal };
  let count: number;
  try {
    if (type === 'csv') {
      const csv = { ...common, header: bool(opts, 'header', true), compression: compression as FileCompression,
        delimiter: option(opts, 'delim', 'delimiter', 'sep') ?? (path.endsWith('.tsv') ? '\t' : ','),
        nullValue: option(opts, 'null', 'nullstr'), quote: option(opts, 'quote') };
      checkOptions(opts);
      count = await df.writeCsv(tmp, csv);
    } else if (type === 'parquet') {
      const rows = option(opts, 'row_group_size'), level = option(opts, 'compression_level');
      const codec = compression ?? 'zstd';
      const defaultLevels = new Map([['zstd', 3], ['gzip', 6], ['brotli', 5]]);
      const defaultLevel = defaultLevels.get(codec);
      if (level !== undefined && (defaultLevel === undefined || !/^-?\d+$/.test(level)))
        throw new DuckDBError('BINDER', 'Expected a valid compression level for ' + codec);
      const setting = defaultLevel === undefined ? codec : `${codec}(${level ?? defaultLevel})`;
      checkOptions(opts);
      count = await df.writeParquet(tmp, { ...common, compression: setting as ParquetWriteOptions['compression'],
        rowGroupRows: rows === undefined ? undefined : Number(rows) });
    } else if (type === 'json' || type === 'ndjson') {
      checkOptions(opts);
      count = await df.writeJson(tmp, { ...common, compression: compression as FileCompression });
    } else if (type === 'arrow') {
      checkOptions(opts);
      count = await df.writeArrow(tmp, common);
    } else throw new DuckDBError('UNSUPPORTED', 'Unknown COPY format ' + type);
    signal.throwIfAborted();
    await rename(tmp, path);
    return count;
  } finally { await rm(tmp, { force: true }); }
}
