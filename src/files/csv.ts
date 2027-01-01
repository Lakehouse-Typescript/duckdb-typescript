import { DataType as D, Field, Schema, col, lit, type AnyFrame, type CsvReadOptions, type Expr,
  type SessionContext } from 'datafusion-typescript';
import { decompress, inferCsvSchema, readCsv } from 'datafusion-typescript/files';
import { typeEquals } from 'datafusion-typescript/arrow';
import { DuckDBError } from '../errors.js';
import { chunks, combineFiles, listInputs, readSchemas, type FileInput } from './file-list.js';
import { fold } from '../sql.js';

// Resolve the common type before decoding. Converting an integer back to
// text after a union would lose the spelling of codes such as 00042.
function commonType(left: D, right: D): D {
  if (left.kind === 'Null') return right;
  if (right.kind === 'Null' || typeEquals(left, right)) return left;
  if ((left.kind === 'Int64' && right.kind === 'Float64') ||
      (left.kind === 'Float64' && right.kind === 'Int64')) return D.Float64;
  if (left.kind === 'Date32' && right.kind === 'Timestamp') return right;
  if (right.kind === 'Date32' && left.kind === 'Timestamp') return left;
  if (left.kind === 'Timestamp' && right.kind === 'Timestamp') {
    const units = ['Second', 'Millisecond', 'Microsecond', 'Nanosecond'];
    return units.indexOf(left.unit) > units.indexOf(right.unit) ? left : right;
  }
  return D.Utf8;
}

function headerNames(fields: readonly Field[], header: boolean) {
  const width = String(fields.length - 1).length;
  const seen = new Map<string, number>();
  return fields.map((field, i) => {
    let name = (header && field.name.trim()) || 'column' + String(i).padStart(width, '0');
    while (seen.has(fold(name))) {
      const key = fold(name), n = seen.get(key)! + 1;
      seen.set(key, n);
      name += '_' + n;
    }
    seen.set(fold(name), 0);
    // DuckDB infers TIMESTAMP regardless of the fractional digits in the sample.
    if (field.type.kind === 'Timestamp') field = field.withType(D.Timestamp('Microsecond', field.type.tz));
    return field.withName(name);
  });
}

async function* decoded(file: FileInput, signal: AbortSignal) {
  const source = chunks(file.store, file.key, signal, 65536);
  try { yield* decompress(source, file.codec); }
  finally { await source.return(undefined); }
}

async function infer(file: FileInput, options: CsvReadOptions, signal: AbortSignal) {
  // Reuse a bounded prefix for spelling checks. A larger sample, including
  // sample_size=-1, can be scanned again with constant working space.
  let prefix: Uint8Array[] | undefined = [], size = 0;
  async function* sample() {
    for await (const chunk of decoded(file, signal)) {
      size += chunk.length;
      if (size > (1 << 20)) prefix = undefined;
      prefix?.push(chunk);
      yield chunk;
    }
  }
  const dialect = { ...options, hasHeader: options.header };
  const { schema, rows } = await inferCsvSchema(sample(), dialect, options.inferRows);
  const fields = headerNames(schema.fields, options.header !== false);
  const numeric = fields.flatMap((f, i) => f.type.kind === 'Int64' || f.type.kind === 'Float64' ? [i] : []);
  const checkHeader = fields.every((f, i) => f.name === schema.fields[i].name);
  if (!numeric.length || !rows) return { fields, checkHeader };

  // Decode the original delimiters, escaped quotes and multiline fields. A
  // sampled prefix can end inside the record immediately after the last row.
  const text = new Schema(fields.map(f => f.withType(D.Utf8)));
  const batchSize = Math.min(rows, 20480);
  const partial = rows === options.inferRows && rows % batchSize !== 0;
  const source = prefix && !partial ? prefix : decoded(file, signal);
  let checked = 0;
  for await (const batch of readCsv(source, text, { ...dialect, projection: numeric, batchSize })) {
    signal.throwIfAborted();
    const count = Math.min(rows - checked, batch.numRows);
    for (const [i, vector] of batch.columns.entries()) {
      const index = numeric[i], field = fields[index];
      if (field.type.kind === 'Utf8') continue;
      for (let j = 0; j < count; j++) {
        const value = vector.get(j);
        if (typeof value === 'string' && /^(?:0\d|\+)/.test(value)) {
          fields[index] = field.withType(D.Utf8);
          break;
        }
      }
    }
    checked += count;
    if (checked === rows || numeric.every(i => fields[i].type.kind === 'Utf8')) break;
  }
  return { fields, checkHeader };
}

export async function scanCsv(ctx: SessionContext, paths: string[], options: CsvReadOptions,
  byName: boolean, filename: string | undefined, signal: AbortSignal): Promise<AnyFrame> {
  const inputs = await listInputs(ctx, paths, 'CSV', signal, options.compression);
  const columns = new Map<string, Field>(), schemas = new Map<string, Awaited<ReturnType<typeof infer>>>();
  const unique = new Map<string, FileInput>();
  for (const file of inputs) if (!unique.has(file.url)) unique.set(file.url, file);
  const samples = readSchemas([...unique.values()], signal, file => infer(file, options, signal));
  for await (const [{ url, path }, inferred] of samples) {
    const { fields } = inferred;
    if (!fields.length) continue;
    for (const field of fields) {
      const key = fold(field.name);
      if (filename && key === fold(filename))
        throw new DuckDBError('BINDER', 'CSV column ' + filename + ' already exists. Choose a different filename alias');
      const prior = columns.get(key);
      if (!byName && schemas.size && !prior)
        throw new DuckDBError('IO', 'Unexpected column ' + field.name + ' in ' + path + '. Use union_by_name=true');
      columns.set(key, prior ? prior.withType(commonType(prior.type, field.type)) : field);
    }
    if (!byName && fields.length !== columns.size)
      throw new DuckDBError('IO', 'Missing CSV columns in ' + path + '. Use union_by_name=true');
    schemas.set(url, inferred);
  }
  if (!columns.size) throw new DuckDBError('IO', 'Expected at least one CSV column');
  const frames: AnyFrame[] = [];
  for (const { url, path, codec } of inputs) {
    signal.throwIfAborted();
    const inferred = schemas.get(url);
    if (!inferred) continue;
    const { fields, checkHeader } = inferred;
    const header = new Map(fields.map(f => [fold(f.name), f.name]));
    // Keep each decoder in the file's physical order. Align names only in
    // the projection and let the planner prune unrequested columns.
    const schema = new Schema(fields.map(f => {
      const { type } = columns.get(fold(f.name))!;
      return f.withType(type.kind === 'Null' ? D.Utf8 : type);
    }));
    // Repeated headers have already received distinct names by position.
    const input = await ctx.readCsv(url, { ...options, schema, compression: codec,
      options: { 'format.check_header': checkHeader } });
    const expressions: Expr[] = [];
    for (const [key, field] of columns) {
      const name = header.get(key);
      if (name !== undefined) expressions.push(col(name).as(field.name));
    }
    if (filename) expressions.push(lit(path).as(filename));
    frames.push(input.select(expressions as [Expr, ...Expr[]]));
  }
  const result = combineFiles(frames, byName);
  return filename && byName ? result.select([...Array.from(columns.values(), f => f.name), filename]) : result;
}
