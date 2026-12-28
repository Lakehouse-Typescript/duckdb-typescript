import { DataType as D, defineTable, RecordBatch, Schema, type DataType, type Field, type Vector } from 'datafusion-typescript';
import { castVector } from 'datafusion-typescript/arrow';
import { inferJsonSchema, readJson } from 'datafusion-typescript/files';
import { DuckDBError } from './errors.js';

// DataFusion 0.1.0 infers Float64 for both wide integers and real numbers.
// Repeat inference only for ambiguous schemas. Shorten long digit runs in the
// sample, keeping keys, strings, decimal points and exponents intact. A column
// that now infers Int64 contained only integers. Execution reads the original bytes.
async function* shortNumbers(input: AsyncIterable<Uint8Array>) {
  let quoted = false, escaped = false, digits = 0, exponent = false;
  for await (const bytes of input) {
    const out = new Uint8Array(bytes.length);
    let n = 0;
    for (const byte of bytes) {
      if (quoted) {
        if (escaped) escaped = false;
        else if (byte === 92) escaped = true;
        else if (byte === 34) quoted = false;
      } else if (byte >= 48 && byte <= 57) {
        if (++digits > 18) continue;
      } else {
        quoted = byte === 34;
        digits = 0;
      }
      // A leading minus makes -0 a Float64 on the older reader. Keep exponent
      // signs so finite values such as 1e-400 also stay finite in the sample.
      if (!quoted && byte === 45 && !exponent) continue;
      exponent = !quoted && (byte === 69 || byte === 101);
      out[n++] = byte;
    }
    if (n) yield out.subarray(0, n);
  }
}

export function hasFloat({ type }: Field): boolean {
  if (type.kind === 'Struct') return type.fields.some(hasFloat);
  if (type.kind === 'List') return hasFloat(type.item);
  return type.kind === 'Float64';
}

function promote(type: DataType, sample: DataType): DataType {
  if (type.kind === 'Float64' && sample.kind === 'Int64') return D.Decimal256(39, 0);
  if (type.kind === 'Struct' && sample.kind === 'Struct')
    return D.Struct(promoteFields(type.fields, sample.fields));
  if (type.kind === 'List' && sample.kind === 'List')
    return D.List(type.item.withType(promote(type.item.type, sample.item.type)));
  return type;
}

function promoteFields(fields: readonly Field[], sample: readonly Field[]) {
  const types = new Map(sample.map(f => [f.name, f.type]));
  return fields.map(f => f.withType(promote(f.type, types.get(f.name) ?? f.type)));
}

export async function compatibleSchema(schema: Schema, input: AsyncIterable<Uint8Array>, lines: boolean, rows: number) {
  const sample = await inferJsonSchema(shortNumbers(input), { newlineDelimited: lines }, rows);
  return new Schema(promoteFields(schema.fields, sample.schema.fields), schema.metadata);
}

// Older integer decoders round an out-of-sample negative overflow back to
// INT64_MIN. Decode integer columns exactly, then apply checked Arrow casts
// before filters, aggregates or SQL casts can hide an out-of-range value.
function exact(type: DataType): DataType {
  if (type.kind === 'Int64') return D.Decimal256(39, 0);
  if (type.kind === 'Struct') return D.Struct(type.fields.map(f => f.withType(exact(f.type))));
  if (type.kind === 'List') return D.List(type.item.withType(exact(type.item.type)));
  return type;
}

function checkRange(vector: Vector) {
  if (vector.type.kind === 'Decimal256') {
    for (const value of vector) {
      if (typeof value === 'bigint' && BigInt.asIntN(128, value) !== value)
        throw new DuckDBError('EXECUTION', 'JSON integer exceeds the signed HUGEINT range');
    }
  }
  for (const child of vector.children) checkRange(child);
}

export function checkedTable(schema: Schema, lines: boolean, open: (signal: AbortSignal) => AsyncIterable<Uint8Array>) {
  const physical = new Schema(schema.fields.map(f => f.withType(exact(f.type))), schema.metadata);
  return defineTable({
    schema,
    async *scan({ columns, signal }) {
      const projection = columns.map(name => schema.indexOf(name));
      const output = schema.project(projection);
      for await (const batch of readJson(open(signal), physical, { newlineDelimited: lines, projection })) {
        const values = batch.columns.map((column, i) => {
          checkRange(column);
          return castVector(column, output.fields[i].type);
        });
        yield new RecordBatch(output, values, batch.numRows);
      }
    },
  });
}
