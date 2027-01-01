import { existsSync } from 'node:fs';
import { isAbsolute, relative } from 'node:path';
import { extname } from 'node:path/posix';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { DataType, type AnyFrame, type FileCompression, type FileStore, type SessionContext } from 'datafusion-typescript';
import { ListingTable } from 'datafusion-typescript/engine';
import { DuckDBError } from '../errors.js';

const codecs = new Map<string, FileCompression>([
  ['gz', 'gzip'], ['zst', 'zstd'], ['zstd', 'zstd'], ['bz2', 'bzip2'], ['xz', 'xz'],
]);

export function codecFor(path: string) {
  return codecs.get(extname(path).slice(1).toLowerCase()) ?? 'uncompressed';
}

// Probes use small reads. Execution reads larger chunks from the same store.
export async function* chunks(store: FileStore, path: string, signal: AbortSignal, size = 4096) {
  signal.throwIfAborted();
  const source = await store.open(path);
  try {
    for (let offset = 0; offset < source.size; offset += size) {
      signal.throwIfAborted();
      const chunk = await source.read(offset, Math.min(size, source.size - offset));
      signal.throwIfAborted();
      yield chunk;
    }
  } finally { await source.close?.(); }
}

export interface FileInput {
  url: string;
  path: string;
  store: FileStore;
  key: string;
  codec: FileCompression;
}

// Bound the number of open samples and wait for their cleanup before reporting
// errors. Input order determines both the first error and the merged schema.
export async function* readSchemas<T>(files: FileInput[], signal: AbortSignal,
  read: (file: FileInput) => PromiseLike<T>) {
  const width = 4;
  for (let start = 0; start < files.length; start += width) {
    signal.throwIfAborted();
    const group = files.slice(start, start + width);
    const results = await Promise.allSettled(group.map(async file => read(file)));
    for (const [i, result] of results.entries()) {
      signal.throwIfAborted();
      if (result.status === 'rejected') throw result.reason;
      yield [group[i], result.value] as const;
    }
  }
}

// DataFusion 0.1.0 escapes a literal hyphen outside a character class in Unicode regexes.
// Express it as a one-character class, preserving ranges such as [0-9] and literal local paths.
export function fileLocation(path: string): string {
  const first = path.search(/[?*[]/);
  if (first < 0) return path;
  const start = path.lastIndexOf('/', first) + 1;
  const pattern = path.slice(start);
  if (!pattern.includes('-')) return path;
  if (!URL.canParse(path) && existsSync(path)) return pathToFileURL(path).href;
  return path.slice(0, start) + pattern.replace(/\[!?\]?[^\]]*\]|-/g, token => token === '-' ? '[-]' : token);
}

async function files(ctx: SessionContext, path: string, format: 'Parquet' | 'CSV', signal: AbortSignal,
  compression?: FileCompression): Promise<FileInput[]> {
  // Let the registered store resolve the glob before inferring each file's own schema.
  const schema = { _: DataType.Null }, locationName = fileLocation(path);
  const { plan } = format === 'CSV' ? await ctx.readCsv(locationName, { schema, compression })
    : await ctx.readParquet(locationName, { schema });
  if (plan.kind !== 'tableScan' || !(plan.source instanceof ListingTable))
    throw new DuckDBError('IO', 'Expected a ' + format + ' file listing');
  const inputs: FileInput[] = [];
  for (const location of plan.source.urls) {
    signal.throwIfAborted();
    const suffix = location.isCollection && !location.glob ? '.' + plan.source.format.fullExtension : '';
    for (const file of await location.files(ctx.state, suffix)) {
      const encoded = file.path.split('/').map(encodeURIComponent).join('/').replaceAll('*', '%2A');
      const url = location.origin + '/' + encoded;
      let filename = location.origin === 'file://' ? fileURLToPath(url) : location.origin + '/' + file.path;
      if (location.origin === 'file://' && !isAbsolute(path) && !URL.canParse(path))
        filename = location.isCollection || location.glob ? relative(process.cwd(), filename) : path;
      const codec = compression === undefined ? codecFor(file.path) : plan.source.format.compression!;
      inputs.push({ url, path: filename, key: file.path, store: ctx.state.stores.get(location.origin)!, codec });
    }
  }
  if (!inputs.length) throw new DuckDBError('IO', 'No ' + format + ' files found at ' + path);
  return inputs;
}

export async function listInputs(ctx: SessionContext, paths: string[], format: 'Parquet' | 'CSV',
  signal: AbortSignal, compression?: FileCompression) {
  // Repeated paths contribute rows once per occurrence, with one listing per distinct path.
  const listings = new Map<string, FileInput[]>();
  for (const path of new Set(paths)) {
    signal.throwIfAborted();
    listings.set(path, await files(ctx, path, format, signal, compression));
  }
  return paths.flatMap(path => listings.get(path)!);
}

// A balanced plan keeps the call stack shallow for long file lists. Each leaf remains a lazy scan.
export function combineFiles(frames: AnyFrame[], byName: boolean) {
  function combine(start: number, end: number): AnyFrame {
    if (end - start === 1) return frames[start];
    const mid = Math.floor((start + end) / 2);
    const left = combine(start, mid), right = combine(mid, end);
    return byName ? left.unionByName(right) : left.union(right);
  }
  return combine(0, frames.length);
}
