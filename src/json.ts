import { extname } from 'node:path/posix';
import { DataType, type AnyFrame, type FileCompression, type FileStore, type SessionContext } from 'datafusion-typescript';
import { ListingTable } from 'datafusion-typescript/engine';
import { decompress } from 'datafusion-typescript/files';
import { checkedTable, compatibleSchema, hasFloat } from './json-compat.js';
import { DuckDBError } from './errors.js';

type Layout = 'array' | 'lines';
interface Input { path: string; layout: Layout; compression: FileCompression; store: FileStore; key: string }

const codecs = new Map<string, FileCompression>([
  ['gz', 'gzip'], ['zst', 'zstd'], ['zstd', 'zstd'], ['bz2', 'bzip2'], ['xz', 'xz'],
]);

// Probes use small reads. Execution reads larger chunks from the same store.
async function* chunks(store: FileStore, path: string, signal: AbortSignal, size = 4096) {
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

async function detect(store: FileStore, path: string, compression: FileCompression, signal: AbortSignal): Promise<Layout> {
  const input = chunks(store, path, signal);
  const decoder = new TextDecoder();
  try {
    for await (const chunk of decompress(input, compression)) {
      const first = decoder.decode(chunk, { stream: true }).trimStart()[0];
      if (first) return first === '[' ? 'array' : 'lines';
    }
    return 'lines';
  } finally { await input.return(undefined); }
}

export async function scanJson(ctx: SessionContext, paths: string[], compression: FileCompression | undefined,
  format: Layout | 'auto', inferRows: number, signal: AbortSignal): Promise<AnyFrame> {
  // Preserve the original integer digits before any SQL grouping, joining or casting.
  const scan = (path: string | string[], layout: Layout, codec?: FileCompression) => {
    const options = { layout, compression: codec, inferRows, wideIntegers: true };
    return ctx.readJson(path, options);
  };
  // A declared field lets the engine resolve globs, literal filenames and store URLs before inferring JSON.
  const probe = { schema: { _: DataType.Null }, compression, wideIntegers: true };
  const { plan } = await ctx.readJson(paths, probe);
  if (plan.kind !== 'tableScan' || !(plan.source instanceof ListingTable))
    throw new DuckDBError('IO', 'Expected a JSON file listing');
  const listing = plan.source;
  const settings = (listing.format as { options?: { wideIntegers?: boolean } }).options;
  const native = settings?.wideIntegers === true;
  if (native && format !== 'auto') return scan(paths, format, compression);
  const inputs = new Map<string, Input>();
  for (const location of listing.urls) {
    signal.throwIfAborted();
    const url = location.isFolder && !location.glob ? location.withGlob('*.' + listing.format.fullExtension) : location;
    const store = ctx.state.stores.get(url.origin)!;
    const matches = await url.files(ctx.state, '');
    if (!matches.length) throw new DuckDBError('IO', 'No JSON files found at ' + url);
    for (const file of matches) {
      const encoded = file.path.split('/').map(encodeURIComponent).join('/').replaceAll('*', '%2A');
      const path = url.origin + '/' + encoded;
      if (inputs.has(path)) continue;
      const codec = compression === undefined
        ? codecs.get(extname(file.path).slice(1).toLowerCase()) ?? 'uncompressed'
        : listing.format.compression!;
      const layout = format === 'auto' ? await detect(store, file.path, codec, signal) : format;
      inputs.set(path, { path, layout, compression: codec, store, key: file.path });
    }
  }

  signal.throwIfAborted();
  const files = [...inputs.values()];
  const first = files[0];
  if (native && paths.length === 1 && files.every(f => f.layout === first.layout && f.compression === first.compression))
    return scan(paths, first.layout, first.compression);

  // A single scan needs one decoder and matching schemas across locations.
  // Match fields by name so empty files and optional fields work in lists too.
  const frames: AnyFrame[] = [];
  for (const file of files) {
    signal.throwIfAborted();
    const frame = await scan(file.path, file.layout, file.compression);
    if (native) { frames.push(frame); continue; }
    const lines = file.layout === 'lines';
    let schema = frame.schema;
    if (schema.fields.some(hasFloat)) {
      const input = chunks(file.store, file.key, signal);
      try { schema = await compatibleSchema(schema, decompress(input, file.compression), lines, inferRows); }
      finally { await input.return(undefined); }
    }
    frames.push(ctx.fromTable(checkedTable(schema, lines, async function* (stop) {
      const input = chunks(file.store, file.key, stop, 1 << 20);
      try { yield* decompress(input, file.compression); }
      finally { await input.return(undefined); }
    })));
  }
  function union(start: number, end: number): AnyFrame {
    if (end - start === 1) return frames[start];
    const mid = Math.floor((start + end) / 2);
    return union(start, mid).unionByName(union(mid, end));
  }
  return union(0, frames.length);
}
