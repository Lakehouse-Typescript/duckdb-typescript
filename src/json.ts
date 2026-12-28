import { extname } from 'node:path/posix';
import { DataType, type AnyFrame, type FileCompression, type FileStore, type SessionContext } from 'datafusion-typescript';
import { ListingTable } from 'datafusion-typescript/engine';
import { decompress } from 'datafusion-typescript/files';
import { DuckDBError } from './errors.js';

type Layout = 'array' | 'lines';
interface Input { path: string; layout: Layout; compression: FileCompression }

const codecs = new Map<string, FileCompression>([
  ['gz', 'gzip'], ['zst', 'zstd'], ['zstd', 'zstd'], ['bz2', 'bzip2'], ['xz', 'xz'],
]);

// Read a bounded prefix at a time. A compressed stream may read ahead of the first decoded byte.
async function* prefix(store: FileStore, path: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const source = await store.open(path);
  try {
    for (let offset = 0; offset < source.size; offset += 4096) {
      signal.throwIfAborted();
      const chunk = await source.read(offset, Math.min(4096, source.size - offset));
      signal.throwIfAborted();
      yield chunk;
    }
  } finally { await source.close?.(); }
}

async function detect(store: FileStore, path: string, compression: FileCompression, signal: AbortSignal): Promise<Layout> {
  const input = prefix(store, path, signal);
  const decoder = new TextDecoder();
  try {
    for await (const chunk of decompress(input, compression)) {
      const first = decoder.decode(chunk, { stream: true }).trimStart()[0];
      if (first) return first === '[' ? 'array' : 'lines';
    }
    return 'lines';
  } finally { await input.return(undefined); }
}

export async function autoJson(ctx: SessionContext, paths: string[], compression: FileCompression | undefined,
  signal: AbortSignal): Promise<AnyFrame> {
  // A declared field lets the engine resolve globs, literal filenames and store URLs before inferring JSON.
  const { plan } = await ctx.readJson(paths, { schema: { _: DataType.Null }, compression });
  if (plan.kind !== 'tableScan' || !(plan.source instanceof ListingTable))
    throw new DuckDBError('IO', 'Expected a JSON file listing');
  const listing = plan.source;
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
      const layout = await detect(store, file.path, codec, signal);
      inputs.set(path, { path, layout, compression: codec });
    }
  }

  signal.throwIfAborted();
  const files = [...inputs.values()];
  const first = files[0];
  if (paths.length === 1 && files.every(f => f.layout === first.layout && f.compression === first.compression))
    return ctx.readJson(paths, { layout: first.layout, compression: first.compression });

  // A single scan needs one decoder and matching schemas across locations.
  // Match fields by name so empty files and optional fields work in lists too.
  const frames: AnyFrame[] = [];
  for (const file of files) {
    signal.throwIfAborted();
    frames.push(await ctx.readJson(file.path, { layout: file.layout, compression: file.compression }));
  }
  function union(start: number, end: number): AnyFrame {
    if (end - start === 1) return frames[start];
    const mid = Math.floor((start + end) / 2);
    return union(start, mid).unionByName(union(mid, end));
  }
  return union(0, frames.length);
}
