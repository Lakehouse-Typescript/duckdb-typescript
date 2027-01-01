import type { FileInfo, FileStore } from 'datafusion-typescript';
import { DuckDBError } from './errors.js';

/** A factory receives the current statement's cancellation signal. */
export type StoreRegistration = FileStore | ((signal: AbortSignal) => FileStore);

export function storeOrigin(url: string): string {
  const parsed = URL.parse(url);
  if (!parsed?.host || parsed.protocol === 'file:' || parsed.username || parsed.password ||
      !/^[a-z][a-z0-9+.-]*:\/\/[^/?#@\s]+\/?$/i.test(url))
    throw new DuckDBError('PARAMETER', 'Expected a store origin such as s3://warehouse');
  return parsed.protocol + '//' + parsed.host;
}

export interface ObjectMetadata {
  readonly contentLength: bigint | number | null;
  readonly lastModified?: string | null;
  isFile(): boolean;
}

/** The read operations used from an opendal-typescript Operator. */
export interface OpenDALReader {
  stat(path: string, options: { signal: AbortSignal }): Promise<ObjectMetadata>;
  list(path: string, options: { recursive: boolean; signal: AbortSignal }):
    Promise<readonly { path(): string; metadata(): ObjectMetadata }[]>;
  openRangeSource(path: string, options: { signal: AbortSignal }): Promise<{
    readonly size: number;
    readRange(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
  }>;
}

/** Bind an operator's root to a SQL store. The caller owns the operator. */
export function openDalStore(operator: OpenDALReader): (signal: AbortSignal) => FileStore {
  return signal => {
    async function describe(path: string, meta: ObjectMetadata): Promise<FileInfo> {
      const size = meta.contentLength == null ? (await operator.openRangeSource(path, { signal })).size
        : Number(meta.contentLength);
      if (!Number.isSafeInteger(size) || size < 0)
        throw new DuckDBError('IO', 'Invalid file size for ' + path);
      const modified = Date.parse(meta.lastModified ?? '');
      return { path, size, modified: Number.isFinite(modified) ? modified : 0 };
    }
    return {
      async info(path) {
        try {
          const meta = await operator.stat(path, { signal });
          return meta.isFile() ? await describe(path, meta) : null;
        } catch (error) {
          if (error instanceof Error && 'code' in error && error.code === 'NotFound') return null;
          throw error;
        }
      },
      async list(directory) {
        const prefix = directory && !directory.endsWith('/') ? directory + '/' : directory || '/';
        const files: FileInfo[] = [];
        for (const entry of await operator.list(prefix, { recursive: true, signal })) {
          const meta = entry.metadata();
          if (meta.isFile()) files.push(await describe(entry.path(), meta));
        }
        return files;
      },
      async open(path) {
        const file = await operator.openRangeSource(path, { signal });
        return { size: file.size, read: (offset, length) => file.readRange(offset, length, signal) };
      },
      create() { throw new DuckDBError('READ_ONLY', 'OpenDAL scans use a read-only store'); },
    };
  };
}
