import { createHash } from 'node:crypto';
import { DuckDBError } from './errors.js';

export const journalMagic = Buffer.from('DTSDB\x00\x02\n');
const pageSize = 4096;
const digestSize = 32;
const emptyDigest = Buffer.alloc(digestSize);
const headerSize = 12 + digestSize;
const invalid = () => new DuckDBError('IO', 'Invalid incremental database record');

export interface Journal {
  snapshot: Buffer;
  end: number;
  commits: number;
}

// A frame contains a checked length, the new size, the preceding snapshot's
// checksum, changed pages, and a checksum over the entire record.
function frame(snapshot: Buffer, previous?: Buffer) {
  const header = Buffer.alloc(headerSize);
  const parts: Buffer[] = [header];
  let size = headerSize + digestSize;
  if (snapshot.length > 0xffffffff) throw new DuckDBError('IO', 'Incremental snapshots must fit in 4 GiB');
  header.writeUInt32LE(snapshot.length, 8);
  if (previous) previous.copy(header, 12, previous.length - digestSize);
  for (let start = 0; start < snapshot.length; start += pageSize) {
    const page = snapshot.subarray(start, start + pageSize);
    if (previous && page.equals(previous.subarray(start, start + page.length))) continue;
    const index = Buffer.alloc(4);
    index.writeUInt32LE(start);
    parts.push(index, page);
    size += 4 + page.length;
  }
  if (size > 0xffffffff) throw new DuckDBError('IO', 'Incremental records must fit in 4 GiB');
  header.writeUInt32LE(size);
  header.writeUInt32LE(~size >>> 0, 4);
  const hash = createHash('sha256');
  for (const part of parts) hash.update(part);
  parts.push(hash.digest());
  return Buffer.concat(parts, size);
}

export function commit(snapshot: Buffer, previous?: Journal) {
  // Periodically replace the file with a single full frame, bounding replay work.
  const append = previous !== undefined && previous.commits < 128 &&
    previous.end < Math.max(4 * 1024 * 1024, 3 * snapshot.length);
  const record = frame(snapshot, append ? previous.snapshot : undefined);
  const bytes = append ? record : Buffer.concat([journalMagic, record]);
  return { bytes, append, journal: {
    snapshot, end: (append ? previous.end : 0) + bytes.length, commits: append ? previous.commits + 1 : 1,
  } };
}

export function replay(data: Buffer): Journal {
  let end = journalMagic.length, commits = 0;
  let snapshot: Buffer = Buffer.alloc(0);
  while (end + 8 <= data.length) {
    const size = data.readUInt32LE(end);
    if (size < headerSize + digestSize || data.readUInt32LE(end + 4) !== (~size >>> 0)) throw invalid();
    if (end + size > data.length) break; // An interrupted append never published its complete frame.
    const body = data.subarray(end, end + size - digestSize);
    const checksum = data.subarray(end + size - digestSize, end + size);
    if (!createHash('sha256').update(body).digest().equals(checksum))
      throw new DuckDBError('IO', 'Incremental record checksum mismatch');
    const length = body.readUInt32LE(8);
    if (length < digestSize || length > snapshot.length + body.length - headerSize ||
        !body.subarray(12, headerSize).equals(commits ? snapshot.subarray(-digestSize) : emptyDigest))
      throw invalid();
    const next = length === snapshot.length ? snapshot : Buffer.alloc(length);
    if (next !== snapshot) snapshot.copy(next);
    let last = -1;
    for (let pos = headerSize; pos < body.length;) {
      if (pos + 4 > body.length) throw invalid();
      const offset = body.readUInt32LE(pos);
      pos += 4;
      const count = Math.min(pageSize, length - offset);
      if (offset % pageSize || offset <= last || count <= 0 || pos + count > body.length) throw invalid();
      body.copy(next, offset, pos, pos + count);
      last = offset;
      pos += count;
    }
    snapshot = next;
    end += size;
    commits++;
  }
  if (!commits) throw invalid();
  return { snapshot, end, commits };
}
