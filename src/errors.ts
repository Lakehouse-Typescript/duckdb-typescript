import { DataFusionError } from 'datafusion-typescript';

export type ErrorCode = 'PARSER' | 'BINDER' | 'PARAMETER' | 'CATALOG' | 'CONSTRAINT' |
  'TRANSACTION' | 'CONFLICT' | 'IO' | 'READ_ONLY' | 'CLOSED' | 'INTERRUPTED' |
  'UNSUPPORTED' | 'EXECUTION';

export class DuckDBError extends Error {
  readonly code: ErrorCode;
  constructor(code: ErrorCode, message: string, cause?: unknown) {
    super(message, { cause });
    this.name = 'DuckDBError';
    this.code = code;
  }
}

export function asError(error: unknown): DuckDBError {
  if (error instanceof DuckDBError) return error;
  const message = error instanceof Error ? error.message : String(error);
  if (error instanceof DataFusionError) {
    const codes: Partial<Record<typeof error.code, ErrorCode>> = {
      SQL_PARSE: 'PARSER', SCHEMA: 'BINDER', PLAN: 'BINDER', IO: 'IO', PARQUET: 'IO',
      NOT_IMPLEMENTED: 'UNSUPPORTED', CANCELLED: 'INTERRUPTED',
    };
    if (error.code === 'CONFIGURATION' && error.detail.includes('ctx.registerStore('))
      return new DuckDBError('IO', error.detail.replace('ctx.registerStore(', 'db.registerStore('), error);
    const code = /non-nullable|not null constraint/i.test(message) ? 'CONSTRAINT'
      : codes[error.code] ?? 'EXECUTION';
    return new DuckDBError(code, error.detail, error);
  }
  if (error instanceof Error && error.name === 'AbortError') return new DuckDBError('INTERRUPTED', message, error);
  return new DuckDBError(error instanceof Error && 'errno' in error ? 'IO' : 'EXECUTION', message, error);
}
