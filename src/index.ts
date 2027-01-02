export { Connection, DuckDB, DuckDB as DuckDBInstance, PreparedStatement, open, type QueryOptions } from './database.js';
export { DuckDBError, type ErrorCode, isDuckDBError } from './errors.js';
export type { DuckLakeSnapshot, PaimonSnapshot, PaimonField } from './files/snapshots.js';
export type { Options } from './executor.js';
export { openDalStore, type OpenDALReader, type StoreRegistration, type ObjectMetadata } from './stores.js';
export type { FileInfo, FileStore } from 'datafusion-typescript';
export { QueryResult, type Column, type ResultOptions } from './result.js';
export { DataType, Field, Schema, RecordBatch, udf, udaf, asyncUdf, type Literal, type Parameters, type Row } from 'datafusion-typescript';
