export { Connection, DuckDB, DuckDB as DuckDBInstance, PreparedStatement, open, type QueryOptions } from './database.js';
export { DuckDBError, type ErrorCode } from './errors.js';
export type { Options } from './executor.js';
export { QueryResult, type Column, type ResultOptions } from './result.js';
export { DataType, Field, Schema, RecordBatch, udf, udaf, asyncUdf, type Literal, type Parameters, type Row } from 'datafusion-typescript';
