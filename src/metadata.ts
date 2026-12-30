import { randomUUID } from 'node:crypto';
import { DataType as D, Field, Schema, type Row, type SessionContext } from 'datafusion-typescript';
import { TableRef, type Statement } from 'datafusion-typescript/engine';
import { parts, rowCount, schemaOf, type Catalog, type Entries, type Table } from './catalog.js';
import { label } from './dialect.js';
import { DuckDBError } from './errors.js';
import { sqlType } from './result.js';
import { fold, ident, nameOf, quote, transform, type Relation } from './sql.js';

const { Utf8: text, Boolean: bool, Int64: int } = D;
const common = { database_name: text, schema_name: text, internal: bool };
const columns = { column_name: text, column_default: text, data_type: text };
const info = { table_catalog: text, table_schema: text, table_name: text };
const descriptions = new Map<string, Record<string, D>>([
  ['duckdb_tables', { ...common, table_name: text, temporary: bool, has_primary_key: bool, estimated_size: int, column_count: int, sql: text }],
  ['duckdb_views', { ...common, view_name: text, temporary: bool, column_count: int, sql: text }],
  ['duckdb_columns', { ...common, table_name: text, ...columns, column_index: int, is_nullable: bool }],
  ['duckdb_schemas', common],
  ['pragma_table_info', { cid: int, name: text, type: text, notnull: bool, dflt_value: text, pk: bool }],
  ['information_schema.tables', { ...info, table_type: text }],
  ['information_schema.columns', { ...info, ...columns, ordinal_position: int, is_nullable: text }],
  ['information_schema.views', { ...info, view_definition: text }],
  ['information_schema.schemata', { catalog_name: text, schema_name: text }],
]);

export function defaultText(table: Table | undefined, i: number): string | null {
  const value = table?.definition?.columns[i]?.options.find(o => o.k === 'default');
  return value?.k === 'default' ? label(value.expr) ?? null : null;
}

function tableSQL(schema: string, name: string, entry: Table, temporary: boolean) {
  const table = entry.table;
  const definitions = table.schema.fields.map((f, i) => {
    const d = defaultText(entry, i);
    return quote(f.name) + ' ' + sqlType(f.type) + (f.nullable ? '' : ' NOT NULL') + (d === null ? '' : ' DEFAULT ' + d);
  });
  for (const constraint of table.constraints) {
    const names = constraint.columns.map(i => quote(table.schema.fields[i].name));
    definitions.push((constraint.kind === 'primaryKey' ? 'PRIMARY KEY' : 'UNIQUE') + ' (' + names.join(', ') + ')');
  }
  for (const check of entry.checks ?? []) definitions.push('CHECK (' + check.text + ')');
  const prefix = schema === 'main' ? '' : quote(schema) + '.';
  return `CREATE ${temporary ? 'TEMP ' : ''}TABLE ${prefix}${quote(name)}(${definitions.join(', ')});`;
}

function records(name: string, catalog: Catalog, visible: Entries, temporary: Entries, ref?: TableRef): Row[] {
  if (name === 'duckdb_schemas' || name === 'information_schema.schemata')
    return Array.from(catalog.schemas, schema_name => name === 'duckdb_schemas'
      ? { database_name: 'memory', schema_name, internal: false } : { catalog_name: 'memory', schema_name });
  const rows: Row[] = [];
  for (const [key, entry] of visible) {
    const [schema, table] = parts(key), temp = temporary.has(key);
    if (ref && (fold(table) !== fold(ref.table) || fold(schema) !== fold(ref.schema ?? 'main'))) continue;
    const common = { database_name: temp ? 'temp' : 'memory', schema_name: schema, internal: false };
    const info = { table_catalog: common.database_name, table_schema: schema, table_name: table };
    const { fields } = schemaOf(entry);
    if (name === 'duckdb_tables' && entry.kind === 'table') {
      rows.push({ ...common, table_name: table, temporary: temp, column_count: fields.length, estimated_size: rowCount(entry.table),
        has_primary_key: entry.table.constraints.some(k => k.kind === 'primaryKey'), sql: tableSQL(schema, table, entry, temp) });
    } else if (name === 'duckdb_tables' && entry.kind === 'scan') {
      rows.push({ ...common, table_name: table, temporary: true, column_count: fields.length,
        estimated_size: null, has_primary_key: false, sql: null });
    } else if (name === 'duckdb_views' && entry.kind === 'view') {
      rows.push({ ...common, view_name: table, temporary: temp, column_count: fields.length, sql: entry.definition.text });
    } else if (name === 'information_schema.tables') {
      rows.push({ ...info, table_type: entry.kind === 'view' ? 'VIEW' : temp ? 'LOCAL TEMPORARY' : 'BASE TABLE' });
    } else if (name === 'information_schema.views' && entry.kind === 'view') {
      rows.push({ ...info, view_definition: entry.definition.text });
    } else if (['duckdb_columns', 'information_schema.columns', 'pragma_table_info'].includes(name)) {
      for (const [i, field] of fields.entries()) {
        const source = entry.kind === 'table' ? entry : undefined;
        const column = { column_name: field.name, data_type: sqlType(field.type), column_default: defaultText(source, i) };
        if (name === 'information_schema.columns')
          rows.push({ ...info, ...column, ordinal_position: i + 1, is_nullable: field.nullable ? 'YES' : 'NO' });
        else if (name === 'duckdb_columns')
          rows.push({ ...common, table_name: table, ...column, column_index: i + 1, is_nullable: field.nullable });
        else rows.push({ cid: i, name: field.name, type: column.data_type, notnull: !field.nullable, dflt_value: column.column_default,
          pk: source?.table.constraints.some(k => k.kind === 'primaryKey' && k.columns.includes(i)) ?? false });
      }
    }
  }
  if (ref && !rows.length) throw new DuckDBError('CATALOG', 'Unknown table ' + ref.table);
  return rows;
}

export function metadata(ctx: SessionContext, statement: Statement, catalog: Catalog, visible: Entries, temporary: Entries) {
  return transform(statement, node => {
    if (node.k !== 'table' || !('args' in node)) return node;
    const table = node as unknown as Relation;
    const name = table.name.map(nameOf).join('.');
    const definition = descriptions.get(name);
    if (!definition || (table.args === null && !name.startsWith('information_schema.'))) return node;
    let ref: TableRef | undefined;
    if (name === 'pragma_table_info') {
      const expr = table.args?.[0]?.value;
      if (expr?.k !== 'value' || expr.value.k !== 'string' || table.args?.length !== 1)
        throw new DuckDBError('BINDER', 'pragma_table_info expects a table name');
      ref = TableRef.parse(expr.value.text);
    } else if (table.args?.length) throw new DuckDBError('BINDER', name + ' takes zero arguments');
    const rows = records(name, catalog, visible, temporary, ref);
    const schema = new Schema(Object.entries(definition).map(([n, type]) => new Field(n, type)));
    const source = '__metadata_' + randomUUID().replaceAll('-', '');
    ctx.register(source, ctx.fromRows(rows, schema));
    return { ...table, name: [ident(source)], args: null,
      alias: table.alias ?? { name: table.name.at(-1), columns: [] } };
  });
}
