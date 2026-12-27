import { randomUUID } from 'node:crypto';
import type { DataFrame, SessionContext } from 'datafusion-typescript';
import { DuckDBError } from './errors.js';
import { quote, str, tokens, type Token } from './sql.js';

interface Pivot {
  kind: 'pivot';
  column: string;
  values?: string[];
  groups?: string[];
  aggregates: { fn: string; column?: string; alias?: string }[];
}
interface Unpivot { kind: 'unpivot'; columns: string[]; name: string; value: string }
export type Reshape = (Pivot | Unpivot) & { suffix: string };

function invalid(): never {
  throw new DuckDBError('PARSER', 'Expected PIVOT source ON column USING aggregate or UNPIVOT source ON columns INTO NAME name VALUE value');
}
function column(t: Token): string {
  if (t?.kind === 'identifier') return t.text.slice(1, -1).replaceAll('""', '"');
  if (t?.kind === 'word') return t.text.toLowerCase();
  return invalid();
}
function list<T>(items: Token[], read: (t: Token) => T) {
  if (items.length % 2 === 0) invalid();
  const out: T[] = [];
  for (const [i, token] of items.entries()) {
    if (i % 2 === 0) out.push(read(token));
    else if (token.text !== ',') invalid();
  }
  return out;
}

export function parseReshape(sql: string): { sql: string; reshape: Reshape } {
  const all = tokens(sql);
  const on = all.findIndex(t => !t.depth && t.upper === 'ON');
  if (on < 2) invalid();
  const source = 'SELECT * FROM ' + sql.slice(all[0].end, all[on].start);
  const end = all.find(t => t.start > all[on].end && !t.depth && ['ORDER', 'LIMIT', 'OFFSET'].includes(t.upper));
  const suffix = end ? sql.slice(end.start) : '';
  const args = all.slice(on + 1, end ? all.indexOf(end) : undefined);
  if (all[0].upper === 'UNPIVOT') {
    const i = args.findIndex(t => t.upper === 'INTO');
    if (i < 1 || args[i + 1]?.upper !== 'NAME' || args[i + 3]?.upper !== 'VALUE' || i + 5 !== args.length) invalid();
    return { sql: source, reshape: { kind: 'unpivot', columns: list(args.slice(0, i), column),
      name: column(args[i + 2]), value: column(args[i + 4]), suffix } };
  }
  const spec: Reshape = { kind: 'pivot', column: column(args[0]), aggregates: [], suffix };
  let i = 1;
  if (args[i]?.upper === 'IN') {
    const close = args.findIndex(t => t.text === ')' && t.depth === 0);
    if (args[i + 1]?.text !== '(' || close < 0) invalid();
    spec.values = list(args.slice(i + 2, close), t => t.kind === 'string'
      ? t.text.slice(1, -1).replaceAll("''", "'") : column(t));
    i = close + 1;
  }
  if (args[i]?.upper === 'USING') {
    i++;
    for (;;) {
      const fn = column(args[i++]);
      if (!/^[a-z_]\w*$/i.test(fn) || args[i++]?.text !== '(') invalid();
      const arg = args[i++], field = arg?.text === '*' ? undefined : column(arg);
      if (args[i++]?.text !== ')') invalid();
      let alias: string | undefined;
      if (args[i]?.upper === 'AS') { i++; alias = column(args[i++]); }
      spec.aggregates.push({ fn, column: field, alias });
      if (args[i]?.text !== ',') break;
      i++;
    }
  } else spec.aggregates.push({ fn: 'count' });
  if (args[i]?.upper === 'GROUP' && args[i + 1]?.upper === 'BY') spec.groups = list(args.slice(i + 2), column);
  else if (i !== args.length) invalid();
  return { sql: source, reshape: spec };
}

export async function reshapeSQL(ctx: SessionContext, frame: DataFrame, spec: Reshape, signal: AbortSignal): Promise<string> {
  const source = '__reshape_' + randomUUID().replaceAll('-', '');
  const columns = frame.schema.names();
  if (spec.kind === 'unpivot') {
    ctx.register(source, frame);
    const keep = columns.filter(n => !spec.columns.includes(n)).map(quote);
    const names = `unnest([${spec.columns.map(str).join(',')}]) AS ${quote(spec.name)}`;
    const values = `unnest([${spec.columns.map(quote).join(',')}]) AS ${quote(spec.value)}`;
    const inner = `SELECT ${[...keep, names, values].join(', ')} FROM ${source}`;
    return `SELECT * FROM (${inner}) WHERE ${quote(spec.value)} IS NOT NULL ${spec.suffix}`;
  }

  // Dynamic pivots discover keys and aggregate the same materialized input, even for volatile queries.
  ctx.register(source, spec.values ? frame : await frame.cache({ signal }));
  const key = quote(spec.column);
  let values = spec.values;
  if (!values) {
    const keys = await ctx.sql<{ k: string }>(`SELECT DISTINCT CAST(${key} AS VARCHAR) AS k FROM ${source} WHERE ${key} IS NOT NULL ORDER BY k`);
    values = (await keys.toRows({ signal })).map(row => row.k);
  }
  const groups = spec.groups ?? columns.filter(n => n !== spec.column && !spec.aggregates.some(a => a.column === n));
  const output = groups.map(quote);
  for (const value of values) {
    for (const agg of spec.aggregates) {
      const name = agg.alias ?? (spec.aggregates.length > 1 ? agg.fn : '');
      const alias = quote(name ? value + '_' + name : value);
      const aggregate = `${agg.fn}(${agg.column === undefined ? '*' : quote(agg.column)})`;
      output.push(`${aggregate} FILTER (WHERE CAST(${key} AS VARCHAR) = ${str(value)}) AS ${alias}`);
    }
  }
  if (!output.length) throw new DuckDBError('BINDER', 'PIVOT needs one or more output columns');
  const by = groups.length ? 'GROUP BY ' + groups.map(quote).join(', ') : '';
  return `SELECT ${output.join(', ')} FROM ${source} ${by} ${spec.suffix}`;
}
