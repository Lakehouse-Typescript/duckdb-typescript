import type { Literal, Parameters } from 'datafusion-typescript';
import type { Statement } from 'datafusion-typescript/engine';
import { DuckDBError } from './errors.js';

export type Of<K extends Statement['k']> = Extract<Statement, { k: K }>;
export type Query = Of<'query'>['query'];
export type Select = Extract<Query['body'], { k: 'select' }>;
export type Expr = NonNullable<Select['where']>;
export type Call = Extract<Expr, { k: 'function' }>;
export type Ident = Call['name'][number];
export type Relation = Extract<Select['from'][number]['relation'], { k: 'table' }>;
export const ident = (value: string): Ident => ({ value, quote: '"' });
export const quote = (name: string) => '"' + name.replaceAll('"', '""') + '"';
export const str = (value: string) => "'" + value.replaceAll("'", "''") + "'";
export const fold = (s: string) => s.replace(/[A-Z]/g, c => c.toLowerCase());
export const nameOf = (id: Ident) => id.quote ? id.value : fold(id.value);

// DuckDB's INT8 means BIGINT, while UINT8 means UTINYINT.
export const integerAliases = new Map(Object.entries({
  INT1: 'TINYINT', SHORT: 'SMALLINT', INT16: 'SMALLINT', INT32: 'INTEGER', INTEGRAL: 'INTEGER',
  SIGNED: 'INTEGER', INT64: 'BIGINT', LONG: 'BIGINT', OID: 'BIGINT', INT128: 'HUGEINT',
  UINT8: 'UTINYINT', UINT16: 'USMALLINT', UINT32: 'UINTEGER', UINT64: 'UBIGINT',
}));

export interface Token {
  text: string;
  upper: string;
  start: number;
  end: number;
  depth: number;
  kind: 'word' | 'identifier' | 'string' | 'parameter' | 'symbol';
}

// Keep offsets in the original text so rewriting a clause leaves literals and comments intact.
export function tokens(sql: string): Token[] {
  const out: Token[] = [];
  let i = 0, depth = 0;
  while (i < sql.length) {
    const start = i, c = sql[i++];
    if (/\s/.test(c)) continue;
    if (c === '-' && sql[i] === '-') {
      while (i < sql.length && sql[i] !== '\n' && sql[i] !== '\r') i++;
      continue;
    }
    if (c === '/' && sql[i] === '*') {
      i++;
      let level = 1;
      while (i < sql.length && level) {
        if (sql.startsWith('/*', i)) { level++; i += 2; }
        else if (sql.startsWith('*/', i)) { level--; i += 2; }
        else i++;
      }
      if (level) throw new DuckDBError('PARSER', 'Unterminated block comment');
      continue;
    }
    let kind: Token['kind'] = 'symbol';
    if (c === "'" || c === '"' || c === '`') {
      kind = c === "'" ? 'string' : 'identifier';
      const escaped = c === "'" && /[Ee]/.test(sql[start - 1] ?? '') && !/\w/.test(sql[start - 2] ?? '');
      for (;;) {
        if (i >= sql.length) throw new DuckDBError('PARSER', 'Unterminated quoted value');
        const next = sql[i++];
        if (escaped && next === '\\') { i++; continue; }
        if (next !== c) continue;
        if (sql[i] !== c) break;
        i++;
      }
    } else if (c === '$') {
      const tag = /^\$(?:[a-z_]\w*)?\$/i.exec(sql.slice(start))?.[0];
      if (tag) {
        kind = 'string';
        const close = sql.indexOf(tag, start + tag.length);
        if (close < 0) throw new DuckDBError('PARSER', 'Unterminated dollar-quoted string');
        i = close + tag.length;
      } else {
        kind = 'parameter';
        while (i < sql.length && /\w/.test(sql[i])) i++;
      }
    } else if (c === '?') kind = 'parameter';
    else if (/[\w\p{L}]/u.test(c)) {
      kind = 'word';
      while (i < sql.length && /[\w$\p{L}]/u.test(sql[i])) i++;
    }
    if (c === ')') depth--;
    const text = sql.slice(start, i);
    out.push({ text, upper: kind === 'word' ? text.toUpperCase() : text, start, end: i, kind, depth });
    if (c === '(') depth++;
  }
  return out;
}

export function splitSQL(sql: string): string[] {
  const parts: string[] = [];
  let start = 0, active = false;
  for (const t of tokens(sql)) {
    if (t.text !== ';') { active = true; continue; }
    if (active) parts.push(sql.slice(start, t.start).trim());
    start = t.end;
    active = false;
  }
  if (active) parts.push(sql.slice(start).trim());
  return parts;
}

export interface Edit { start: number; end: number; value: string }
export function edit(sql: string, changes: Edit[]): string {
  let at = 0, result = '';
  for (const change of changes.sort((a, b) => a.start - b.start)) {
    result += sql.slice(at, change.start) + change.value;
    at = change.end;
  }
  return result + sql.slice(at);
}

export function normalizeSQL(sql: string): string {
  const all = tokens(sql), changes: Edit[] = [];
  let n = 0;
  // The shared parser handles a single comment level. Blank out nested comments too.
  let last = 0;
  for (const t of all) {
    const gap = sql.slice(last, t.start);
    if (gap.includes('/*')) changes.push({ start: last, end: t.start, value: gap.replace(/[^\n]/g, ' ') });
    last = t.end;
  }
  if (sql.slice(last).includes('/*')) changes.push({ start: last, end: sql.length, value: '' });
  for (const [i, t] of all.entries()) {
    // Some type names parse as column names followed by a quoted alias.
    // Spell a typed literal as CAST so all widths use the same conversion.
    const next = all[i + 1];
    if (next?.kind === 'string' && t.kind === 'word' && !['.', ':', 'AS', 'FROM', 'JOIN'].includes(all[i - 1]?.upper) &&
        (integerAliases.has(t.upper) || /^(U?(TINYINT|SMALLINT|INT|INTEGER|BIGINT)|INT[248]|HUGEINT|TIMESTAMP_(S|MS|NS))$/.test(t.upper))) {
      changes.push({ ...t, value: 'CAST(' }, { start: next.end, end: next.end, value: ' AS ' + t.upper + ')' });
    }
    if (t.upper === 'ASOF') {
      const outer = all[i + 1]?.upper === 'LEFT';
      const join = i + (outer ? 2 : 1);
      if (all[join]?.upper === 'JOIN') {
        const clause = all.slice(join + 1).find(x => x.depth === t.depth &&
          ['ON', 'USING', 'MATCH_CONDITION', 'WHERE', 'JOIN'].includes(x.upper));
        if (clause?.upper === 'ON' || clause?.upper === 'USING') {
          if (outer) changes.push({ ...all[i + 1], value: '' });
          changes.push({ start: clause.start, end: clause.start,
            value: `MATCH_CONDITION(__asof_${outer ? 'left' : 'inner'}) ` });
        }
      }
    }
    if (t.upper === 'FILTER' && all[i - 1]?.text === ')' && all[i + 1]?.text === '(' && all[i + 2]?.upper !== 'WHERE') {
      const at = all[i + 1].end;
      changes.push({ start: at, end: at, value: 'WHERE ' });
    }
    if (t.text === '?') changes.push({ ...t, value: '$' + ++n });
    if (t.text === '*' && all[i + 1]?.text === '*' && t.end === all[i + 1].start) {
      changes.push({ start: t.start, end: t.end + 1, value: '^' });
    }
    // FROM-first queries can omit SELECT, including before a WHERE clause.
    if (t.upper === 'FROM' && (!i || ['(', 'AS', 'UNION', 'ALL', 'EXPLAIN'].includes(all[i - 1].upper))) {
      const rest = all.slice(i + 1).find(v => v.depth < t.depth ||
        (v.depth === t.depth && ['SELECT', 'WHERE', 'GROUP', 'ORDER', 'LIMIT', 'QUALIFY', 'UNION'].includes(v.upper)));
      if (rest?.upper !== 'SELECT') changes.push({ start: t.start, end: t.start, value: 'SELECT * ' });
    }
  }
  if (n && all.some(t => t.kind === 'parameter' && t.text !== '?'))
    throw new DuckDBError('PARAMETER', 'Use a single parameter style per statement');
  return edit(sql, changes);
}

export const stringExpr = (text: string): Expr => ({ k: 'value', value: { k: 'string', text } });
export const numberExpr = (value: number | bigint): Expr => ({
  k: 'value', value: { k: 'number', text: String(value), long: false },
});
export const cast = (expr: Expr, name: string): Expr => ({
  k: 'cast', kind: 'CAST', expr, format: false,
  type: { k: 'plain', name, args: [], unsigned: false, tz: 'none' },
});

function literal(v: Literal): Expr {
  if (v === null) return { k: 'value', value: { k: 'null' } };
  if (typeof v === 'string') return stringExpr(v);
  if (typeof v === 'boolean') return { k: 'value', value: { k: 'bool', value: v } };
  if (typeof v === 'bigint') {
    if (BigInt.asIntN(128, v) !== v) throw new DuckDBError('PARAMETER', 'Integer exceeds the signed HUGEINT range');
    return cast(stringExpr(String(v)), BigInt.asIntN(64, v) === v ? 'BIGINT' : 'HUGEINT');
  }
  if (typeof v === 'number') {
    if (!Number.isFinite(v)) return cast(stringExpr(String(v)), 'DOUBLE');
    if (Number.isInteger(v) && !Number.isSafeInteger(v))
      throw new DuckDBError('PARAMETER', 'Use bigint for integers outside the safe number range');
    const magnitude: Expr & { boundDecimal?: true } = numberExpr(Math.abs(v));
    if (!Number.isInteger(v)) {
      // Decimal256 has room for 76 places. Smaller fractions still fit in a DOUBLE.
      const text = String(v);
      const exponent = /(?:\.(\d+))?e-(\d+)$/.exec(text);
      if (exponent && Number(exponent[2]) + (exponent[1]?.length ?? 0) > 76)
        return cast(stringExpr(text), 'DOUBLE');
      // JavaScript can print a decimal parameter in scientific notation.
      // Keep the original text for its column name and the decimal type for planning.
      if (exponent) magnitude.boundDecimal = true;
    }
    // The parser represents a leading minus as an operator on an unsigned token.
    return v < 0 ? { k: 'unary', op: '-', expr: magnitude } : magnitude;
  }
  if (v instanceof Date) {
    if (!Number.isFinite(v.getTime())) throw new DuckDBError('PARAMETER', 'Invalid Date');
    return cast(stringExpr(v.toISOString()), 'TIMESTAMP');
  }
  if (v instanceof Uint8Array) return { k: 'value', value: { k: 'hex', text: Buffer.from(v).toString('hex') } };
  if (Array.isArray(v)) return { k: 'array', items: v.map(literal) };
  if (typeof v === 'object' && [null, Object.prototype].includes(Object.getPrototypeOf(v)))
    return { k: 'dictionary', entries: Object.entries(v).map(([name, x]) => ({ key: ident(name), value: literal(x) })) };
  throw new DuckDBError('PARAMETER', 'Expected a SQL value. Use null for a missing value');
}

// Parser nodes are plain data. Visit children first and leave the parser's tree reusable.
export function transform<T>(root: T, visit: (node: Record<string, unknown>) => unknown,
  skip?: (node: Record<string, unknown>) => boolean): T {
  function walk(value: unknown): unknown {
    if (!value || typeof value !== 'object') return value;
    if (Array.isArray(value)) return value.map(walk);
    if (skip?.(value as Record<string, unknown>)) return value;
    const node: Record<string, unknown> = {};
    for (const [key, child] of Object.entries(value)) node[key] = walk(child);
    return visit(node);
  }
  return walk(root) as T;
}

export function bind<T>(statement: T, params: Parameters = []): T {
  const values = new Map<string, Literal>();
  if (Array.isArray(params)) params.forEach((x, i) => values.set(String(i + 1), x));
  else for (const [key, value] of Object.entries(params)) values.set(key.replace(/^\$/, ''), value);
  const used = new Set<string>();
  const bound = transform(statement, node => {
    if (node.k !== 'value') return node;
    const value = node.value as { k: string; text: string };
    if (value.k !== 'placeholder') return node;
    const name = value.text.slice(1);
    if (!values.has(name)) throw new DuckDBError('PARAMETER', 'Missing parameter ' + value.text);
    used.add(name);
    return literal(values.get(name)!);
  });
  for (const name of values.keys()) {
    if (!used.has(name)) throw new DuckDBError('PARAMETER', 'Unused parameter $' + name);
  }
  return bound;
}
