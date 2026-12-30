import { renames } from './wildcard.js';
import type { Names } from '../names.js';
import { DuckDBError } from '../errors.js';
import { edit, fold, ident, nameOf, str, tokens, transform, type Call, type Edit, type Expr, type Select } from '../sql.js';

// The parser drops wildcard modifiers inside a function call. Keep the
// names as string literals so binding can match them to the current schema.
export function columnSyntax(sql: string): string {
  if (!/columns\s*\(/i.test(sql)) return sql;
  const all = tokens(sql), edits: Edit[] = [];
  for (const [i, token] of all.entries()) {
    if (token.upper !== 'COLUMNS' || all[i+1]?.text !== '(' || all[i+2]?.text !== '*' || all[i+3]?.text === ')') continue;
    let j = i + 3;
    const excluded: string[] = [], renamed: string[] = [];
    if (all[j]?.upper === 'EXCLUDE') {
      const list = all[++j]?.text === '(';
      if (list) j++;
      for (;;) {
        const t = all[j++];
        if (t?.kind !== 'word' && t?.kind !== 'identifier') throw new DuckDBError('PARSER', 'Expected a column name after EXCLUDE');
        excluded.push(t.kind === 'word' ? t.text : t.text.slice(1, -1).replaceAll('""', '"'));
        if (!list || all[j]?.text !== ',') break;
        j++;
      }
      if (list && all[j++]?.text !== ')') throw new DuckDBError('PARSER', 'Invalid COLUMNS exclusion list');
    }
    if (all[j]?.upper === 'RENAME') {
      const { names, end } = renames(all, j);
      const omitted = new Set(excluded.map(fold));
      for (const { from, to, qualifier } of names) {
        if (omitted.has(fold(from.value))) throw new DuckDBError('PARSER', 'Conflicting star modifiers for ' + from.value);
        renamed.push(qualifier ?? '', from.value, to.value);
      }
      j = end;
    }
    if (all[j]?.text !== ')') throw new DuckDBError('UNSUPPORTED', 'Expected COLUMNS(* EXCLUDE names RENAME names)');
    const args = [excluded, renamed].map(values => '[' + values.map(str).join(',') + ']');
    edits.push({ start: token.start, end: all[j].end, value: '__duck_columns_except(' + args.join(',') + ')' });
  }
  return edit(sql, edits);
}

interface Match { field: string; captures?: RegExpExecArray; rename?: string }
type Owner = (qualifier: string, field: string) => boolean;
function strings(arg: Call['args'][number]['value']) {
  if (arg.k !== 'array') throw new DuckDBError('BINDER', 'Expected a list of column names');
  return arg.items.map(item => {
    if (item.k !== 'value' || item.value.k !== 'string') throw new DuckDBError('BINDER', 'Expected a list of column names');
    return item.value.text;
  });
}
function matches(fn: Call, fields: Set<string>, owns: Owner): Match[] {
  const arg = fn.args[0]?.value;
  const exclude = nameOf(fn.name[0]) === '__duck_columns_except';
  if (fn.args.length !== (exclude ? 2 : 1) || !arg) throw new DuckDBError('BINDER', 'COLUMNS expects a wildcard, a pattern or a list of names');
  const all: Match[] = Array.from(fields, field => ({ field }));
  if (arg.k === 'wildcard') return all;
  if (arg.k === 'array') {
    const names = new Set(strings(arg).map(fold));
    const result = all.filter(({ field }) => names.delete(fold(field)) !== exclude);
    if (names.size) throw new DuckDBError('BINDER', 'Unknown column ' + [...names][0]);
    if (exclude) {
      const list = strings(fn.args[1].value);
      if (list.length % 3) throw new DuckDBError('PARSER', 'Invalid COLUMNS rename list');
      const renamed = new Map<string, string>();
      for (let i = 0; i < list.length; i += 3) {
        const field = fold(list[i + 1]);
        if (!list[i] || owns(fold(list[i]), field)) renamed.set(field, list[i + 2]);
      }
      if (renamed.size) for (const item of result) item.rename = renamed.get(fold(item.field));
    }
    return result;
  }
  if (arg.k === 'value' && arg.value.k === 'string') {
    let pattern: RegExp;
    try { pattern = new RegExp(arg.value.text, 'u'); }
    catch (error) { throw new DuckDBError('BINDER', 'Invalid COLUMNS pattern ' + arg.value.text, error); }
    return all.flatMap(({ field }) => {
      const captures = pattern.exec(field);
      return captures ? [{ field, captures }] : [];
    });
  }
  throw new DuckDBError('UNSUPPORTED', 'Expected a wildcard, a pattern or a list of column names in COLUMNS');
}

function selector(node: Record<string, unknown> | Expr): Call | undefined {
  if (node.k !== 'function' || !('bare' in node)) return;
  const fn = node as unknown as Call;
  if (fn.name.length === 1 && ['columns', '__duck_columns_except'].includes(nameOf(fn.name[0]))) return fn;
  return undefined;
}

function expand(expr: Expr, fields: Set<string>, owns: Owner): (Match & { expr: Expr })[] | undefined {
  const direct = selector(expr);
  if (direct) {
    const chosen = matches(direct, fields, owns);
    if (!chosen.length) throw new DuckDBError('BINDER', 'COLUMNS matched no columns');
    return chosen.map(m => ({ ...m, expr: { k: 'ident', id: ident(m.field) } }));
  }
  let selection: Match[] | undefined;
  const skip = (node: Record<string, unknown>) => node.k === 'fullQuery' || node.k === 'lambda';
  const template = transform(expr, node => {
    const fn = selector(node);
    if (fn) {
      const chosen = matches(fn, fields, owns);
      if (!chosen.length) throw new DuckDBError('BINDER', 'COLUMNS matched no columns');
      if (selection && (chosen.length !== selection.length || selection.some((m, i) => m.field !== chosen[i].field)))
        throw new DuckDBError('BINDER', 'Use matching COLUMNS selections within one expression');
      selection = chosen;
      // A long exclusion list is needed once, then each output only needs the field.
      return { ...fn, args: [] };
    }
    return node;
  }, skip);
  return selection?.map(({ field, captures }) => ({
    field, captures,
    expr: transform(template, node => selector(node) ? { k: 'ident', id: ident(field) } : node, skip),
  }));
}

export function expandColumns(query: Select, fields: Set<string>, names: Names): Select {
  const owns: Owner = (qualifier, field) => query.from.some(group =>
    [group.relation, ...group.joins.map(j => j.relation)].some(source => {
      const id = 'alias' in source && source.alias ? source.alias.name : source.k === 'table' ? source.name.at(-1) : undefined;
      return id && fold(id.value) === qualifier && names.relation(source).some(f => fold(f) === field);
    }));
  const items: Select['items'][number][] = [];
  for (const item of query.items) {
    const expanded = item.k === 'expr' && expand(item.expr, fields, owns);
    if (item.k !== 'expr' || !expanded) { items.push(item); continue; }
    for (const { field, expr, captures, rename } of expanded) {
      const name = item.alias?.value.replace(/\\(\d+)/g, (_, n) => {
        if (Number(n) === 0) return field;
        if (!captures || Number(n) >= captures.length) throw new DuckDBError('BINDER', 'Missing COLUMNS capture group ' + n);
        return captures[Number(n)] ?? '';
      }) ?? rename ?? field;
      items.push({ ...item, expr, alias: ident(name) });
    }
  }
  const filters = query.where && expand(query.where, fields, owns);
  const where = filters ? filters.map(v => v.expr).reduce((left, right) =>
    ({ k: 'binary', op: 'AND', left, right })) : query.where;
  return { ...query, items, where };
}
