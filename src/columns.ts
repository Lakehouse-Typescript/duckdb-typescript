import { DuckDBError } from './errors.js';
import { edit, fold, ident, nameOf, str, tokens, transform, type Call, type Edit, type Expr, type Select } from './sql.js';

// The parser drops wildcard modifiers inside a function call. Keep the
// exclusion list as string literals so binding can match it to actual fields.
export function columnSyntax(sql: string): string {
  if (!/columns\s*\(/i.test(sql)) return sql;
  const all = tokens(sql), edits: Edit[] = [];
  for (const [i, token] of all.entries()) {
    if (token.upper !== 'COLUMNS' || all[i+1]?.text !== '(' || all[i+2]?.text !== '*' || all[i+3]?.text === ')') continue;
    if (all[i+3]?.upper !== 'EXCLUDE') throw new DuckDBError('UNSUPPORTED', 'Expected COLUMNS(* EXCLUDE names)');
    let j = i + 4;
    const list = all[j]?.text === '(';
    if (list) j++;
    const names: string[] = [];
    for (;;) {
      const t = all[j++];
      if (t?.kind !== 'word' && t?.kind !== 'identifier') throw new DuckDBError('PARSER', 'Expected a column name after EXCLUDE');
      names.push(str(t.kind === 'word' ? t.text : t.text.slice(1, -1).replaceAll('""', '"')));
      if (!list || all[j]?.text !== ',') break;
      j++;
    }
    if ((list && all[j++]?.text !== ')') || all[j]?.text !== ')') throw new DuckDBError('PARSER', 'Invalid COLUMNS exclusion list');
    edits.push({ start: token.start, end: all[j].end, value: '__duck_columns_except([' + names.join(',') + '])' });
  }
  return edit(sql, edits);
}

interface Match { field: string; captures?: RegExpExecArray }
function matches(fn: Call, fields: Set<string>): Match[] {
  const arg = fn.args[0]?.value;
  if (fn.args.length !== 1 || !arg) throw new DuckDBError('BINDER', 'COLUMNS expects a wildcard, a pattern or a list of names');
  const all = Array.from(fields, field => ({ field }));
  if (arg.k === 'wildcard') return all;
  if (arg.k === 'array') {
    const names = new Set(arg.items.map(item => {
      if (item.k !== 'value' || item.value.k !== 'string') throw new DuckDBError('BINDER', 'Expected a list of column names');
      return fold(item.value.text);
    }));
    const exclude = nameOf(fn.name[0]) === '__duck_columns_except';
    const result = all.filter(({ field }) => names.delete(fold(field)) !== exclude);
    if (names.size) throw new DuckDBError('BINDER', 'Unknown column ' + [...names][0]);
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

function selector(node: Record<string, unknown>): Call | undefined {
  if (node.k !== 'function' || !('bare' in node)) return;
  const fn = node as unknown as Call;
  if (fn.name.length === 1 && ['columns', '__duck_columns_except'].includes(nameOf(fn.name[0]))) return fn;
  return undefined;
}

function expand(expr: Expr, fields: Set<string>) {
  let selection: Match[] | undefined;
  const skip = (node: Record<string, unknown>) => node.k === 'fullQuery' || node.k === 'lambda';
  transform(expr, node => {
    const fn = selector(node);
    if (fn) {
      const chosen = matches(fn, fields);
      if (!chosen.length) throw new DuckDBError('BINDER', 'COLUMNS matched no columns');
      if (selection && (chosen.length !== selection.length || selection.some((m, i) => m.field !== chosen[i].field)))
        throw new DuckDBError('BINDER', 'Use matching COLUMNS selections within one expression');
      selection = chosen;
    }
    return node;
  }, skip);
  return selection?.map(({ field, captures }) => ({
    field, captures,
    expr: transform(expr, node => selector(node) ? { k: 'ident', id: ident(field) } : node, skip),
  }));
}

export function expandColumns(query: Select, fields: Set<string>): Select {
  const items: Select['items'][number][] = [];
  for (const item of query.items) {
    const expanded = item.k === 'expr' && expand(item.expr, fields);
    if (item.k !== 'expr' || !expanded) { items.push(item); continue; }
    for (const { field, expr, captures } of expanded) {
      const name = item.alias?.value.replace(/\\(\d+)/g, (_, n) => {
        if (Number(n) === 0) return field;
        if (!captures || Number(n) >= captures.length) throw new DuckDBError('BINDER', 'Missing COLUMNS capture group ' + n);
        return captures[Number(n)] ?? '';
      }) ?? field;
      items.push({ ...item, expr, alias: ident(name) });
    }
  }
  const filters = query.where && expand(query.where, fields);
  const where = filters ? filters.map(v => v.expr).reduce((left, right) =>
    ({ k: 'binary', op: 'AND', left, right })) : query.where;
  return { ...query, items, where };
}
