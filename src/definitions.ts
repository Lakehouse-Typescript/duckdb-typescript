import type { Engine, Statement } from 'datafusion-typescript/engine';
import { DuckDBError } from './errors.js';
import { edit, nameOf, tokens, transform, type Call, type Edit, type Expr, type Ident } from './sql.js';

export interface Check { text: string; expr: Expr }
export interface Macro { args: string[]; expr: Expr }
export type MacroStatement = { k: 'macro'; name: string; definition?: Macro; replace: boolean; optional: boolean };

function expression(engine: Engine, text: string): Expr {
  const s = engine.parseOne('SELECT ' + text);
  if (s.k === 'query' && s.query.body.k === 'select') {
    const select = s.query.body, item = select.items[0];
    if (select.items.length === 1 && item.k === 'expr' && item.alias === null &&
        !select.from.length && !select.where && !select.having && !select.qualify &&
        !s.query.orderBy && !s.query.limit && !s.query.offset) return item.expr;
  }
  throw new DuckDBError('PARSER', 'Expected a scalar expression');
}

export function extractChecks(engine: Engine, sql: string): { sql: string; checks: Check[] } {
  const all = tokens(sql), checks: Check[] = [], changes: Edit[] = [];
  const start = all.findIndex(t => t.text === '(');
  if (start < 0 || all.slice(0, start).some(t => t.upper === 'AS')) return { sql, checks };
  let columnStart = start + 1;
  for (let i = columnStart; i < all.length && all[i].depth > 0; i++) {
    if (all[i].depth !== 1) continue;
    if (all[i].text === ',') { columnStart = i + 1; continue; }
    if (all[i].upper !== 'CHECK' || all[i + 1]?.text !== '(') continue;
    const end = all.findIndex((t, j) => j > i && t.text === ')' && t.depth === 1);
    if (end < 0) throw new DuckDBError('PARSER', 'Unclosed CHECK clause');
    const text = sql.slice(all[i + 1].end, all[end].start);
    const expr = expression(engine, text);
    transform(expr, node => {
      if (node.k === 'fullQuery' || node.k === 'placeholder')
        throw new DuckDBError('BINDER', 'CHECK expressions must reference values in the row');
      return node;
    });
    checks.push({ text, expr });
    const first = all[i - 2]?.upper === 'CONSTRAINT' ? i - 2 : i;
    const tableConstraint = first === columnStart;
    const from = tableConstraint && first > start + 1 ? first - 1 : first;
    const to = tableConstraint && first === start + 1 && all[end + 1]?.text === ',' ? end + 1 : end;
    changes.push({ start: all[from].start, end: all[to].end, value: ' ' });
    i = end;
  }
  return { sql: edit(sql, changes), checks };
}

export function parseMacro(engine: Engine, sql: string): MacroStatement | undefined {
  const all = tokens(sql);
  if (!['CREATE', 'DROP'].includes(all[0]?.upper)) return;
  const replace = all[1]?.upper === 'OR' && all[2]?.upper === 'REPLACE';
  let at = replace ? 3 : 1;
  if (all[at++]?.upper !== 'MACRO') return;
  const drop = all[0].upper === 'DROP', optional = all[at]?.upper === 'IF';
  if (optional) {
    const clause = drop ? ['IF', 'EXISTS'] : ['IF', 'NOT', 'EXISTS'];
    for (const word of clause) if (all[at++]?.upper !== word) throw new DuckDBError('PARSER', 'Expected ' + clause.join(' '));
  }
  const word = () => {
    const t = all[at++];
    if (t?.kind !== 'word') throw new DuckDBError('PARSER', 'Expected an unquoted macro or parameter name');
    return t.text.toLowerCase();
  };
  const name = word();
  if (drop && at === all.length) return { k: 'macro', name, replace: false, optional };
  if (drop || all[at++]?.text !== '(') throw new DuckDBError('PARSER', 'Expected MACRO name(parameters) AS expression');
  const args: string[] = [];
  if (all[at]?.text !== ')') for (;;) {
    const arg = word();
    if (args.includes(arg)) throw new DuckDBError('BINDER', 'Duplicate macro parameter ' + arg);
    args.push(arg);
    if (all[at]?.text !== ',') break;
    at++;
  }
  if (all[at++]?.text !== ')' || all[at++]?.upper !== 'AS' || !all[at])
    throw new DuckDBError('PARSER', 'Expected AS expression after macro parameters');
  const expr = expression(engine, sql.slice(all[at].start));
  return { k: 'macro', name, definition: { args, expr }, replace, optional };
}

export function expandMacros<T extends Statement | Expr>(root: T, macros: ReadonlyMap<string, Macro>, stack: string[] = []): T {
  if (!macros.size) return root;
  return transform(root, node => {
    if (node.k !== 'function' || !('bare' in node)) return node;
    const fn = node as unknown as Call;
    if (fn.name.length !== 1 || fn.bare) return node;
    const name = nameOf(fn.name[0]), macro = macros.get(name);
    if (!macro) return node;
    if (stack.includes(name)) throw new DuckDBError('BINDER', 'Recursive macro ' + name);
    if (fn.args.length !== macro.args.length || fn.args.some(a => a.name || a.value.k === 'wildcard' || a.value.k === 'qualifiedWildcard'))
      throw new DuckDBError('BINDER', `${name} expects ${macro.args.length} positional arguments`);
    if (fn.over || fn.filter || fn.distinct || fn.orderBy.length) throw new DuckDBError('BINDER', 'Expected a scalar macro call');
    const args = new Map(macro.args.map((key, i) => [key, fn.args[i].value]));
    const expr = transform(macro.expr, part => part.k === 'ident' ? args.get(nameOf(part.id as Ident)) ?? part : part);
    return expandMacros(expr, macros, [...stack, name]);
  });
}
