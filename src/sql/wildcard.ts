import { randomUUID } from 'node:crypto';
import type { Engine, Statement } from 'datafusion-typescript/engine';
import { DuckDBError } from '../errors.js';
import type { Names } from '../names.js';
import { edit, fold, ident, nameOf, quote, tokens, transform,
  type Edit, type Expr, type Ident, type Select, type Token } from '../sql.js';

type Item = Select['items'][number];
type Star = Exclude<Item, { k: 'expr' }>;
type Rename = { from: Ident; to: Ident; qualifier?: string };
interface Pattern {
  op: string;
  text: string;
  negate: boolean;
  escape?: string;
}
interface Selection {
  id: string;
  names: Rename[];
  pattern?: Pattern;
}
type Options = Star['options'] & { selection?: Selection };

function identifier(t: Token | undefined): string {
  if (t?.kind === 'word') return t.text;
  if (t?.kind === 'identifier') return t.text.slice(1, -1).replaceAll(t.text[0].repeat(2), t.text[0]);
  throw new DuckDBError('PARSER', 'Expected a column name in RENAME');
}

export function renames(all: Token[], at: number) {
  let i = at + 1;
  const list = all[i]?.text === '(';
  if (list) i++;
  const names: Rename[] = [];
  for (;;) {
    let column = identifier(all[i++]), qualifier: string | undefined;
    if (all[i]?.text === '.') {
      qualifier = column;
      i++;
      column = identifier(all[i++]);
    }
    if (all[i++]?.upper !== 'AS') throw new DuckDBError('PARSER', 'Expected AS in RENAME');
    names.push({ from: ident(column), to: ident(identifier(all[i++])), qualifier });
    if (!list || all[i]?.text !== ',') break;
    i++;
    if (all[i]?.text === ')') break;
  }
  if (list && all[i++]?.text !== ')') throw new DuckDBError('PARSER', 'Expected closing parenthesis in RENAME');
  return { names, end: i };
}

function literal(t: Token | undefined) {
  if (t?.kind !== 'string') throw new DuckDBError('BINDER', 'A star pattern must be a constant string');
  if (t.text.startsWith("'")) return t.text.slice(1, -1).replaceAll("''", "'");
  const size = t.text.indexOf('$', 1) + 1;
  return t.text.slice(size, -size);
}

function modifier(all: Token[], i: number) {
  let names: Rename[] = [], pattern: Pattern | undefined;
  if (all[i]?.upper === 'RENAME') {
    const parsed = renames(all, i);
    names = parsed.names;
    i = parsed.end;
  }
  const negate = all[i]?.upper === 'NOT';
  const op = all[i + Number(negate)]?.upper;
  if (['LIKE', 'ILIKE', 'GLOB', 'SIMILAR'].includes(op)) {
    if (names.length) throw new DuckDBError('BINDER', 'A rename list cannot be combined with a star pattern');
    i += 1 + Number(negate);
    if (op === 'SIMILAR' && all[i++]?.upper !== 'TO') throw new DuckDBError('PARSER', 'Expected SIMILAR TO');
    pattern = { op, negate, text: literal(all[i++]) };
    if (all[i]?.upper === 'ESCAPE') {
      i++;
      pattern.escape = literal(all[i++]);
      if ([...pattern.escape].length > 1) throw new DuckDBError('BINDER', 'ESCAPE expects a single character');
    }
  }
  if (names.length || pattern) return { names, pattern, end: i };
  return undefined;
}

// Preserve the configured DuckDB parser for the rest of the statement.
// The temporary projection identifies the exact star, including nested SELECTs.
// Replace it with plain metadata before preparing or persisting the statement.
export function parseStars(engine: Engine, sql: string): Statement {
  if (!sql.includes('*') || !/\b(?:rename|i?like|glob|similar)\b/i.test(sql)) return engine.parseOne(sql);
  const all = tokens(sql), edits: Edit[] = [], selections = new Map<string, Selection>();
  for (const [index, star] of all.entries()) {
    if (star.text !== '*') continue;
    let i = index + 1;
    for (const clause of ['EXCLUDE', 'REPLACE']) {
      if (all[i]?.upper !== clause) continue;
      if (all[++i]?.text === '(') {
        while (all[++i]?.depth > star.depth) { /* skip nested expressions */ }
      }
      i++;
    }
    const selection = modifier(all, i);
    if (!selection) continue;
    const id = randomUUID();
    const { end, ...options } = selection;
    selections.set(id, { ...options, id });
    edits.push({ start: all[i].start, end: all[end - 1].end, value: ',0 AS ' + quote(id) });
  }
  if (!edits.length) return engine.parseOne(sql);
  const statement = engine.parseOne(edit(sql, edits));
  return transform(statement, node => {
    if (node.k !== 'select') return node;
    const items: Item[] = [];
    for (const item of (node as unknown as Select).items) {
      const selection = item.k === 'expr' && item.alias && selections.get(item.alias.value);
      if (!selection) { items.push(item); continue; }
      const star = items.pop();
      if (!star || star.k === 'expr') throw new DuckDBError('PARSER', 'Expected a star before the column modifier');
      const { exclude, replace } = star.options;
      if (selection.pattern && replace?.length) throw new DuckDBError('BINDER', 'REPLACE cannot be combined with a star pattern');
      const taken = new Set([...(exclude ?? []), ...(replace ?? []).map(r => r.name)].map(n => fold(n.value)));
      for (const { from } of selection.names) {
        if (taken.has(fold(from.value))) throw new DuckDBError('PARSER', 'Conflicting star modifiers for ' + from.value);
      }
      const options: Options = { ...star.options, rename: selection.names, selection };
      items.push({ ...star, options });
    }
    return { ...node, items };
  });
}

function patternTest({ text, op, negate, escape }: Pattern) {
  if (op === 'SIMILAR') {
    let matcher: RegExp;
    try { matcher = new RegExp('^(?:' + text + ')$', 'u'); }
    catch (cause) { throw new DuckDBError('BINDER', 'Invalid SIMILAR TO pattern', cause); }
    return (name: string) => matcher.test(name) !== negate;
  }
  const glob = op === 'GLOB', many = glob ? '*' : '%', one = glob ? '?' : '_';
  const normalize = (s: string) => op === 'ILIKE' ? s.toLowerCase() : s;
  const parts: (string | RegExp | null)[] = [], chars = [...text];
  for (let i = 0; i < chars.length; i++) {
    const c = chars[i];
    if (c === (glob ? '\\' : escape)) {
      if (++i === chars.length) throw new DuckDBError('BINDER', 'Incomplete pattern escape');
      parts.push(normalize(chars[i]));
    } else if (c === many) parts.push(null);
    else if (c === one) parts.push(/./su);
    else if (glob && c === '[') {
      const end = chars.indexOf(']', i + 1);
      if (end < 0) return () => negate;
      try { parts.push(new RegExp(chars.slice(i, end + 1).join(''), 'u')); }
      catch { return () => negate; }
      i = end;
    } else parts.push(normalize(c));
  }
  // Backtrack only to the most recent wildcard. A long sequence of
  // alternating literals and % should never spawn a tree of candidate matches.
  return (name: string) => {
    const field = [...normalize(name)];
    let i = 0, j = 0, star = -1, resume = 0;
    while (i < field.length) {
      const part = parts[j];
      if (part === null) { star = j++; resume = i; }
      else if (part === field[i] || (part instanceof RegExp && part.test(field[i]))) { i++; j++; }
      else if (star !== -1) { j = star + 1; i = ++resume; }
      else return negate;
    }
    while (parts[j] === null) j++;
    return (j === parts.length) !== negate;
  };
}

// Native DuckDB matches the printed COALESCE of a FULL JOIN key and
// keeps the original key as the output name.
function patternName(field: string, expr?: Expr): string {
  if (expr?.k !== 'function' || nameOf(expr.name[0]) !== '__duck_join_key') return field;
  const parts = expr.args.map(({ value }) => value.k === 'compound'
    ? value.parts.map(nameOf).join('.') : value.k === 'function' ? patternName(field, value) : field);
  return 'COALESCE(' + parts.join(', ') + ')';
}

export function selectedFields(options: Options, qualifier: string | undefined, fields: string[]) {
  const rename = new Map<string, string>();
  for (const { from, to, qualifier: table } of options.selection?.names ?? []) {
    if (!table || (qualifier && fold(table) === fold(qualifier))) rename.set(fold(from.value), to.value);
  }
  const match = options.selection?.pattern && patternTest(options.selection.pattern);
  const exclude = new Set((options.exclude ?? options.except ?? []).map(n => fold(n.value)));
  return fields.flatMap(field => {
    const key = fold(field);
    if (exclude.has(key)) return [];
    if (match && !match(patternName(field, options.replace?.find(r => fold(r.name.value) === key)?.expr))) return [];
    return [{ field, alias: rename.get(key) ?? field }];
  });
}

export function expandStars(select: Select, names: Names): Select {
  if (!select.items.some(item => item.k !== 'expr' && (item.options as Options).selection)) return select;
  const pending = new Map<string, number>(), used = new Set<string>();
  const items: Item[] = [];
  function outputName(alias: string) {
    let output = alias;
    for (let i = 1; used.has(output); i++) output = alias + ':' + i;
    used.add(output);
    return output;
  }
  for (const item of select.items) {
    if (item.k === 'expr') {
      const name = item.alias ?? (item.expr.k === 'ident' ? item.expr.id :
        item.expr.k === 'compound' ? item.expr.parts.at(-1) : undefined);
      const alias = name && outputName(nameOf(name));
      items.push(name && alias && alias !== nameOf(name) ? { ...item, alias: ident(alias) } : item);
      continue;
    }
    const selection = (item.options as Options).selection;
    if (!selection) { items.push(item); continue; }
    if (!pending.has(selection.id)) pending.set(selection.id, 0);
    const owner = item.k === 'qualifiedWildcard' ? fold(item.name.at(-1)!.value) : undefined;
    const requested = new Set([...(item.options.exclude ?? []), ...(item.options.replace ?? []).map(r => r.name)]
      .map(n => fold(n.value)));
    for (const group of select.from) {
      const tables = [group.relation, ...group.joins.filter(j => !['semi', 'anti', 'leftSemi', 'leftAnti'].includes(j.kind)).map(j => j.relation)];
      for (const source of tables) {
        const id = 'alias' in source && source.alias ? source.alias.name :
          source.k === 'table' ? source.name.at(-1) : undefined;
        if (owner !== undefined && (!id || fold(id.value) !== owner)) continue;
        const columns = names.relation(source);
        if (requested.size) for (const column of columns) requested.delete(fold(column));
        const fields = selectedFields(item.options, id && nameOf(id), columns);
        for (const { field, alias } of fields) {
          const replacement = item.options.replace?.find(r => fold(r.name.value) === fold(field));
          const expr: Expr = replacement?.expr ?? (id ? { k: 'compound', parts: [id, ident(field)] } :
            { k: 'ident', id: ident(field) });
          items.push({ k: 'expr', expr, alias: ident(outputName(alias)) });
        }
        pending.set(selection.id, pending.get(selection.id)! + fields.length);
      }
    }
    if (requested.size) throw new DuckDBError('BINDER', 'Unknown column ' + [...requested][0]);
  }
  if ([...pending.values()].includes(0)) throw new DuckDBError('BINDER', 'Star expression matched no columns');
  return { ...select, items };
}
