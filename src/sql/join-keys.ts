import { randomUUID } from 'node:crypto';
import { Parser } from 'datafusion-typescript/engine';
import { DuckDBError } from '../errors.js';
import type { Names } from '../names.js';
import { fold, ident, transform, type Expr, type Ident, type Of, type Query, type Select } from '../sql.js';

type Factor = Select['from'][number]['relation'];
type Group = Select['from'][number];
type Item = Select['items'][number];
type Source = { id: Ident; fields: Map<string, string>; hidden: Set<string>; merged: Map<string, Expr> };
type Key = { name: string; value: Expr };

function leftGroup(group: Group): Group {
  // Parentheses around the accumulated left side preserve all of its qualifiers.
  while (group.relation.k === 'nested' && !group.relation.alias) {
    const earlier = group.relation.table;
    group = { relation: earlier.relation, joins: [...earlier.joins, ...group.joins] };
  }
  return group;
}

// Keep qualified columns on their original sides. The single public key
// occupies its first position in * and can feed another USING in the chain.
export function joinKeys(query: Query, names: Names, call: (name: string, args: Expr[]) => Expr): Query {
  const { body, orderBy } = query;
  if (body.k === 'setOp') {
    const branch = (input: Query['body']) => joinKeys({ ...query, body: input, orderBy: null }, names, call).body;
    return { ...query, body: { ...body, left: branch(body.left), right: branch(body.right) } };
  }
  if (body.k !== 'select') return query;
  if (!body.from.some(g => g.joins.length || g.relation.k === 'nested')) return query;
  const groups = body.from.map(leftGroup);
  if (!groups.some(g => g.joins.some(j => j.constraint.k === 'using' || j.constraint.k === 'natural'))) return query;
  const inputs: Source[] = [];
  const keys = new Map<string, Key>();
  const ambiguous = new Set<string>();
  const shadowedInputs = new Map<string, Source>();
  function source(table: Factor, probeScope?: Source[]) {
    // A nested right side has its own USING output, just like a subquery.
    if (table.k === 'nested') {
      const { query } = new Parser('SELECT *').statement() as Of<'query'>;
      const body = { ...query.body as Select, from: [table.table] };
      table = { k: 'derived', alias: table.alias, lateral: false, query: joinKeys({ ...query, body }, names, call) };
    }
    const alias = 'alias' in table && table.alias ? table.alias.name : undefined;
    const qualifier = alias ?? (table.k === 'table' ? table.name.at(-1) : undefined);
    const shadowed = qualifier && probeScope?.find(left => fold(left.id.value) === fold(qualifier.value));
    const id = qualifier && !shadowed ? qualifier : ident('__join_' + randomUUID().replaceAll('-', ''));
    const fields = new Map(names.relation(table).map(name => [fold(name), name]));
    const input: Source = { id, fields, hidden: new Set(), merged: new Map() };
    const relation = (!alias && table.k === 'derived') || (shadowed && 'alias' in table)
      ? { ...table, alias: { name: id, columns: table.alias?.columns ?? [] } } : table;
    return { input, relation, shadowed };
  }
  function column(input: Source, name: string): Expr {
    return { k: 'compound', parts: [input.id, ident(name)] };
  }
  function bind<T>(part: T, aliases?: Map<string, Ident>, scope = keys) {
    return transform(part, node => {
      if (node.k === 'ident') {
        const name = fold((node.id as Ident).value);
        const alias = aliases?.get(name);
        if (!alias && shadowedInputs.size && !inputs.some(s => s.fields.has(name)) &&
          [...shadowedInputs.values()].some(s => s.fields.has(name)))
          throw new DuckDBError('BINDER', 'Unknown column ' + name);
        if (!alias && scope === keys && ambiguous.has(name))
          throw new DuckDBError('BINDER', 'Ambiguous join key ' + name);
        return alias ? { ...node, id: alias } : scope.get(name)?.value ?? node;
      }
      if (node.k === 'compound') {
        const parts = node.parts as Ident[];
        const input = inputs.find(s => fold(s.id.value) === fold(parts.at(-2)!.value));
        if (!input && shadowedInputs.has(fold(parts.at(-2)!.value)))
          throw new DuckDBError('BINDER', 'Unknown table ' + parts.at(-2)!.value);
        const field = input?.fields.get(fold(parts.at(-1)!.value));
        if (field) return { ...node, parts: [...parts.slice(0, -1), ident(field)] };
      }
      return node;
    }, node => node.k === 'fullQuery' || node.k === 'lambda');
  }
  // A comma starts a separate join tree. Its ON and USING clauses can
  // see only the inputs in that tree, even when another tree has the same key.
  const from = groups.map(group => {
    const first = source(group.relation);
    const visible = [first.input];
    const local = new Map<string, Key>();
    const kinds = new Map<Source, Group['joins'][number]['kind']>();
    inputs.push(first.input);
    const joins = group.joins.map(join => {
      const constraint = join.constraint;
      const probe = join.kind === 'unsupported' && (join.what === 'Semi' || join.what === 'Anti');
      const { input, relation, shadowed } = source(join.relation, probe && constraint.k !== 'on' ? visible : undefined);
      kinds.set(input, join.kind);
      if (constraint.k === 'using' && constraint.columns.some(col => col.length !== 1))
        throw new DuckDBError('PARSER', 'Expected unqualified column names in USING');
      const shared = constraint.k === 'natural'
        ? [...input.fields.keys()].filter(k => visible.some(left => left.fields.has(k)))
        : constraint.k === 'using' ? constraint.columns.map(col => fold(col.at(-1)!.value)) : [];
      if (constraint.k === 'natural' && !shared.length && input.fields.size && visible.every(s => s.fields.size))
        throw new DuckDBError('BINDER', 'NATURAL JOIN requires a shared column');
      const terms: Expr[] = [];
      for (const k of new Set(shared)) {
        const owners = visible.filter(left => left.fields.has(k) && !left.hidden.has(k));
        if (owners.length > 1) throw new DuckDBError('BINDER', 'Ambiguous join key ' + k);
        const owner = owners[0] ?? first.input, name = owner.fields.get(k) ?? k;
        const left = local.get(k)?.value ?? column(owner, name);
        const right = column(input, input.fields.get(k) ?? k);
        // In ASOF USING the last key is the ordered comparison, and the
        // previous keys restrict the search to an equality group.
        const op = join.kind === 'asof' && k === shared.at(-1) ? '>=' : '=';
        terms.push({ k: 'binary', op, left, right });
        const value = join.kind === 'right' ? right : join.kind === 'full' ? call('__duck_join_key', [left, right]) : left;
        local.set(k, { name, value });
        owner.merged.set(k, value);
        input.hidden.add(k);
      }
      // SEMI and ANTI use the right side only to decide whether a left row survives.
      inputs.push(input);
      const bound = terms.length ? { k: 'on' as const,
        expr: terms.reduce((left, right) => ({ k: 'binary', op: 'AND', left, right })) }
        : bind(constraint, undefined, local);
      if (probe) inputs.pop();
      else visible.push(input);
      // A probe hides its qualifier after the ON condition. When both sides
      // share that name, only the other tables can still contribute a key.
      if (shadowed) {
        shadowedInputs.set(fold(shadowed.id.value), shadowed);
        visible.splice(visible.indexOf(shadowed), 1);
        inputs.splice(inputs.indexOf(shadowed), 1);
        for (const k of local.keys()) {
          if (!shadowed.hidden.has(k) && !shadowed.merged.has(k)) continue;
          const [owner, ...rest] = visible.filter(s => s.hidden.has(k) || s.merged.has(k));
          if (!owner) { local.delete(k); continue; }
          owner.hidden.delete(k);
          const name = owner.fields.get(k)!;
          let value = column(owner, name);
          for (const next of rest) {
            const right = column(next, next.fields.get(k)!);
            if (kinds.get(next) === 'right') value = right;
            if (kinds.get(next) === 'full') value = call('__duck_join_key', [value, right]);
          }
          local.set(k, { name, value });
          owner.merged.set(k, value);
        }
      }
      return { ...join, relation, constraint: bound };
    });
    for (const [k, key] of local) {
      if (keys.has(k)) ambiguous.add(k);
      keys.set(k, key);
    }
    return { relation: first.relation, joins };
  });
  if (!keys.size && !shadowedInputs.size) return query;
  function project(item: Item): Item[] {
    if (item.k === 'expr') {
      const key = item.expr.k === 'ident' && keys.get(fold(item.expr.id.value));
      return [{ ...item, expr: bind(item.expr), alias: item.alias ?? (key ? ident(key.name) : null) }];
    }
    if (item.k === 'qualifiedWildcard') {
      const name = fold(item.name.at(-1)!.value);
      if (shadowedInputs.has(name) && !inputs.some(s => fold(s.id.value) === name))
        throw new DuckDBError('BINDER', 'Unknown table ' + name);
      return [bind(item)];
    }
    if (!inputs.length) throw new DuckDBError('BINDER', 'Star expression has no visible inputs');
    const options = bind(item.options);
    const omitted = [...options.exclude ?? [], ...options.except ?? []];
    const requested = [...omitted, ...(options.replace ?? []).map(r => r.name)];
    for (const id of requested) if (!inputs.some(s => s.fields.has(fold(id.value))))
      throw new DuckDBError('BINDER', 'Unknown column ' + id.value);
    const repeated = new Map<string, number>();
    return inputs.flatMap((input): Item[] => {
      const visible = (id: Ident) => input.fields.has(fold(id.value)) && !input.hidden.has(fold(id.value));
      const exclude = [...input.hidden].map(k => ident(input.fields.get(k) ?? k));
      for (const id of omitted.filter(visible)) exclude.push(ident(input.fields.get(fold(id.value))!));
      const replace = (options.replace ?? []).filter(r => visible(r.name));
      for (const [k, expr] of input.merged) {
        if (exclude.some(id => fold(id.value) === k) || replace.some(r => fold(r.name.value) === k)) continue;
        replace.push({ name: ident(input.fields.get(k) ?? k), expr });
      }
      // Independent join groups and later ON joins can each expose a key
      // with the same name. Suffix repeated output names in projection order.
      const duplicates = new Map<string, number>();
      for (const [k] of input.fields) {
        if (!keys.has(k) || exclude.some(id => fold(id.value) === k)) continue;
        const n = repeated.get(k) ?? 0;
        if (n) duplicates.set(k, n);
        repeated.set(k, n + 1);
      }
      if (duplicates.size && options.ilike === null && options.rename === null && !('selection' in options)) {
        return [...input.fields].flatMap(([k, field]): Item[] => {
          if (exclude.some(id => fold(id.value) === k)) return [];
          const expr = replace.find(r => fold(r.name.value) === k)?.expr ?? column(input, field);
          const duplicate = duplicates.get(k);
          return [{ k: 'expr', expr, alias: ident(duplicate ? field + ':' + duplicate : field) }];
        });
      }
      return [{ k: 'qualifiedWildcard', name: [input.id], options: { ...options, exclude, except: null, replace } }];
    });
  }
  const items = body.items.flatMap(project);
  const aliases = new Map<string, Ident>();
  for (const item of items) {
    if (item.k !== 'expr') {
      for (const r of item.options.replace ?? []) aliases.set(fold(r.name.value), r.name);
    } else {
      const name = item.alias ?? (item.expr.k === 'compound' && item.expr.parts.at(-1));
      if (name) aliases.set(fold(name.value), name);
    }
  }
  const order = orderBy && !('all' in orderBy) ? orderBy.map(term =>
    bind(term, term.expr.k === 'ident' || body.distinct === 'distinct' ? aliases : undefined)) : orderBy;
  const result = {
    ...query,
    body: { ...bind({ ...body, from: [], items: [] }), items, from },
    orderBy: order,
  };
  if (!order || 'all' in order || body.distinct !== 'none' || body.groupBy === 'all') return result;
  // ORDER BY a.id or id+1 can need the original keys alongside a projected
  // id. Give the sort expressions private names to avoid a schema collision.
  let collision = false;
  transform(order, node => {
    if (node.k === 'compound') {
      const k = fold((node.parts as Ident[]).at(-1)!.value);
      if (keys.has(k) && aliases.has(k)) collision = true;
    }
    return node;
  }, node => collision || node.k === 'fullQuery' || node.k === 'lambda');
  if (!collision) return result;
  const hidden: Ident[] = [];
  const sort = order.map(term => {
    const { expr } = term;
    if (expr.k === 'value' || (expr.k === 'ident' && aliases.has(fold(expr.id.value)))) return term;
    const alias = ident('__sort_' + randomUUID().replaceAll('-', ''));
    hidden.push(alias);
    items.push({ k: 'expr', expr, alias });
    return { ...term, expr: { k: 'ident' as const, id: alias } };
  });
  const { query: outer } = new Parser('SELECT *').statement() as Of<'query'>;
  const relation: Factor = { k: 'derived', alias: null, lateral: false, query: { ...outer, body: result.body } };
  const options = { exclude: hidden, except: null, replace: null, rename: null, ilike: null };
  return { ...result, orderBy: sort, body: { ...outer.body as Select, items: [{ k: 'wildcard', options }], from: [{ relation, joins: [] }] } };
}
