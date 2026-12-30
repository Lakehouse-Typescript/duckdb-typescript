import type { Statement } from 'datafusion-typescript/engine';
import type { SessionContext } from 'datafusion-typescript';
import { selectedFields } from './sql/wildcard.js';
import { keyOf, parts, type Entries } from './catalog.js';
import { fold, ident, nameOf, transform, type Expr, type Ident, type Query, type Select } from './sql.js';

type Name = readonly Ident[];
type Factor = Select['from'][number]['relation'];
type WriteTarget = { name: string; fields: string[] };
function qualifierOf(source: Factor) {
  return 'alias' in source && source.alias ? source.alias.name :
    source.k === 'table' ? source.name.at(-1) : undefined;
}

function resolver(fields: Iterable<string>) {
  const names = new Map(Array.from(fields, name => [fold(name), name]));
  return (id: Ident) => {
    const found = names.get(fold(id.value));
    return found === undefined ? id : ident(found);
  };
}

// Resolve every execution against its own snapshot. A prepared query may run
// after a table has been dropped and recreated with different capitalization.
export class ObjectNames {
  private schemas = new Map<string, string>();
  private tables = new Map<string, string>();
  constructor(schemas: Set<string>, visible: Entries) {
    for (const name of schemas) this.schemas.set(fold(name), name);
    for (const key of visible.keys()) {
      const [schema, table] = parts(key);
      this.tables.set(keyOf(fold(schema), fold(table)), table);
    }
  }
  private schema(id: Ident) { return ident(this.schemas.get(fold(id.value)) ?? id.value); }
  table(name: Name, create = false): Name {
    const result = [...name], last = result.length - 1;
    if (last > 0) result[last - 1] = this.schema(result[last - 1]);
    const schema = last > 0 ? result[last - 1].value : 'main';
    const table = this.tables.get(keyOf(fold(schema), fold(result[last].value)));
    if (table !== undefined || create) result[last] = ident(table ?? result[last].value);
    return result;
  }
  target(s: Statement): Statement {
    switch (s.k) {
      case 'createSchema': return { ...s, name: s.name.map(id => this.schema(id)) };
      case 'createTable': case 'createView': return { ...s, name: this.table(s.name, true) };
      case 'drop': return { ...s, names: s.names.map(n => s.object === 'SCHEMA' ? n.map(id => this.schema(id)) : this.table(n)) };
      case 'truncate': return { ...s, names: s.names.map(n => this.table(n)) };
      case 'insert': case 'describe': case 'showColumns': return { ...s, table: this.table(s.table) };
      default: return s;
    }
  }
}

// DuckDB compares ASCII letters case-insensitively and preserves the spelling of result fields.
export class Names {
  private ctx: SessionContext;
  private ctes = new Map<string, string[]>();
  constructor(ctx: SessionContext) { this.ctx = ctx; }

  volatile(name: Ident) {
    return this.ctx.state.functions.scalar.get(fold(name.value))?.signature.volatility === 'volatile';
  }

  aggregate(name: Ident) {
    return this.ctx.state.functions.aggregate.get(fold(name.value)) !== undefined;
  }

  private fields(name: Name): string[] {
    const table = nameOf(name.at(-1)!);
    if (name.length === 1 && this.ctes.has(table)) return this.ctes.get(table)!;
    const schema = name.length > 1 ? nameOf(name.at(-2)!) : 'main';
    const provider = this.ctx.state.catalog('memory').schema(schema)?.table(table);
    return provider && !(provider instanceof Promise) ? provider.schema.names() : [];
  }
  // Carry visible names through SELECT * so both ASOF inputs can be subqueries.
  private projected({ body }: Query): string[] {
    if (body.k !== 'select') return [];
    const names = new Set<string>();
    for (const item of body.items) {
      if (item.k === 'expr') {
        if (item.alias) names.add(item.alias.value);
        else if (item.expr.k === 'ident') names.add(nameOf(item.expr.id));
        else if (item.expr.k === 'compound') names.add(nameOf(item.expr.parts.at(-1)!));
        continue;
      }
      for (const group of body.from) {
        const visible = group.joins.filter(j => !['semi', 'anti', 'leftSemi', 'leftAnti'].includes(j.kind)
          && !(j.kind === 'unsupported' && (j.what === 'Semi' || j.what === 'Anti')));
        for (const source of [group.relation, ...visible.map(j => j.relation)]) {
          const alias = qualifierOf(source);
          if (item.k === 'qualifiedWildcard' && (!alias || nameOf(alias) !== nameOf(item.name.at(-1)!))) continue;
          const fields = this.relation(source);
          if (!('selection' in item.options) && !item.options.exclude && !item.options.except) {
            for (const field of fields) names.add(field);
          } else {
            for (const field of selectedFields(item.options, alias && nameOf(alias), fields)) names.add(field.alias);
          }
        }
      }
    }
    return [...names];
  }
  relation(source: Factor): string[] {
    if ('alias' in source && source.alias?.columns.length) return source.alias.columns.map(nameOf);
    if (source.k === 'derived') return this.projected(source.query);
    if (source.k !== 'table') return [];
    if (source.args) return [nameOf(source.name.at(-1)!)];
    return this.fields(source.name);
  }
  references(expr: Expr, source: Factor): boolean {
    const qualifier = qualifierOf(source);
    const fields = this.relation(source);
    let found = false;
    transform(expr, node => {
      if (node.k === 'ident') found ||= fields.includes(nameOf(node.id as Ident));
      if (node.k === 'compound' && qualifier)
        found ||= nameOf((node.parts as Name).at(-2)!) === nameOf(qualifier);
      return node;
    }, node => found || node.k === 'fullQuery' || node.k === 'lambda');
    return found;
  }
  sources(query: Select): Set<string> {
    const fields = new Set<string>();
    for (const group of query.from) {
      for (const table of [group.relation, ...group.joins.map(j => j.relation)]) {
        for (const field of this.relation(table)) fields.add(field);
      }
    }
    return fields;
  }
  private expressions<T>(input: T, fields: Iterable<string>, qualifiers: string[] = [], target?: WriteTarget): T {
    const resolve = resolver(fields), qualifier = resolver(qualifiers);
    // A local source can shadow the write target, even with different capitalization.
    const bare = target ? resolver([...target.fields, ...fields]) : resolve;
    const outer = target && !qualifiers.some(q => fold(q) === fold(target.name)) ? resolver(target.fields) : undefined;
    return transform(input, node => {
      if (node.k === 'ident') return { ...node, id: bare(node.id as Ident) };
      if (node.k === 'compound') {
        const parts = node.parts as Name;
        const prefix = parts.slice(0, -1);
        if (outer && target && prefix.length && fold(prefix.at(-1)!.value) === fold(target.name))
          return { ...node, parts: [...prefix.slice(0, -1), ident(target.name), outer(parts.at(-1)!)] };
        if (prefix.length) prefix[prefix.length - 1] = qualifier(prefix.at(-1)!);
        return { ...node, parts: [...prefix, resolve(parts.at(-1)!)] };
      }
      if (node.k === 'using') return { ...node, columns: (node.columns as Name[]).map(col => col.map(resolve)) };
      if ((node.k === 'wildcard' || node.k === 'qualifiedWildcard') && node.options) {
        const options = node.options as { exclude?: Name; replace?: { name: Ident }[] };
        const name = node.k === 'qualifiedWildcard' ? { name: (node.name as Name).map(qualifier) } : {};
        return { ...node, ...name, options: { ...options, exclude: options.exclude?.map(resolve) ?? null,
          replace: options.replace?.map(r => ({ ...r, name: resolve(r.name) })) ?? null } };
      }
      return node;
    }, node => node.k === 'fullQuery' || node.k === 'lambda');
  }
  private query(q: Query, target?: WriteTarget): Query {
    if (q.body.k !== 'select') return q;
    const fields = this.sources(q.body);
    const qualifiers = q.body.from.flatMap(group => [group.relation, ...group.joins.map(j => j.relation)])
      .flatMap(r => 'alias' in r && r.alias ? [nameOf(r.alias.name)] : r.k === 'table' ? [nameOf(r.name.at(-1)!)] : []);
    const aliases: string[] = [];
    const items = q.body.items.map(item => {
      if (item.k !== 'expr' || !item.alias) return item;
      aliases.push(item.alias.value);
      return { ...item, alias: ident(item.alias.value) };
    });
    const body = this.expressions({ ...q.body, items }, [...aliases, ...fields], qualifiers, target);
    return { ...q, body, orderBy: this.expressions(q.orderBy, [...fields, ...aliases], qualifiers, target) };
  }
  bind(s: Statement): Statement {
    const source = s.k === 'update' ? s.table.relation : s.k === 'delete' ? s.from[0]?.relation : undefined;
    const alias = source && qualifierOf(source);
    const target = source && alias ? { name: nameOf(alias), fields: this.relation(source) } : undefined;
    const statement = transform(s, node => {
      if (node.k === 'fullQuery') return this.query(node as unknown as Query, target);
      if ('materialized' in node && 'query' in node && 'columns' in node) {
        const columns = node.columns as Name;
        this.ctes.set(nameOf(node.name as Ident), columns.length ? columns.map(nameOf) : this.projected(node.query as Query));
      }
      return node;
    });
    if (statement.k === 'createTable') {
      const resolve = resolver(statement.columns.map(c => c.name.value));
      return { ...statement, columns: statement.columns.map(c => ({ ...c, name: ident(c.name.value) })),
        constraints: statement.constraints.map(c => c.k === 'other' ? c : { ...c, columns: c.columns.map(resolve) }) };
    }
    if (statement.k === 'insert') {
      const resolve = resolver(this.fields(statement.table));
      return { ...statement, columns: statement.columns.map(col => col.map(resolve)) };
    }
    if (statement.k === 'update') {
      const fields = this.relation(statement.table.relation), resolve = resolver(fields);
      const assignments = statement.assignments.map(a => a.tuple ? a : { ...a, target: (a.target as Name).map(resolve) });
      return this.expressions({ ...statement, assignments }, fields, target ? [target.name] : []);
    }
    if (statement.k === 'delete' && statement.from.length)
      return this.expressions(statement, this.relation(statement.from[0].relation), target ? [target.name] : []);
    return statement;
  }
}
