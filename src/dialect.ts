import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { isDeepStrictEqual } from 'node:util';
import { Parser, type Statement } from 'datafusion-typescript/engine';
import { setOrder } from './set-order.js';
import type { Query } from './sql.js';
import { expandColumns } from './columns.js';
import { DuckDBError } from './errors.js';
import type { Names } from './names.js';
import { cast, ident, nameOf, numberExpr, str, stringExpr, transform,
  type Call, type Expr, type Ident, type Of, type Relation, type Select } from './sql.js';

const version: string = createRequire(import.meta.url)('../package.json').version;

export function label(expr: Expr): string | undefined {
  switch (expr.k) {
    case 'value': {
      const v = expr.value;
      if (v.k === 'null') return 'NULL';
      if (v.k === 'bool') return String(v.value);
      if (v.k === 'number' || v.k === 'placeholder') return v.text;
      return str(v.text);
    }
    case 'ident': return nameOf(expr.id);
    case 'compound': return nameOf(expr.parts.at(-1)!);
    case 'nested': return label(expr.expr);
    case 'binary': {
      const a = label(expr.left), b = label(expr.right);
      if (a && b) return `(${a} ${expr.op === 'BIT_XOR' ? '^' : expr.op} ${b})`;
      break;
    }
    case 'unary': {
      const x = label(expr.expr);
      if (x) return expr.op + x;
      break;
    }
    case 'cast': {
      const x = label(expr.expr);
      if (x && expr.type.k === 'plain') {
        const t = expr.type, args = t.args.length ? '(' + t.args.join(',') + ')' : '';
        return `CAST(${x} AS ${t.name === 'INT' ? 'INTEGER' : t.name}${args})`;
      }
      break;
    }
    case 'function': {
      if (expr.bare || expr.over || expr.filter || expr.orderBy.length) return;
      const name = nameOf(expr.name.at(-1)!);
      const args = expr.args.map(a => a.value.k === 'wildcard' ? '*' :
        a.value.k === 'qualifiedWildcard' ? undefined : label(a.value));
      if (name === 'count' && args[0] === '*') return 'count_star()';
      if (!args.includes(undefined)) return name + '(' + (expr.distinct ? 'DISTINCT ' : '') + args.join(', ') + ')';
    }
  }
  return undefined;
}

function call(name: string, args: Expr[]): Call {
  return {
    k: 'function', name: [ident(name)], args: args.map(value => ({ name: null, op: null, value })),
    parameters: null, bare: false, distinct: false, orderBy: [], limit: null, separator: null, clauses: [],
    withinGroup: [], filter: null, nullTreatment: null, nullTreatmentInside: false, over: null, subquery: null,
  };
}

const aliases = new Map(Object.entries({
  list: 'array_agg', first: 'first_value', last: 'last_value',
  approx_count_distinct: 'approx_distinct', approx_quantile: 'approx_percentile_cont',
  max_by: 'arg_max', min_by: 'arg_min', argmax: 'arg_max', argmin: 'arg_min',
  group_concat: 'string_agg', listagg: 'string_agg',
  stddev: 'stddev_samp', strftime: 'to_char', strptime: 'to_timestamp',
  strlen: 'octet_length', lcase: 'lower', ucase: 'upper', sign: 'signum',
  string_split: 'string_to_array', str_split: 'string_to_array', split: 'string_to_array',
  suffix: 'ends_with', prefix: 'starts_with', regexp_matches: 'regexp_like', list_value: 'make_array',
  array_value: 'make_array',
}));
const dateParts = new Set(['year','month','day','hour','minute','second','quarter','week','dayofyear','dayofweek','isodow','isoyear']);
function unparenthesize(expr: Expr): Expr {
  while (expr.k === 'nested') expr = expr.expr;
  return expr;
}

function firstInOrder(fn: Call, value: Expr, skipNulls: boolean): Expr {
  if (fn.nullTreatment) throw new DuckDBError('BINDER', 'Use first_value for explicit NULL treatment');
  // DuckDB orders both aggregates. DataFusion's any_value can discard ORDER BY.
  const first: Call = { ...fn, name: [ident('first_value')], nullTreatment: skipNulls ? 'IGNORE NULLS' : 'RESPECT NULLS' };
  if (!fn.over || !fn.filter) return first;
  // Window FIRST_VALUE accepts IGNORE NULLS in place of FILTER. Wrap a selected
  // null in a struct so arbitrary can distinguish it from a filtered-out row.
  const selected: Expr = skipNulls ? value : { k: 'dictionary', entries: [{ key: ident('v'), value }] };
  const guarded: Expr = { k: 'case', operand: null, branches: [{ when: fn.filter, then: selected }], otherwise: null };
  const window: Call = { ...first, args: [{ ...fn.args[0], value: guarded }], filter: null, nullTreatment: 'IGNORE NULLS' };
  return skipNulls ? window : { k: 'access', root: window, chain: [{ k: 'dot', expr: stringExpr('v') }] };
}

function orderedExtreme(fn: Call, name: string, [value, key]: Expr[]): Expr {
  // Equal (value, key) pairs give the same winner. Validate the original
  // argument list before replacing a DISTINCT pair with a single value.
  if (fn.distinct) {
    const args = [unparenthesize(value), unparenthesize(key)];
    function matches(node: Record<string, unknown>) {
      const expr = node as Expr;
      return args.some(arg => {
        // The binder still checks that an unqualified reference is unambiguous.
        if (arg.k === 'ident' && expr.k === 'compound') return nameOf(arg.id) === nameOf(expr.parts.at(-1)!);
        if (expr.k === 'ident' && arg.k === 'compound') return nameOf(expr.id) === nameOf(arg.parts.at(-1)!);
        return isDeepStrictEqual(expr, arg);
      });
    }
    transform(fn.orderBy, node => {
      if (node.k === 'ident' || node.k === 'compound')
        throw new DuckDBError('BINDER', 'In a DISTINCT aggregate, ORDER BY must use the aggregate arguments');
      return node;
    }, matches);
  }
  const valid: Expr = { k: 'is', what: 'NULL', negated: true, expr: key };
  const filter: Expr = fn.filter ? { k: 'binary', op: 'AND', left: fn.filter, right: valid } : valid;
  // Compare the primary key first. Forward every tie-breaker to the same
  // ordered accumulator so the winning row is stable across input batches.
  return firstInOrder({
    ...fn, args: [fn.args[0]], distinct: false, filter,
    orderBy: [{ expr: key, asc: name.startsWith('arg_min'), nullsFirst: false, fill: false }, ...fn.orderBy],
  }, value, !name.endsWith('_null'));
}

function adaptCall(fn: Call): Expr {
  if (fn.name.length !== 1) return fn;
  const name = nameOf(fn.name[0]), args = fn.args.map(a => a.value as Expr);
  const rename = (newName: string, values: Expr[] = args): Call =>
    ({ ...fn, name: [ident(newName)], args: call(newName, values).args });
  if (name === 'version' && !args.length) return stringExpr('duckdb-typescript v' + version);
  if (name === 'current_database' && !args.length) return stringExpr('memory');
  if (name === 'current_schema' && !args.length) return stringExpr('main');
  if ((name === 'arbitrary' || name === 'any_value') && args.length === 1)
    return firstInOrder(fn, args[0], name === 'any_value');
  const alias = aliases.get(name);
  const aggregate = alias ?? name;
  if (!fn.over && args.length === 2 && (aggregate === 'arg_min_null' || aggregate === 'arg_max_null' ||
      (fn.orderBy.length && (aggregate === 'arg_min' || aggregate === 'arg_max'))))
    return orderedExtreme(fn, aggregate, args);
  if ((name === 'len' || name === 'length') && args.length === 1) return rename('__duck_length');
  if (name === 'list_count' && args.length === 1) return call('array_length', [call('array_compact', args)]);
  if (name === 'typeof' && args.length === 1) {
    const arg = args[0];
    if (arg.k === 'value' && arg.value.k === 'number' && /^\d+$/.test(arg.value.text) && Number(arg.value.text) <= 2147483647)
      return stringExpr('INTEGER');
  }
  if (name === 'if' && args.length === 3)
    return { k: 'case', operand: null, branches: [{ when: args[0], then: args[1] }], otherwise: args[2] };
  if ((name === 'count_if' || name === 'countif') && args.length === 1) {
    // DuckDB infers a Boolean for a string literal, while VARCHAR columns
    // require an explicit cast.
    const arg = unparenthesize(args[0]);
    const operand = arg.k === 'value' && arg.value.k === 'string' ? call('__duck_boolean_literal', [arg]) : arg;
    // A group of unknown predicates has a NULL sum. Only explicit false contributes zero.
    return rename('sum', [{ k: 'case', operand, otherwise: null, branches: [
      { when: { k: 'value', value: { k: 'bool', value: true } }, then: numberExpr(1) },
      { when: { k: 'value', value: { k: 'bool', value: false } }, then: numberExpr(0) },
    ] }]);
  }
  if ((name === 'date_diff' || name === 'datediff') && args.length === 3) {
    const endpoints = args.slice(1).map(unparenthesize);
    if (endpoints.every(e => e.k === 'value' && (e.value.k === 'null' || e.value.k === 'string')))
      throw new DuckDBError('BINDER', name + ' needs a typed DATE, TIMESTAMP or TIME argument');
    if (endpoints.some(e => e.k === 'value' && e.value.k === 'string'))
      return rename('__duck_date_diff_literal');
  }
  if (dateParts.has(name) && args.length === 1) {
    const unit = name === 'dayofyear' ? 'doy' : name === 'dayofweek' ? 'dow' : name;
    return cast(call('date_part', [stringExpr(unit), args[0]]), 'BIGINT');
  }
  if (name === 'date_add' && args.length === 2) return { k: 'binary', op: '+', left: args[0], right: args[1] };
  if (name === 'strftime' && args.length === 2 && args[0].k === 'value' && args[0].value.k === 'string')
    return rename('to_char', [args[1], args[0]]);
  if (name === 'bar' && args.length === 3) return rename(name, [...args, numberExpr(80)]);
  if ((name === 'json_array_length' || name === 'json_type') && args.length === 1)
    return rename(name, [...args, stringExpr('$')]);
  if (['string_agg','group_concat','listagg'].includes(name) && args.length === 1)
    return rename('string_agg', [...args, stringExpr(',')]);
  if (name === 'struct_pack') {
    return { k: 'dictionary', entries: fn.args.map((a, i) => {
      if (!a.name) throw new DuckDBError('BINDER', 'Use named arguments with struct_pack');
      return { key: a.name, value: args[i] };
    }) };
  }
  if (name === 'divide' && args.length === 2) return { k: 'binary', op: '/', left: args[0], right: args[1] };
  if (name === 'fdiv' && args.length === 2)
    return call('floor', [{ k: 'binary', op: '/', left: cast(args[0], 'DOUBLE'), right: args[1] }]);
  return alias ? { ...fn, name: [ident(alias)] } : fn;
}

function adaptRelation(table: Relation): Select['from'][number]['relation'] {
  const name = nameOf(table.name.at(-1)!);
  if (table.args === null || !['range', 'generate_series', 'unnest'].includes(name)) return table;
  let alias = table.alias ?? { name: ident(name), columns: [] };
  if (!alias.columns.length) alias = { ...alias, columns: [ident(name)] };
  if (name === 'unnest') return {
    k: 'unnest', exprs: table.args.map(a => a.value as Expr), alias, ordinality: table.ordinality, offset: false, offsetAlias: null,
  };
  return { ...table, alias };
}

function substitute(expr: Expr, aliases: Map<string, Expr>): Expr {
  if (!aliases.size) return expr;
  function replace(item: unknown): unknown {
    if (Array.isArray(item)) return item.map(replace);
    if (!item || typeof item !== 'object') return item;
    const node = item as Expr;
    if (node.k === 'ident') return aliases.get(nameOf(node.id)) ?? item;
    if (node.k === 'lambda' || node.k === 'subquery' || node.k === 'exists' || 'ctes' in item) return item;
    return Object.fromEntries(Object.entries(item).map(([k, v]) => [k, replace(v)]));
  }
  return replace(expr) as Expr;
}

type Factor = Select['from'][number]['relation'];

// A real match may have an entirely null input row (e.g. coalesce(price_time, 0)).
// Attach a single constant to the right input so only unmatched rows lose it.
function markMatches(relation: Factor, marker: Ident): Factor {
  const { query } = new Parser('VALUES (1)').statement() as Of<'query'>;
  const flag: Factor = { k: 'derived', lateral: false, query, alias: { name: marker, columns: [marker] } };
  return { k: 'nested', alias: null, table: { relation, joins: [
    { kind: 'cross', relation: flag, constraint: { k: 'none' }, what: '', match: null },
  ] } };
}

const reverseInequality: Record<string, string> = { '<': '>', '<=': '>=', '>': '<', '>=': '<=' };

function asofJoins(query: Select, names: Names): Select {
  const markers: Ident[] = [];
  let where = query.where;
  const from = query.from.map(group => ({ ...group, joins: group.joins.map((join, index) => {
    if (join.kind !== 'asof' || join.match?.k !== 'ident' || join.constraint.k !== 'on') return join;
    const mode = join.match.id.value;
    if (mode !== '__asof_inner' && mode !== '__asof_left') return join;
    const terms: Expr[] = [];
    function split(e: Expr): void {
      if (e.k === 'nested') return split(e.expr);
      if (e.k === 'binary' && e.op === 'AND') { split(e.left); split(e.right); }
      else terms.push(e);
    }
    split(join.constraint.expr);
    const comparisons = terms.filter(e => e.k === 'binary' && Object.hasOwn(reverseInequality, e.op));
    const comparison = comparisons[0];
    if (comparisons.length !== 1 || comparison.k !== 'binary')
      throw new DuckDBError('BINDER', 'ASOF JOIN expects one inequality');
    const keys = terms.filter(e => e !== comparison);
    // A star in a CTE can hide its output names until planning. Either input
    // can identify the direction of the inequality.
    const { left, op, right } = comparison;
    const reversed = !names.references(right, join.relation) &&
      (names.references(left, join.relation) || names.references(right, group.relation) ||
       group.joins.slice(0, index).some(prior => names.references(right, prior.relation)));
    const match = reversed ? { ...comparison, left: right, op: reverseInequality[op], right: left } : comparison;
    let relation = join.relation;
    if (mode === '__asof_inner') {
      let expr = match.right;
      if (expr.k !== 'ident' && expr.k !== 'compound') {
        const marker = ident('__asof_' + randomUUID().replaceAll('-', ''));
        markers.push(marker);
        relation = markMatches(relation, marker);
        expr = { k: 'ident', id: marker };
      }
      const matched: Expr = { k: 'is', what: 'NULL', negated: true, expr };
      where = where ? { k: 'binary', op: 'AND', left: where, right: matched } : matched;
    }
    const constraint = keys.length ? { k: 'on' as const, expr: keys.reduce((left, right) =>
      ({ k: 'binary', op: 'AND', left, right })) } : { k: 'none' as const };
    return { ...join, relation, match, constraint };
  }) }));
  const items = query.items.map(item => item.k !== 'wildcard' || !markers.length ? item :
    { ...item, options: { ...item.options, exclude: [...(item.options.exclude ?? []), ...markers] } });
  return { ...query, items, from, where };
}

function projections(query: Select, sources: Names): Select {
  const sourceColumns = sources.sources(query);
  query = expandColumns(query, sourceColumns);
  if (query.from.some(group => group.joins.some(j => j.kind === 'asof'))) query = asofJoins(query, sources);
  const aliases = new Map<string, Expr>(), names = new Set<string>();
  const items = query.items.map(item => {
    if (item.k !== 'expr') return item;
    const expr = substitute(item.expr, aliases);
    const display = item.alias ? nameOf(item.alias) : label(item.expr);
    if (!display) return { ...item, expr };
    let name = display;
    for (let i = 1; names.has(name); i++) name = display + ':' + i;
    names.add(name);
    if (item.alias && !sourceColumns.has(display)) aliases.set(display, expr);
    if (!item.alias && name === display && (expr.k === 'compound' || expr.k === 'ident')) return { ...item, expr };
    return { ...item, expr, alias: ident(name) };
  });
  return { ...query, items, where: query.where && substitute(query.where, aliases) };
}

function containsHugeInt(type: Extract<Expr, { k: 'cast' }>['type']): boolean {
  switch (type.k) {
    case 'plain': return type.name === 'HUGEINT';
    case 'array': return containsHugeInt(type.item);
    case 'struct': return type.fields.some(field => containsHugeInt(field.type));
    case 'map': return containsHugeInt(type.key) || containsHugeInt(type.value);
    default: return false;
  }
}

export function adapt(statement: Statement, names: Names): Statement {
  const named = transform(statement, node => {
    if (node.k === 'fullQuery') return setOrder(node as unknown as Query);
    if (node.k !== 'select') return node;
    const query = node as unknown as Select;
    return projections(query, names);
  });
  let hasHugeInt = false;
  const adapted = transform(named, node => {
    if (node.k === 'plain' && node.name === 'HUGEINT') hasHugeInt = true;
    if (node.k === 'custom' && Array.isArray(node.name) && node.name.length === 1 && nameOf(node.name[0]) === 'uinteger')
      return { k: 'plain', name: 'INTEGER', args: [], unsigned: true, tz: 'none' };
    if (node.k === 'plain' && (node.name === 'DECIMAL' || node.name === 'NUMERIC') && Array.isArray(node.args) && !node.args.length)
      return { ...node, args: [18, 3] };
    if (node.k === 'typed') {
      const e = node as unknown as Extract<Expr, { k: 'typed' }>;
      if (containsHugeInt(e.type)) return call('__duck_hugeint', [e]);
    }
    if (node.k === 'cast') {
      const e = node as unknown as Extract<Expr, { k: 'cast' }>;
      if (containsHugeInt(e.type)) {
        const tolerant = e.kind === 'TRY_CAST' || e.kind === 'SAFE_CAST';
        const expr = e.type.k === 'plain' ? call('__duck_integer_input', [e.expr]) : e.expr;
        return call(tolerant ? '__duck_try_hugeint' : '__duck_hugeint', [{ ...e, expr }]);
      }
      if (e.type.k === 'plain' && /^(U?(TINYINT|SMALLINT|INT|INTEGER|BIGINT)|INT[248])$/.test(e.type.name))
        return { ...e, expr: call('__duck_integer_input', [e.expr]) };
    }
    if (node.kind === 'unsupported' && (node.what === 'Semi' || node.what === 'Anti') && 'relation' in node)
      return { ...node, kind: node.what === 'Semi' ? 'leftSemi' : 'leftAnti' };
    if (node.k === 'binary') {
      const e = node as unknown as Extract<Expr, { k: 'binary' }>;
      if (e.op === '->' || e.op === '->>')
        return call(e.op === '->' ? 'json_extract' : 'json_extract_string', [e.left, e.right]);
      if (e.op === '/') return { ...e, left: cast(e.left, 'DOUBLE'), right: cast(e.right, 'DOUBLE') };
      if (e.op === '//') return { ...e, op: '/' };
      if (e.op === '^' || e.op === 'BIT_XOR') return call('power', [e.left, e.right]);
    }
    if (node.k === 'function' && 'bare' in node) return adaptCall(node as unknown as Call);
    if (node.k === 'table' && 'args' in node) return adaptRelation(node as unknown as Relation);
    if (node.k === 'access' && 'chain' in node) {
      const e = node as unknown as Extract<Expr, { k: 'access' }>;
      return { ...e, chain: e.chain.map(part => part.k === 'dot' && part.expr.k === 'ident'
        ? { k: 'dot', expr: stringExpr(nameOf(part.expr.id)) } : part) };
    }
    return node;
  });
  // Preserve the target type until CAST and TRY_CAST have chosen their range check.
  return hasHugeInt ? transform(adapted, node => node.k === 'plain' && node.name === 'HUGEINT'
    ? { ...node, name: 'DECIMAL', args: [39, 0] } : node) : adapted;
}
