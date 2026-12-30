import { randomUUID } from 'node:crypto';
import { Parser } from 'datafusion-typescript/engine';
import { DuckDBError } from '../errors.js';
import type { Names } from '../names.js';
import { ident, type Expr, type Ident, type Of, type Select } from '../sql.js';

type Factor = Select['from'][number]['relation'];
type Join = Select['from'][number]['joins'][number];

function oneRow(name: Ident): Factor {
  const { query } = new Parser('VALUES (1)').statement() as Of<'query'>;
  return { k: 'derived', lateral: false, query, alias: { name, columns: [name] } };
}

// A real match may have an entirely null input row (e.g. coalesce(price_time, 0)).
// Attach a single constant to the right input so only unmatched rows lose it.
function markMatches(relation: Factor, marker: Ident): Factor {
  return { k: 'nested', alias: null, table: { relation, joins: [
    { kind: 'cross', relation: oneRow(marker), constraint: { k: 'none' }, what: '', match: null },
  ] } };
}

const reverseInequality: Record<string, string> = { '<': '>', '<=': '>=', '>': '<', '>=': '<=' };

export function asofJoins(query: Select, names: Names): Select {
  const markers: Ident[] = [];
  let where = query.where;
  const from = query.from.map(group => ({ ...group, joins: group.joins.flatMap<Join>((join, index) => {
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
    const constraint = keys.length ? { k: 'on' as const, expr: keys.reduce((left, right) =>
      ({ k: 'binary', op: 'AND', left, right })) } : { k: 'none' as const };
    if (mode === '__asof_inner') {
      let expr = match.right;
      if (expr.k !== 'ident' && expr.k !== 'compound') {
        const marker = ident('__asof_' + randomUUID().replaceAll('-', ''));
        markers.push(marker);
        relation = markMatches(relation, marker);
        expr = { k: 'ident', id: marker };
      }
      const matched: Expr = { k: 'is', what: 'NULL', negated: true, expr };
      // The engine supplies left ASOF. A later join can shadow the match
      // column or introduce genuine rows with a null key. Test it locally.
      if (index + 1 < group.joins.length || query.from.length > 1) {
        const flag = ident('__matched_' + randomUUID().replaceAll('-', ''));
        return [{ ...join, relation, match, constraint },
          { kind: 'leftSemi', relation: oneRow(flag), constraint: { k: 'on', expr: matched }, what: '', match: null }];
      }
      where = where ? { k: 'binary', op: 'AND', left: where, right: matched } : matched;
    }
    return { ...join, relation, match, constraint };
  }) }));
  const items = query.items.map(item => item.k !== 'wildcard' || !markers.length ? item :
    { ...item, options: { ...item.options, exclude: [...(item.options.exclude ?? []), ...markers] } });
  return { ...query, items, from, where };
}
