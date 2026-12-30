import { fold, numberExpr, type Query } from '../sql.js';

// A set exposes the left labels, but DuckDB also resolves ORDER BY against
// projections from later branches. Keep the direction and null placement.
export function setOrder(query: Query): Query {
  const { body, orderBy } = query;
  if (body.k !== 'setOp' || !orderBy || 'all' in orderBy) return query;
  const labels = new Map<string, number>(), fields = new Map<string, number>();
  const remember = (map: Map<string, number>, name: string, index: number) => {
    const key = fold(name);
    if (!map.has(key)) map.set(key, index);
    else if (map.get(key) !== index) map.set(key, 0);
  };
  const pending: Query['body'][] = [body];
  while (pending.length) {
    const branch = pending.pop()!;
    if (branch.k === 'query') pending.push(branch.query.body);
    if (branch.k === 'setOp') {
      if (branch.quantifier.toLowerCase().endsWith('byname')) return query;
      pending.push(branch.right, branch.left);
    }
    if (branch.k !== 'select') continue;
    const input = branch.from.length === 1 && !branch.from[0].joins.length ? branch.from[0].relation : undefined;
    const table = input && 'alias' in input && input.alias ? input.alias.name :
      input?.k === 'table' ? input.name.at(-1) : undefined;
    for (const [i, item] of branch.items.entries()) {
      if (item.k !== 'expr') break; // A wildcard can occupy several slots.
      if (item.alias) remember(labels, item.alias.value, i + 1);
      const expr = item.expr;
      if (expr.k !== 'compound' && expr.k !== 'ident') continue;
      const name = expr.k === 'compound' ? expr.parts.at(-1)! : expr.id;
      const source = expr.k === 'compound' ? expr.parts.at(-2) : table;
      remember(fields, JSON.stringify([name.value]), i + 1);
      if (source) remember(fields, JSON.stringify([source.value, name.value]), i + 1);
    }
  }
  return { ...query, orderBy: orderBy.map(key => {
    const expr = key.expr;
    const name = expr.k === 'ident' ? fold(expr.id.value) : undefined;
    const position = name !== undefined ? labels.get(name) ?? fields.get(JSON.stringify([name])) :
      expr.k === 'compound' ? fields.get(fold(JSON.stringify(expr.parts.slice(-2).map(id => id.value)))) : undefined;
    return position ? { ...key, expr: numberExpr(position) } : key;
  }) };
}
