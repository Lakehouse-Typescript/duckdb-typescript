import { DataType as D } from 'datafusion-typescript';
import { isDecimal } from 'datafusion-typescript/arrow';
import { DFSchema, exprs, nodes, plans, type LogicalExpr as Expression, type LogicalPlan } from 'datafusion-typescript/engine';
import { cast, nameOf, type Expr } from '../sql.js';

function numericKind(expr: Expr): 'DECIMAL' | 'DOUBLE' | 'FLOAT' | undefined {
  while (expr.k === 'nested' || (expr.k === 'unary' && (expr.op === '+' || expr.op === '-'))) expr = expr.expr;
  if (expr.k === 'value' && expr.value.k === 'number' && /[.eE]/.test(expr.value.text)) return 'DECIMAL';
  if (expr.k === 'binary' && ['+', '-', '*', '/', '%'].includes(expr.op))
    return widest([expr.left, expr.right]);
  if (expr.k === 'case') return widest([...expr.branches.map(b => b.then), ...(expr.otherwise ? [expr.otherwise] : [])]);
  if (expr.k === 'function') {
    const name = nameOf(expr.name.at(-1)!);
    if (!commonInputs.has(name) || name === 'make_array') return;
    const args = expr.args.flatMap(({ value }) => value.k === 'wildcard' || value.k === 'qualifiedWildcard' ? [] : [value]);
    return name === 'nullif' && args.length ? numericKind(args[0]) : widest(args);
  }
  if (expr.k !== 'cast' || expr.type.k !== 'plain') return;
  switch (expr.type.name) {
    case 'DOUBLE': case 'DOUBLE PRECISION': return 'DOUBLE';
    case 'REAL': case 'FLOAT': return 'FLOAT';
    case 'DECIMAL': case 'NUMERIC': return 'DECIMAL';
    default: return undefined;
  }
}

function widest(args: readonly Expr[]) {
  const kinds = args.map(numericKind);
  return kinds.includes('DOUBLE') ? 'DOUBLE' : kinds.includes('FLOAT') ? 'FLOAT'
    : kinds.includes('DECIMAL') ? 'DECIMAL' : undefined;
}

// VALUES chooses a column type during planning. Promote decimal literals before
// that step, while explicit decimal casts can still be distinguished from implicit ones.
export function numericRows(rows: Expr[][]) {
  const widths = new Map<number, 'DOUBLE' | 'FLOAT'>();
  for (const row of rows) {
    for (const [i, expr] of row.entries()) {
      const kind = numericKind(expr);
      if (kind === 'DOUBLE' || (kind === 'FLOAT' && !widths.has(i))) widths.set(i, kind);
    }
  }
  if (!widths.size) return rows;
  return rows.map(row => row.map((expr, i) => {
    const width = widths.get(i);
    return width && numericKind(expr) === 'DECIMAL' ? cast(expr, width) : expr;
  }));
}

const comparisons = new Set(['=', '!=', '<', '<=', '>', '>=', 'IS DISTINCT FROM', 'IS NOT DISTINCT FROM']);
const commonInputs = new Set(['coalesce', 'greatest', 'least', 'nullif', 'make_array']);
const double = (t: D) => t.kind === 'Float64';

function widen(schema: DFSchema, indices: Set<number>) {
  return new DFSchema(schema.fields.map((f, i) =>
    indices.has(i) ? { ...f, field: f.field.withType(D.Float64) } : f), schema.metadata, schema.deps);
}

// With both DECIMAL and DOUBLE in one comparison or result, DuckDB chooses
// DOUBLE. Choosing a fixed decimal scale here can turn 1e-20 into zero.
export function promoteDoubles(plan: LogicalPlan) {
  return nodes.planUpAll(plan, node => {
    if (node.kind === 'union') {
      const columns = new Set<number>();
      node.schema.fields.forEach(({ field }, i) => {
        if (isDecimal(field.type) && node.plans.some(p => double(p.schema.field(i).type))) columns.add(i);
      });
      if (!columns.size) return node;
      const schema = widen(node.schema, columns);
      return new nodes.Union(node.plans.map(p => plans.coercePlan(p, schema)), schema);
    }
    let input: LogicalPlan | undefined;
    function typeOf(expr: Expression) {
      if (expr.kind === 'literal') return expr.value.type;
      if (expr.kind === 'cast') return expr.field.type;
      input ??= new nodes.EmptyRelation(false, node.kind === 'tableScan' ? node.fullSchema :
        node.inputs().reduce((schema, child) => schema.merge(child.schema), DFSchema.empty()));
      return new nodes.Projection([expr], input).schema.field(0).type;
    }
    function common(values: readonly Expression[]) {
      const types = values.map(typeOf);
      if (!types.some(double) || !types.some(isDecimal)) return values;
      return values.map((e, i) => isDecimal(types[i]) ? e.cast(D.Float64) : e);
    }
    function rewrite(e: Expression): Expression {
      if (e.kind === 'inSubquery' || e.kind === 'setComparison') {
        const query = e.subquery.plan;
        const left = typeOf(e.expr), right = query.schema.field(0).type;
        if (double(right) && isDecimal(left)) return e.withChildren([e.expr.cast(D.Float64)]);
        if (double(left) && isDecimal(right)) {
          const converted = plans.coercePlan(query, widen(query.schema, new Set([0])));
          const subquery = e.subquery.withPlan(converted);
          return e.kind === 'inSubquery' ? new exprs.InSubqueryExpr(e.expr, subquery, e.negated)
            : new exprs.SetComparisonExpr(e.expr, e.op, e.quantifier, subquery);
        }
      }
      if (e.kind === 'case') {
        const when = e.branches.map(b => b[0]), then = e.branches.map(b => b[1]);
        const tests = e.operand ? [e.operand, ...when] : when;
        const outputs = e.otherwise ? [...then, e.otherwise] : then;
        const keys = e.operand ? common(tests) : tests, results = common(outputs);
        if (keys === tests && results === outputs) return e;
        return new exprs.CaseExpr(e.operand && keys[0],
          then.map((_, i) => [keys[i + (e.operand ? 1 : 0)], results[i]]), e.otherwise && results[then.length]);
      }
      if (e.kind === 'between' || e.kind === 'inList' || (e.kind === 'binary' && comparisons.has(e.op)) ||
          (e.kind === 'scalarFn' && commonInputs.has(e.func.name))) {
        const args = e.children(), converted = common(args);
        if (args === converted) return e;
        // NULLIF compares using the common type and returns the original first argument.
        if (e.kind === 'scalarFn' && e.func.name === 'nullif')
          return new exprs.CaseExpr(null, [[converted[0].eq(converted[1]), exprs.literal(null)]], args[0]);
        return e.withChildren(converted);
      }
      return e;
    }
    const mapped = nodes.mapPlanExprs(node, expr => {
      const next = exprs.mapUp(expr, rewrite);
      return next !== expr && plans.namesOutput(node) ? plans.keepName(expr, next) : next;
    });
    return nodes.refresh(mapped);
  });
}
