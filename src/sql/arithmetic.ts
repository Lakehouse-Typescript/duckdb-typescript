import { DataType as D, Field, type SessionContext } from 'datafusion-typescript';
import { arith, cast, isDecimal, isFloat, isInteger, isString, Scalar, typeEquals } from 'datafusion-typescript/arrow';
import { DFSchema, exprs, nodes, plans, signature,
  type LogicalExpr, type LogicalPlan, type ScalarFunction } from 'datafusion-typescript/engine';
import { checkedCast, wideInteger } from '../hugeint.js';

const huge = D.Decimal256(39, 0);
const width = (type: D) => Number(type.kind.replace(/^U?Int/, ''));
const unsigned = (type: D) => type.kind.startsWith('U');

function literal(expr: LogicalExpr) {
  if (expr.kind !== 'literal' || expr.value.type.kind !== 'Int64' || expr.value.isNull) return;
  return BigInt(expr.value.value as number | bigint);
}

function fits(value: bigint, type: D) {
  return (unsigned(type) ? BigInt.asUintN : BigInt.asIntN)(width(type), value) === value;
}

// An integer literal takes the other operand's type when it fits. A pair
// of ordinary literals starts at INTEGER, even on a 64-bit host.
function commonType(expr: exprs.BinaryExpr, left: D, right: D): D {
  if (wideInteger(left) || wideInteger(right)) return huge;
  const a = literal(expr.left), b = literal(expr.right);
  if (a !== undefined && b === undefined && fits(a, right)) return right;
  if (b !== undefined && a === undefined && fits(b, left)) return left;
  // DuckDB parses -2147483648 as the negation of a BIGINT literal.
  if (a !== undefined && a > -2147483648n && a <= 2147483647n) left = D.Int32;
  if (b !== undefined && b > -2147483648n && b <= 2147483647n) right = D.Int32;
  if (unsigned(left) === unsigned(right)) return width(left) >= width(right) ? left : right;
  const [s, u] = unsigned(left) ? [right, left] : [left, right];
  if (width(s) > width(u)) return s;
  return u.kind === 'UInt64' ? huge : D.Int64;
}

function operation(name: string, op: '+' | '-' | '*' | 'negative'): ScalarFunction {
  return {
    name, signature: signature.signature(signature.sig.any(op === 'negative' ? 1 : 2)), strict: true,
    // A huge integer can overflow in a branch that CASE never selects.
    keepCall: args => wideInteger(args[0].type),
    returnType: ({ types }) => types[0],
    returnField: ({ fields }) => new Field('', fields[0].type, fields.some(f => f.nullable)),
    invoke([left, right], { n, returnType }) {
      const result = op === 'negative' ? arith('-', new Scalar(left.type, 0), left, n, true)
        : arith(op, left, right, n, true);
      return wideInteger(returnType) ? cast(checkedCast(result, false), returnType) : result;
    },
  };
}

const operators = {
  '+': operation('__duck_add', '+'), '-': operation('__duck_subtract', '-'),
  '*': operation('__duck_multiply', '*'), negative: operation('__duck_negate', 'negative'),
};

const integer = (type: D) => isInteger(type) || wideInteger(type);

// Resolve the input fields before optimization. Once an unchecked operator
// folds or writes a fixed-width vector, the original value is already lost.
export function checkedArithmetic(plan: LogicalPlan, scalar: SessionContext['state']['functions']['scalar']): LogicalPlan {
  return nodes.planUpAll(plan, node => {
    let input: LogicalPlan | undefined;
    function typeOf(expr: LogicalExpr) {
      if (expr.kind === 'literal') return expr.value.type;
      if (expr.kind === 'cast') return expr.field.type;
      input ??= new nodes.EmptyRelation(false, node.kind === 'tableScan' ? node.fullSchema :
        node.inputs().reduce((schema, child) => schema.merge(child.schema), DFSchema.empty()));
      return new nodes.Projection([expr], input).schema.field(0).type;
    }
    function rewrite(expr: LogicalExpr): LogicalExpr {
      // The planner inserts assignment casts after SQL adaptation, both in
      // VALUES and around projected columns. Give them the explicit CAST rules.
      if (plan.kind === 'dml' && expr.kind === 'cast' && !expr.safe && integer(expr.type)) {
        const kind = wideInteger(expr.type) ? 'hugeint' : unsigned(expr.type) ? 'unsigned' : 'integer';
        const fn = scalar.get('__duck_' + kind + '_input')!;
        const input = expr.expr.kind === 'scalarFn' && expr.expr.func.name === fn.name ? expr.expr.args[0] : expr.expr;
        const source = typeOf(input);
        if (isString(source) || isFloat(source) || (isDecimal(source) && source.scale > 0) ||
            source.kind === 'Boolean' || (node.kind === 'projection' && integer(source))) {
          // An empty selection never evaluates its assignments. Defer constant
          // conversions until the filter has found rows to update or insert.
          const convert = node.kind === 'projection' ? { ...fn, keepCall: () => true } : fn;
          return expr.withChildren([new exprs.ScalarFnExpr(convert, [input])]);
        }
      }
      if (expr.kind === 'unary' && expr.op === 'negative' && integer(typeOf(expr.expr)))
        return new exprs.ScalarFnExpr(operators.negative, [expr.expr]);
      if (expr.kind !== 'binary' || (expr.op !== '+' && expr.op !== '-' && expr.op !== '*')) return expr;
      const left = typeOf(expr.left), right = typeOf(expr.right);
      if (!integer(left) || !integer(right)) return expr;
      const type = commonType(expr, left, right);
      return new exprs.ScalarFnExpr(operators[expr.op], [
        typeEquals(left, type) ? expr.left : expr.left.cast(type),
        typeEquals(right, type) ? expr.right : expr.right.cast(type),
      ]);
    }
    function one(expression: LogicalExpr): LogicalExpr {
      const checked = exprs.mapUp(expression, rewrite);
      if (checked === expression) return expression;
      // VALUES already has a common type for each column, including any
      // target type supplied by INSERT. Keep that type after checking.
      if (node.kind === 'values') {
        const type = typeOf(expression);
        return typeEquals(typeOf(checked), type) ? checked : checked.cast(type);
      }
      return plans.namesOutput(node) ? plans.keepName(expression, checked) : checked;
    }
    const mapped = nodes.mapPlanExprs(node, e => e.kind === 'groupingSet' ? exprs.mapChildren(e, one) : one(e));
    // A narrow result can replace a BIGINT expression in the assignment.
    // Give the table its declared storage width after evaluating the result.
    if (mapped.kind === 'dml' && mapped.input.schema.length === mapped.target.schema.fields.length &&
        mapped.input.schema.fields.some(({ field }, i) => !typeEquals(field.type, mapped.target.schema.fields[i].type))) {
      const converted = plans.coercePlan(mapped.input, DFSchema.fromSchema(mapped.target.schema));
      return mapped.rebuild(mapped.expressions(), [converted]);
    }
    return nodes.refresh(mapped);
  });
}
