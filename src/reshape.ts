import { randomUUID } from 'node:crypto';
import { DataType, udf, type DataFrame, type SessionContext } from 'datafusion-typescript';
import { isDecimal } from 'datafusion-typescript/arrow';
import { Parser, type Statement } from 'datafusion-typescript/engine';
import { DuckDBError } from './errors.js';
import { cast, fold, quote, str, stringExpr, tokens, transform, type Expr, type Token } from './sql.js';

interface PivotEntry { expr: Expr; alias?: string }
interface PivotValue { value: string | null; alias?: string }
type PivotLiteral = { value: string | null; id: string } | { type: 'DATE' | 'TIMESTAMP'; text: string };

interface Pivot {
  kind: 'pivot';
  column: string;
  values?: PivotEntry[];
  groups?: string[];
  aggregates: { fn: string; column?: string; alias?: string }[];
}
interface Unpivot { kind: 'unpivot'; columns: string[]; name: string; value: string }
export type Reshape = (Pivot | Unpivot) & { suffix: string };

function invalid(): never {
  throw new DuckDBError('PARSER', 'Expected PIVOT source ON column USING aggregate or UNPIVOT source ON columns INTO NAME name VALUE value');
}
function identifier(t: Token): string {
  if (t?.kind === 'identifier') return t.text.slice(1, -1).replaceAll(t.text[0].repeat(2), t.text[0]);
  if (t?.kind === 'word') return t.text;
  return invalid();
}
function column(t: Token): string {
  return t?.kind === 'word' ? t.text.toLowerCase() : identifier(t);
}
function list<T>(items: Token[], read: (t: Token) => T) {
  if (items.length % 2 === 0) invalid();
  const out: T[] = [];
  for (const [i, token] of items.entries()) {
    if (i % 2 === 0) out.push(read(token));
    else if (token.text !== ',') invalid();
  }
  return out;
}

function pivotEntries(sql: string, items: Token[]): PivotEntry[] {
  const entries: PivotEntry[] = [];
  let first = 0;
  for (let i = 0; i <= items.length; i++) {
    if (i < items.length && (items[i].text !== ',' || items[i].depth !== 1)) continue;
    if (first === i) invalid();
    // The expression parser's default dialect treats numeric separators as an alias.
    const text = sql.slice(items[first].start, items[i - 1].end)
      .replace(/^[+-]?\s*[\d.][\d._]*(?:e[+-]?[\d_]+)?/i, n => n.replaceAll(/(?<=\d)_(?=\d)/g, ''));
    // Keep placeholders in the tree so a prepared PIVOT binds them on every execution.
    const { expr, alias } = new Parser(text).singleExpr();
    entries.push({ expr, alias: alias?.value });
    first = i + 1;
  }
  return entries;
}

function floatText(number: number): string {
  if (Number.isNaN(number)) return 'nan';
  if (!Number.isFinite(number)) return number < 0 ? '-inf' : 'inf';
  if (Object.is(number, -0)) return '-0.0';
  const magnitude = Math.abs(number);
  if (magnitude >= 1e16 || (magnitude > 0 && magnitude < 1e-4))
    return number.toExponential().replace(/e-(\d)$/, 'e-0$1');
  return Number.isInteger(number) ? number + '.0' : String(number);
}

function pivotNumber(text: string, negative: boolean) {
  if (text.startsWith('-')) {
    text = text.slice(1);
    negative = !negative;
  }
  if (/[eE]/.test(text)) {
    const number = negative ? -Number(text) : Number(text);
    const value = floatText(number);
    return { value, id: number === 0 ? 'n:0' : 'f:' + value };
  }
  // Preserve decimal scale and all integer digits, including keys beyond 2^53.
  const [integer, fraction] = text.split('.');
  const whole = integer.replace(/^0+(?=\d)/, '');
  const zero = !/[1-9]/.test(text);
  const sign = negative && !zero ? '-' : '';
  const decimal = fraction ? '.' + fraction : '';
  const value = sign + whole + decimal;
  return { value, id: zero ? 'n:0' : 'n:' + sign + (whole || '0') + decimal };
}

// DuckDB compares the text of each key but checks for duplicates before converting
// values to text. A numeric 2 and a string '2' can occupy separate columns.
function pivotLiteral(expr: Expr): PivotLiteral {
  if (expr.k === 'nested') return pivotLiteral(expr.expr);
  if (expr.k === 'ident') return { value: expr.id.value, id: 's:' + expr.id.value };
  if (expr.k === 'unary' && (expr.op === '-' || expr.op === '+')) {
    if (expr.expr.k !== 'value' || expr.expr.value.k !== 'number') invalid();
    return pivotNumber(expr.expr.value.text, expr.op === '-');
  }
  if ((expr.k === 'typed' || expr.k === 'cast') && expr.type.k === 'plain' &&
      (expr.type.tz === 'none' || expr.type.tz === 'without') &&
      (expr.type.name === 'DATE' || expr.type.name === 'TIMESTAMP')) {
    const value = expr.k === 'typed' ? expr.value : expr.expr.k === 'value' &&
      (expr.kind === 'CAST' || expr.kind === '::') ? expr.expr.value : undefined;
    if (value?.k === 'string') return { type: expr.type.name, text: value.text };
  }
  // Bigint parameters bind as CAST('…' AS BIGINT) or CAST('…' AS HUGEINT).
  if (expr.k === 'cast' && expr.type.k === 'plain' && ['BIGINT', 'HUGEINT'].includes(expr.type.name) &&
      expr.expr.k === 'value' && expr.expr.value.k === 'string' && /^-?\d+$/.test(expr.expr.value.text)) {
    const value = BigInt(expr.expr.value.text).toString();
    return { value, id: 'n:' + value };
  }
  if (expr.k !== 'value') invalid();
  const v = expr.value;
  switch (v.k) {
    case 'null': return { value: null, id: 'null' };
    case 'bool': return { value: String(v.value), id: v.value ? 'n:1' : 'n:0' };
    case 'string': case 'dollar': case 'escaped': return { value: v.text, id: 's:' + v.text };
    case 'number': return pivotNumber(v.text, false);
    default: return invalid();
  }
}

function keyText(expression: string, timestamp: boolean): string {
  // TIMESTAMP uses microseconds. Trim the fractional part down to its last significant digit.
  return timestamp ? `rtrim(rtrim(to_char(${expression}, '%Y-%m-%d %H:%M:%S.%6f'), '0'), '.')`
    : `CAST(${expression} AS VARCHAR)`;
}

async function explicitValues(ctx: SessionContext, entries: PivotEntry[], signal: AbortSignal): Promise<PivotValue[]> {
  const literals = entries.map(entry => pivotLiteral(entry.expr));
  // Let the SQL engine validate the calendar and normalize all typed literals in one pass.
  const dates = literals.flatMap((literal, i) => {
    if (!('type' in literal)) return [];
    const expression = `${literal.type} ${str(literal.text)}`;
    return [`${keyText(expression, literal.type === 'TIMESTAMP')} AS k${i}`];
  });
  const row = dates.length ? await ctx.sql<Record<string, string>>('SELECT ' + dates.join(', ')).first({ signal }) : undefined;
  const seen = new Set<string>();
  return literals.map((literal, i) => {
    const value = 'type' in literal ? row!['k' + i] : literal.value;
    const id = 'type' in literal ? literal.type + ':' + value : literal.id;
    if (seen.has(id))
      throw new DuckDBError('BINDER', `The value "${value ?? 'NULL'}" was specified multiple times in the IN clause`);
    seen.add(id);
    return { value, alias: entries[i].alias };
  });
}

function outputNames(groups: string[]) {
  const next = new Map(groups.map(name => [fold(name), 1]));
  return (name: string) => {
    const base = fold(name);
    let index = next.get(base) ?? 1;
    let result = name;
    while (next.has(fold(result))) result = name + '_' + index++;
    next.set(base, index);
    next.set(fold(result), 1);
    return quote(result);
  };
}

// DuckDB quotes every keyword in generated expression labels, including unreserved names.
// DuckDB v2.0.1: SELECT DISTINCT keyword_name FROM duckdb_keywords() ORDER BY keyword_name
const labelKeywords = new Set(`
abort absolute access action add admin after aggregate all also alter always analyse analyze and anti any approx
array as asc asof assertion assignment asymmetric at attach attribute authorization backward before begin between
bigint binary bit boolean both by cache call called cascade cascaded case cast catalog centuries century chain
char character characteristics check checkpoint class close cluster coalesce collate collation column columns
comment comments commit committed compression concurrently configuration conflict connect connection constraint
constraints content continue conversion copy cost create cross csv cube current cursor cycle data database day
days deallocate dec decade decades decimal declare default defaults deferrable deferred definer delete delimiter
delimiters depends desc describe destroy detach dictionary disable discard disconnect distance distinct do
document domain double drop each else enable encoding encrypted end enum error escape event exact except exclude
excluding exclusive execute exists explain export export_state extension extensions external extract false family
fetch filter first float following for force foreign forward freeze from full function functions generated glob
global grant granted group grouping grouping_id groups handler having header hold hour hours identity if ignore
ilike immediate immutable implicit import in include including increment index indexes inherit inherits initially
inline inner inout input insensitive insert install instead int integer intersect interval into invoker is isnull
isolation join json key label lambda language large last lateral leading leakproof left level like limit listen
load local location lock locked logged macro map mapping match matched materialized maxvalue merge method
microsecond microseconds millennia millennium millisecond milliseconds minute minutes minvalue mode month months
move name names national natural nchar nearest new next no none not nothing notify notnull nowait null nullif
nulls numeric object of off offset oids old on only operator option options or order ordinality others out outer
over overlaps overlay overriding owned owner parallel parser partial partition partitioned passing password
percent persistent pivot pivot_longer pivot_wider placing plans policy position positional pragma preceding
precision prepare prepared preserve primary prior privileges procedural procedure program publication qualify
quarter quarters quote range read real reassign recheck recursive ref references referencing refresh register
reindex relative release rename repeatable replace replica reset resource resources respect restart restrict
returning returns revoke right role rollback rollup row rows rule sample savepoint schema schemas scope scroll
search second seconds secret secure security select semi sequence sequences serializable server session set setof
sets share show similar similarity simple skip smallint snapshot some sorted source sql stable standalone start
statement statistics stdin stdout storage stored strict strip struct subscription substring summarize symmetric
sysid system table tables tablesample tablespace target temp template temporary text then ties time timestamp to
trailing transaction transform treat trigger trim true truncate trusted try_cast tuple type types unbounded
uncommitted unencrypted union unique unknown unlisten unlogged unpack unpivot until update use user using vacuum
valid validate validator value values varchar variable variadic varying verbose version view views virtual
volatile week weeks when where whitespace window with within without work wrapper write xml xmlattributes
xmlconcat xmlelement xmlexists xmlforest xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable year years
yes zone
`.trim().split(/\s+/));

function labelIdentifier(name: string) {
  return /^[a-z_]\w*$/i.test(name) && !labelKeywords.has(fold(name)) ? name : quote(name);
}

function numericKind(expr: Expr) {
  while (expr.k === 'nested' || (expr.k === 'unary' && (expr.op === '+' || expr.op === '-'))) expr = expr.expr;
  if (expr.k === 'value' && expr.value.k === 'number' && expr.value.text.includes('.')) return 'DECIMAL';
  if (expr.k !== 'cast' || expr.type.k !== 'plain') return;
  switch (expr.type.name) {
    case 'DOUBLE': case 'DOUBLE PRECISION': return 'DOUBLE';
    case 'REAL': case 'FLOAT': return 'FLOAT';
    case 'DECIMAL': case 'NUMERIC': return 'DECIMAL';
    default: return undefined;
  }
}

// The key's SQL type determines both its generated name and which IN values match.
export function pivotSource(statement: Statement): Statement {
  return transform(statement, node => {
    if (node.k === 'value') {
      const { value } = node as unknown as Extract<Expr, { k: 'value' }>;
      if (value.k !== 'number') return node;
      const text = value.text;
      if (/[eE]/.test(text)) return cast(stringExpr(text), 'DOUBLE');
      // DuckDB keeps an integer digit for 0.5, unlike .5.
      if (/^0+\.\d+$/.test(text) && text.length <= 39) {
        const args = [text.length - 1, text.length - text.indexOf('.') - 1];
        return { k: 'cast', kind: 'CAST', expr: stringExpr(text), format: false,
          type: { k: 'plain', name: 'DECIMAL', args, tz: 'none', unsigned: false } } satisfies Expr;
      }
    }
    if (node.k !== 'values') return node;
    // In a mixed numeric VALUES column, floating point takes precedence over decimal.
    const rows = node.rows as Expr[][];
    const widths = new Map<number, 'DOUBLE' | 'FLOAT'>();
    for (const row of rows) {
      for (const [i, expr] of row.entries()) {
        const kind = numericKind(expr);
        if (kind === 'DOUBLE' || (kind === 'FLOAT' && !widths.has(i))) widths.set(i, kind);
      }
    }
    if (!widths.size) return node;
    return { ...node, rows: rows.map(row => row.map((expr, i) => {
      const width = widths.get(i);
      return width && numericKind(expr) === 'DECIMAL' ? cast(expr, width) : expr;
    })) };
  });
}

export function parseReshape(sql: string): { sql: string; reshape: Reshape } {
  const all = tokens(sql);
  const on = all.findIndex(t => !t.depth && t.upper === 'ON');
  if (on < 2) invalid();
  const source = 'SELECT * FROM ' + sql.slice(all[0].end, all[on].start);
  const end = all.find(t => t.start > all[on].end && !t.depth && ['ORDER', 'LIMIT', 'OFFSET'].includes(t.upper));
  const suffix = end ? sql.slice(end.start) : '';
  const args = all.slice(on + 1, end ? all.indexOf(end) : undefined);
  if (all[0].upper === 'UNPIVOT') {
    const i = args.findIndex(t => t.upper === 'INTO');
    if (i < 1 || args[i + 1]?.upper !== 'NAME' || args[i + 3]?.upper !== 'VALUE' || i + 5 !== args.length) invalid();
    return { sql: source, reshape: { kind: 'unpivot', columns: list(args.slice(0, i), column),
      name: column(args[i + 2]), value: column(args[i + 4]), suffix } };
  }
  const spec: Reshape = { kind: 'pivot', column: identifier(args[0]), aggregates: [], suffix };
  let i = 1;
  if (args[i]?.upper === 'IN') {
    const close = args.findIndex(t => t.text === ')' && t.depth === 0);
    if (args[i + 1]?.text !== '(' || close < 0) invalid();
    spec.values = pivotEntries(sql, args.slice(i + 2, close));
    i = close + 1;
  }
  if (args[i]?.upper === 'USING') {
    i++;
    for (;;) {
      const fn = column(args[i++]);
      if (!/^[a-z_]\w*$/i.test(fn) || args[i++]?.text !== '(') invalid();
      const arg = args[i++], field = arg?.text === '*' ? undefined : identifier(arg);
      if (args[i++]?.text !== ')') invalid();
      let alias: string | undefined;
      if (args[i]?.upper === 'AS') { i++; alias = identifier(args[i++]); }
      else if (args[i] && args[i].text !== ',' && args[i].upper !== 'GROUP') alias = identifier(args[i++]);
      spec.aggregates.push({ fn, column: field, alias });
      if (args[i]?.text !== ',') break;
      i++;
    }
  } else spec.aggregates.push({ fn: 'count' });
  if (args[i]?.upper === 'GROUP' && args[i + 1]?.upper === 'BY') spec.groups = list(args.slice(i + 2), identifier);
  else if (i !== args.length) invalid();
  return { sql: source, reshape: spec };
}

export async function reshapeSQL(ctx: SessionContext, frame: DataFrame, spec: Reshape, signal: AbortSignal): Promise<string> {
  const source = '__reshape_' + randomUUID().replaceAll('-', '');
  const columns = frame.schema.names();
  if (spec.kind === 'unpivot') {
    ctx.register(source, frame);
    const keep = columns.filter(n => !spec.columns.includes(n)).map(quote);
    const names = `unnest([${spec.columns.map(str).join(',')}]) AS ${quote(spec.name)}`;
    const values = `unnest([${spec.columns.map(quote).join(',')}]) AS ${quote(spec.value)}`;
    const inner = `SELECT ${[...keep, names, values].join(', ')} FROM ${source}`;
    return `SELECT * FROM (${inner}) WHERE ${quote(spec.value)} IS NOT NULL ${spec.suffix}`;
  }

  // Dynamic pivots discover keys and aggregate the same materialized input, even for volatile queries.
  ctx.register(source, spec.values ? frame : await frame.cache({ signal }));
  const fields = new Map(columns.map(name => [fold(name), name]));
  const resolve = (name: string) => {
    const field = fields.get(fold(name));
    if (field === undefined) throw new DuckDBError('BINDER', 'Unknown PIVOT column ' + name);
    return field;
  };
  const field = resolve(spec.column);
  const key = quote(field), type = frame.schema.field(field)!.type;
  let text = keyText(key, type.kind === 'Timestamp' && type.tz === null);
  if (type.kind === 'Float32' || type.kind === 'Float64') {
    // Start with the source width's shortest representation, including for FLOAT.
    const name = source + '_float';
    ctx.register(udf({ name, args: [DataType.Utf8], returns: DataType.Utf8,
      run: s => s.endsWith('inf') ? s : floatText(Number(s)) }));
    text = `${name}(${text})`;
  } else if (isDecimal(type) && type.scale === type.precision) {
    text = `replace(${text}, '0.', '.')`;
  }
  let values = spec.values && await explicitValues(ctx, spec.values, signal);
  if (!values) {
    const keys = await ctx.sql<{ k: string }>(`SELECT DISTINCT ${text} AS k FROM ${source} WHERE ${key} IS NOT NULL ORDER BY k`);
    values = (await keys.toRows({ signal })).map(row => ({ value: row.k }));
  }
  const used = new Set([field]);
  const measures = spec.aggregates.map(({ fn, column, alias }) => {
    const field = column === undefined ? undefined : resolve(column);
    if (field !== undefined) used.add(field);
    const argument = field === undefined ? '*' : quote(field);
    const display = column === undefined ? 'count_star()' : `${labelIdentifier(fn)}(${labelIdentifier(column)})`;
    return { aggregate: `${fn}(${argument})`, name: alias ?? (spec.aggregates.length > 1 ? display : '') };
  });
  const groups = spec.groups?.map(resolve) ?? columns.filter(n => !used.has(n));
  const output = groups.map(quote);
  const unique = outputNames(groups);
  for (const { value, alias } of values) {
    const prefix = alias ?? (value === '' ? "''" : value ?? 'NULL');
    const filter = value === null ? `${key} IS NULL` : `${text} = ${str(value)}`;
    for (const { aggregate, name } of measures) {
      output.push(`${aggregate} FILTER (WHERE ${filter}) AS ${unique(name ? prefix + '_' + name : prefix)}`);
    }
  }
  if (!output.length) throw new DuckDBError('BINDER', 'PIVOT needs one or more output columns');
  const by = groups.length ? 'GROUP BY ' + groups.map(quote).join(', ') : '';
  return `SELECT ${output.join(', ')} FROM ${source} ${by} ${spec.suffix}`;
}
