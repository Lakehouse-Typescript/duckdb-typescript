#!/usr/bin/env node
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { stdin, stdout } from 'node:process';
import { DuckDB } from './database.js';
import { DuckDBError } from './errors.js';
import { type QueryResult } from './result.js';
import { splitSQL, tokens } from './sql.js';

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === 'duckdb-typescript' ? invokedName : 'duckdb-ts';

const help = `Usage: ${cliName} [database.dtsdb] [options]
  -c, --command SQL  Run SQL and exit. Repeat for multiple commands.
  -f, --file FILE    Run a SQL script. Use - for standard input.
  -json, -csv, -list, -table   Choose output format.
  -header, -noheader           Show or hide column names.
  -readonly          Open an existing snapshot for reading.
  -h, --help         Show this help.
  -v, --version      Print the installed version.

Use an interactive terminal for the shell, or pipe SQL through standard input.
With no database path, the session runs in memory.

Example:
  ${cliName} -json -c "SELECT 1 AS id"`;
const commands = '.tables   .schema TABLE   .mode table|csv|json|list   .headers on|off   .quit';
const modes = ['table', 'json', 'csv', 'list'];
interface Output { mode: string; header: boolean }
function cell(value: unknown, nil: string) {
  if (value === null) return nil;
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}
function csv(value: string) {
  return /[",\r\n]/.test(value) ? '"' + value.replaceAll('"', '""') + '"' : value;
}

function print(result: QueryResult, output: Output) {
  if (!result.columnCount) return;
  if (output.mode === 'json') {
    stdout.write(JSON.stringify(result) + '\n');
    return;
  }
  const table = output.mode === 'table';
  const rows = result.getRowsJson().map(row => row.map(v => cell(v, table ? 'NULL' : '')));
  const names = result.columnNames();
  if (output.header) rows.unshift(names);
  if (!table) {
    for (const row of rows) stdout.write((output.mode === 'csv' ? row.map(csv).join(',') : row.join('|')) + '\n');
    return;
  }
  const lines = rows.map(row => row.map(s => s.replaceAll('\n', '\\n').replaceAll('\r', '\\r')));
  const widths = names.map(() => 0);
  for (const row of lines) row.forEach((s, i) => { widths[i] = Math.max(widths[i], s.length); });
  const border = '+' + widths.map(w => '-'.repeat(w + 2)).join('+') + '+\n';
  stdout.write(border);
  for (const [i, row] of lines.entries()) {
    stdout.write('| ' + row.map((s, j) => s.padEnd(widths[j])).join(' | ') + ' |\n');
    if (i === 0 && output.header) stdout.write(border);
  }
  if (result.rowCount) stdout.write(border);
  stdout.write(`${result.rowCount} row${result.rowCount === 1 ? '' : 's'}\n`);
}

async function script(db: DuckDB, text: string, output: Output) {
  for (const sql of splitSQL(text)) {
    const result = await db.query(sql);
    const words = tokens(sql).filter(t => t.depth === 0).map(t => t.upper);
    const silent = ['CREATE', 'DROP', 'UPDATE', 'DELETE', 'INSERT', 'COPY', 'TRUNCATE',
      'BEGIN', 'START', 'COMMIT', 'END', 'ROLLBACK', 'SET'];
    if (!silent.includes(words[0]) || words.includes('RETURNING')) print(result, output);
  }
}

async function shell(db: DuckDB, output: Output, interactive: boolean) {
  const rl = createInterface({ input: stdin, output: stdout, terminal: interactive, crlfDelay: Infinity });
  let pending = '';
  const prompt = () => {
    if (!interactive) return;
    rl.setPrompt(pending ? '   ...> ' : 'duckdb> ');
    rl.prompt();
  };
  if (interactive) {
    stdout.write('DuckDB TypeScript    .help for commands\n');
    rl.on('SIGINT', () => { pending = ''; db.interrupt(); stdout.write('\n'); prompt(); });
  }
  prompt();
  try {
    for await (const line of rl) {
      try {
        const text = line.trim();
        if (!pending && text.startsWith('.')) {
          const [cmd, ...args] = text.split(/\s+/);
          if (cmd === '.quit' || cmd === '.exit') break;
          if (cmd === '.help') stdout.write(commands + '\n');
          else if (cmd === '.tables') await script(db, 'SHOW TABLES', output);
          else if (cmd === '.schema' && args.length) await script(db, 'DESCRIBE ' + args.join(' '), output);
          else if (cmd === '.mode' && modes.includes(args[0])) output.mode = args[0];
          else if (cmd === '.headers' && ['on', 'off'].includes(args[0])) output.header = args[0] === 'on';
          else throw new Error('Expected ' + commands);
        } else {
          pending += line + '\n';
          let end = 0;
          try {
            const list = tokens(pending);
            end = list.findLast(t => t.text === ';')?.end ?? 0;
            if (!list.length) pending = '';
          } catch (error) {
            if (!(error instanceof DuckDBError && error.message.startsWith('Unterminated'))) throw error;
          }
          if (end) {
            const complete = pending.slice(0, end);
            pending = pending.slice(end).trim() ? pending.slice(end) : '';
            await script(db, complete, output);
          }
        }
      } catch (error) {
        if (!interactive) throw error;
        console.error((error as Error).message);
        pending = '';
      }
      prompt();
    }
    if (pending) await script(db, pending, output);
  } finally { rl.close(); }
}

async function main(args: string[]) {
  let path: string | undefined, readOnly = false;
  const output = { mode: 'table', header: true };
  const actions: { file: boolean; text: string }[] = [];
  for (let i = 0; i < args.length; i++) {
    const arg = args[i], mode = arg.replace(/^--?/, '');
    if (arg === '-h' || arg === '--help') { console.log(help); return; }
    if (arg === '-v' || arg === '--version') {
      const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8'));
      console.log(pkg.name, pkg.version);
      return;
    }
    if (arg.startsWith('-') && modes.includes(mode)) output.mode = mode;
    else if (['-header','--header','-noheader','--no-header'].includes(arg)) output.header = mode === 'header';
    else if (arg === '-readonly' || arg === '--readonly') readOnly = true;
    else if (['-c', '--command', '-f', '--file'].includes(arg)) {
      if (++i === args.length) throw new Error('Expected a value after ' + arg);
      actions.push({ file: arg === '-f' || arg === '--file', text: args[i] });
    } else if (!path && !arg.startsWith('-')) {
      path = arg;
    } else {
      throw new Error(`Unknown argument ${arg}. Run ${cliName} --help for usage.`);
    }
  }
  await using db = await DuckDB.open(path, { readOnly, dates: 'string' });
  if (!actions.length) return await shell(db, output, !!stdin.isTTY);
  for (const { file, text } of actions) {
    if (file && text === '-') await shell(db, output, false);
    else await script(db, file ? await readFile(text, 'utf8') : text, output);
  }
}

main(process.argv.slice(2)).catch((error: Error) => {
  console.error(`${error instanceof DuckDBError ? error.code : 'Error'}: ${error.message}`);
  process.exitCode = 1;
});
