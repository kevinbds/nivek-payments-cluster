// What the pooler must know about a statement: whether it can keep its promise
// here, and whether statements that were planned before it are still good.

import type { PgError } from './protocol.ts';

export interface Verdict {
  /** Never possible here. */
  refused?: PgError;
  /** The last statement only changes the session, which is reset right after it. Harmless inside a transaction. */
  futile?: PgError;
  /** What may be different for the statements after it. Whatever is not known counts as `schema`. */
  changes?: 'settings' | 'schema';
}

const unsupported = (message: string, hint: string): PgError => ({ code: '0A000', message, hint });

const REFUSED: [RegExp, PgError][] = [
  [/^listen\b/i, unsupported('LISTEN is not available behind a pooler in transaction mode', 'The session changes hands after each transaction, so a notification has no client to go to. Use the queue.')],
  [/^prepare\b(?!\s+transaction\b)/i, unsupported('PREPARE is not available behind a pooler in transaction mode', 'Send the statement with parameters and without a name.')],
  // Postgres would read the rows in the middle of the statement, and PGlite cannot wait for the network there.
  [/^copy\b.*\bfrom\s+stdin\b/is, unsupported('COPY FROM STDIN is not available in this server', 'Insert from arrays: insert into t select * from unnest($1::int[], $2::text[]).')],
];

const FUTILE: [RegExp, PgError][] = [
  [/^set\b(?!\s+(local|transaction|constraints)\b)/i, unsupported('SET outside a transaction has no effect behind a pooler in transaction mode', 'Use SET LOCAL in a transaction, or a parameter in the connection string.')],
  [/^create\s+((local|global)\s+)?temp(orary)?\b/i, unsupported('a temporary object outside a transaction would disappear right away', 'Create it in the transaction that uses it.')],
  [/^declare\b.*\bwith\s+hold\b/is, unsupported('a cursor WITH HOLD would disappear right away', 'Read the cursor in the transaction that declares it.')],
  [/\bpg_(try_)?advisory_lock(_shared)?\s*\(/i, unsupported('a session advisory lock outside a transaction protects nothing behind a pooler', 'Use pg_advisory_xact_lock in a transaction.')],
];

const HARMLESS = /^(select|insert|update|delete|merge|with|values|table|begin|start|commit|end|rollback|abort|savepoint|release|declare|fetch|move|close|explain|show|lock|notify|analyze|vacuum|checkpoint|copy)\b/i;
/** A name with a dot belongs to the application: Postgres gives it no meaning. */
const HARMLESS_SET = /^set\s+((local|session)\s+)?(\w+\.[\w.]+|application_name|synchronous_commit|\w+_timeout|transaction|constraints)\b/i;
const SETTING = /^(set|reset)\b/i;
/** SELECT INTO and EXPLAIN ANALYZE CREATE TABLE AS make a table too. */
const HIDDEN_TABLE = /(?<!\b(insert|merge)\s+)\binto\b|^explain\b.*\b(create|refresh|execute)\b/is;

/** Long texts repeat, short ones cost nothing to read again. */
const cache = new Map<string, Verdict>();
const CACHED = 500;

export function inspect(sql: string): Verdict {
  let verdict = cache.get(sql);
  if (!verdict) {
    const all = statements(sql);
    verdict = { ...judge(all), ...effect(sql, all) };
    if (cache.size >= CACHED) cache.clear();
    if (sql.length > 100 && sql.length < 8192) cache.set(sql, verdict);
  }
  return verdict;
}

function effect(sql: string, all: string[]): Pick<Verdict, 'changes'> {
  if (all.some((s) => !SETTING.test(s) && (!HARMLESS.test(s) || HIDDEN_TABLE.test(s)))) return { changes: 'schema' };
  if (all.some((s) => SETTING.test(s) && !HARMLESS_SET.test(s))) return { changes: 'settings' };
  for (const [, name] of sql.matchAll(/\bset_config\s*\(\s*('\w+\.[\w.]+'\s*,)?/gi)) if (!name) return { changes: 'settings' };
  return {};
}

function judge(all: string[]): Verdict {
  let open = false;
  for (const s of all) {
    const refused = REFUSED.find(([pattern]) => pattern.test(s))?.[1];
    if (refused) return { refused };
    if (/^(begin|start)\b/i.test(s)) open = true;
    if (/^(commit|end|rollback|abort)\b/i.test(s)) open = false;
  }
  const futile = open ? undefined : FUTILE.find(([pattern]) => pattern.test(all.at(-1) ?? ''))?.[1];
  return futile ? { futile } : {};
}

/** Splits a query string, with comments removed and the contents of literals and quoted names blanked. */
export function statements(sql: string): string[] {
  // A doubled quote reads as two literals side by side, which is the same once they are blank.
  const token = /'[^']*'|"[^"]*"|--[^\n\r]*|\/\*|(?<![\w$\u0080-\uffff])(?:e'|\$(?:[a-z_\u0080-\uffff][\w\u0080-\uffff]*)?\$)|;/gi;
  const out: string[] = [];
  let current = '';
  let at = 0;
  for (let m = token.exec(sql); m; m = token.exec(sql)) {
    current += sql.slice(at, m.index);
    const text = m[0];
    if (text === ';') {
      out.push(current);
      current = '';
    } else if (text === '/*') {
      token.lastIndex = endOfComment(sql, m.index);
      current += ' ';
    } else if (text.startsWith('$')) {
      const end = sql.indexOf(text, token.lastIndex);
      token.lastIndex = end < 0 ? sql.length : end + text.length;
      current += "''";
    } else if (text.startsWith('--')) {
      current += ' ';
    } else if (/^e/i.test(text)) {
      token.lastIndex = endOfEscapes(sql, token.lastIndex);
      current += "''";
    } else {
      current += text.endsWith('"') ? '""' : "''";
    }
    at = token.lastIndex;
  }
  out.push(current + sql.slice(at));
  return out.map((s) => s.trim()).filter(Boolean);
}

/** The end of E'...', which may have an escaped quote, or go on in a later line like any literal, even after a comment. */
function endOfEscapes(sql: string, start: number): number {
  const edge = /\\.|''|'[ \t\v\f]*(?:--[^\n\r]*)?[\n\r](?:\s*--[^\n\r]*[\n\r])*\s*'|'/gs;
  edge.lastIndex = start;
  for (let m = edge.exec(sql); m; m = edge.exec(sql)) if (m[0] === "'") return edge.lastIndex;
  return sql.length;
}

/** Comments nest in Postgres. */
function endOfComment(sql: string, start: number): number {
  const edge = /\/\*|\*\//g;
  edge.lastIndex = start;
  let depth = 0;
  for (let m = edge.exec(sql); m; m = edge.exec(sql)) {
    depth += m[0] === '/*' ? 1 : -1;
    if (depth === 0) return edge.lastIndex;
  }
  return sql.length;
}
