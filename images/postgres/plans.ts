// Keeps statements parsed and planned between transactions.
//
// Clients behind a pooler can only use the unnamed statement, so Postgres
// would parse and plan the same few texts for every payment, which takes longer
// than running them. Here the first Parse of a text gets a name that only the
// pooler knows, and the next ones, from any client, reuse it. The client sees
// the answers it would get without this.
//
// Postgres itself plans again when a table, its statistics or the search path
// change. These things it does not notice, or answers with an error:
//
//   - other result columns after a change of the schema, or a temporary table
//     that hides another one. A transaction with any statement that is not
//     known to be harmless uses no kept statement, and at its end all are gone;
//   - settings that change how a text is read, such as DateStyle. The settings
//     a client connects with are part of the key, and after a SET the rest of
//     the transaction uses no kept statement;
//   - literals such as 'today' and 'now', which become a date when the text is
//     parsed. A text with one of these words is not kept;
//   - a change of the schema hidden inside a function that is called by a
//     SELECT. The next use of a kept statement may then fail once, with 0A000
//     "cached plan must not change result type". After that all are gone. The
//     same goes for a function that drops all prepared statements, with 26000.

import * as pg from './protocol.ts';
import { inspect } from './sql.ts';

/** Each one takes about 20 KB in Postgres. The services of the cluster use fewer than 50. */
const KEPT = 150;
/** Longer messages are generated texts, which seldom repeat, and memory that Postgres got once never comes back. */
const MAX_BYTES = 16 << 10;
/** Only a letter next to one of these makes it another word: 'today12:00' is a date. The function now() has its value when the statement runs, 'now()' has not. */
const DATED = /(?<![a-z])(today|tomorrow|yesterday|now(?!\s*\())(?![a-z])|'[\s{["]*now/i;
/** What Postgres says when a function did something to the kept statements. */
const STALE = /^(cached plan must not change result type|prepared statement "kept \d+" does not exist)$/;

type Expected = { reply: '1'; id: string } | { reply: '3'; meaning: 'reused' | 'evicted' | 'closed' };

export class Plans {
  readonly stats = { kept: 0, reused: 0, forgotten: 0 };
  /** Names by settings and Parse message, the least recently used first. */
  readonly #names = new Map<string, string>();
  #lastName = 0;
  /** Names to close with the next batch. */
  #evicted: string[] = [];
  // About the current transaction:
  /** What the unnamed statement of the client is called here. Null when it really is unnamed. */
  #unnamed: string | null = null;
  #bypass = false;
  #forget = false;

  /** Rewrites a batch. `restore` turns the answer into what the client expects, and must run for each batch. */
  rewrite(batch: Iterable<pg.Message>, settings: string): { input: Uint8Array; restore: (out: Uint8Array) => Uint8Array } {
    const messages = [...batch];
    for (const m of messages) {
      if (m.type !== 'P' && m.type !== 'Q') continue;
      const { changes } = inspect(m.strings(2)[m.type === 'P' ? 1 : 0] ?? '');
      if (changes) this.#bypass = true;
      if (changes === 'schema') this.#clear();
    }
    const expected: Expected[] = this.#evicted.map(() => ({ reply: '3', meaning: 'evicted' }));
    const parts = this.#evicted.map((name) => pg.closeStatement(name));
    for (const m of messages) {
      if (m.type === 'P') {
        parts.push(this.#parse(m, settings, expected));
        continue;
      }
      if (m.type === 'Q') this.#unnamed = null; // Postgres drops the unnamed statement too.
      if (m.type === 'C') {
        expected.push({ reply: '3', meaning: 'closed' });
        if (m.bytes.length === 7 && m.body[0] === STATEMENT) this.#unnamed = null;
      }
      parts.push(this.#unnamed === null ? m.bytes : useName(m, this.#unnamed));
    }
    return { input: pg.concat(parts), restore: (out) => this.#restore(out, expected) };
  }

  /** The transaction is over. True when nothing of the session may be kept. */
  end(): boolean {
    const forget = this.#forget;
    this.#unnamed = null;
    this.#bypass = this.#forget = false;
    if (forget) this.forget();
    return forget;
  }

  /** The session has no prepared statements anymore. */
  forget(): void {
    this.#names.clear();
    this.#evicted = [];
    this.stats.kept = 0;
    this.stats.forgotten++;
  }

  #clear(): void {
    this.#names.clear();
    this.#forget = true;
  }

  #parse(m: pg.Message, settings: string, expected: Expected[]): Uint8Array {
    const id = this.#bypass || m.body[0] !== 0 || m.bytes.length > MAX_BYTES ? null : `${settings}\0${pg.latin1(m.body)}`;
    const known = id === null ? undefined : this.#names.get(id);
    if (id === null || (!known && DATED.test(id))) {
      this.#unnamed = null;
      expected.push({ reply: '1', id: '' });
      return m.bytes;
    }
    this.#unnamed = known ?? `kept ${++this.#lastName}`;
    // Last in the map: the most recently used.
    this.#names.delete(id);
    this.#names.set(id, this.#unnamed);
    if (known) {
      this.stats.reused++;
      // Closing what does not exist does nothing, and its answer has the place of the one for Parse.
      expected.push({ reply: '3', meaning: 'reused' });
      return CLOSE_NOTHING;
    }
    const [oldest] = this.#names;
    if (oldest && this.#names.size > KEPT) {
      this.#names.delete(oldest[0]);
      this.#evicted.push(oldest[1]);
    }
    expected.push({ reply: '1', id });
    return pg.message('P', this.#unnamed, m.body.subarray(1));
  }

  /** Works in place: an answer may be large. */
  #restore(out: Uint8Array, expected: Expected[]): Uint8Array {
    let next = 0;
    let evicted = 0;
    let start = 0;
    for (const m of pg.messages(out)) {
      const wanted = m.type === '1' || m.type === '3' ? expected[next++] : undefined;
      if (wanted?.reply === '3' && wanted.meaning === 'evicted') {
        // These are always the first ones.
        evicted++;
        start += m.bytes.length;
      }
      if (wanted?.reply === '3' && wanted.meaning === 'reused') m.bytes[0] = PARSE_COMPLETE;
      // Postgres reports the settings that change how it reads or writes values.
      if (m.type === 'S' && m.strings(1)[0] !== 'application_name') this.#bypass = true;
      if (m.type === 'E' && STALE.test(m.fields()['M'] ?? '')) this.#clear();
    }
    this.#evicted.splice(0, evicted);
    // After an error Postgres ignores the rest of the batch.
    for (const e of expected.slice(next)) if (e.reply === '1') this.#names.delete(e.id);
    this.stats.kept = this.#names.size;
    return out.subarray(start);
  }
}

const STATEMENT = 'S'.charCodeAt(0);
const CLOSE_NOTHING = pg.closeStatement('');
/** Its type. The rest is the same as in CloseComplete. */
const PARSE_COMPLETE = '1'.charCodeAt(0);

/** Bind and Describe of the unnamed statement, with a name instead. */
function useName(m: pg.Message, name: string): Uint8Array {
  const { body } = m;
  if (m.type === 'B') {
    const at = body.indexOf(0) + 1;
    if (body[at] === 0) return pg.message('B', body.subarray(0, at), name, body.subarray(at + 1));
  }
  if (m.type === 'D' && body[0] === STATEMENT && body[1] === 0) return pg.message('D', body.subarray(0, 1), name);
  return m.bytes;
}
