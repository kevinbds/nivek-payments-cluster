// Many connections, one Postgres session: a pooler in transaction mode.
//
// A client gets the session with its first message and keeps it until
// Postgres reports that no transaction is open. Then the session is reset, so
// nothing leaks: settings, temporary tables, advisory locks, sequence values.
// Clients that wait are served in order of arrival, one transaction each.
//
// The time a client holds the session is what limits the whole server, so:
//
//   - a plain BEGIN is answered at once and reaches Postgres together with the
//     first statement. The session is not held for a round trip in which
//     nothing happens. Only now() can tell the difference: it is a bit later;
//   - statements stay planned between transactions, see plans.ts.
//
// Transactions therefore run one at a time. They never wait for a lock, never
// deadlock and are serializable whatever isolation level they ask for. An
// anomaly is still possible between two transactions, which is where most real
// bugs are: read in one, write in another.
//
// Commits share flushes. When a transaction commits and somebody else is
// waiting, the next one runs before the disk is flushed, and no answer leaves
// until everything it may contain is on the device.

import { Stream } from '../../runtime/src/stream.ts';
import type { PodConn } from '../../runtime/src/types.ts';
import { EngineCrash } from './engine.ts';
import { Plans } from './plans.ts';
import * as pg from './protocol.ts';
import { inspect } from './sql.ts';

/** What the pooler needs from Postgres. */
export interface Session {
  readonly parameters: Uint8Array[];
  run(input: Uint8Array): Promise<Uint8Array>;
}

/** What the pooler needs from the disk. */
export interface Flushable {
  deferred: boolean;
  readonly owesFlush: boolean;
  settle(): void;
}

export interface PoolerOptions {
  /** Open connections. */
  maxClients: number;
  /** Clients in the queue for the session. */
  maxWaiting: number;
  /** How long a transaction may do nothing. */
  idleInTransactionMs: number;
  /** How long a transaction may last. Checked between statements. */
  transactionMs: number;
  maxMessageBytes: number;
}

export const DEFAULTS: PoolerOptions = {
  maxClients: 200,
  maxWaiting: 100,
  idleInTransactionMs: 5_000,
  transactionMs: 30_000,
  maxMessageBytes: 32 << 20,
};

const STARTUP_MS = 10_000;
/** A timer with a longer delay fires at once. */
const MAX_DELAY = 2 ** 31 - 1;
/** Transactions that may share one flush. */
const MAX_GROUP = 32;

interface Work {
  /** Null for the maintenance of the server. */
  client: Client | null;
  run: () => Promise<Uint8Array>;
  answer: (out: Uint8Array) => void;
  /** Ends work that did not run. */
  reject: (reason: unknown) => void;
  /** Tells Postgres about an error that the client already has, so there is nothing to cancel. */
  aborts: boolean;
  since: number;
}

interface Client {
  readonly pid: number;
  readonly secret: number;
  readonly from: string;
  readonly stream: Stream;
  readonly reader: Reader;
  application: string;
  /** Applies the startup parameters, which the reset undoes. */
  settings: string | null;
  /** The startup parameters that may change what a statement means. */
  dialect: string;
  /** A BEGIN that was answered and that Postgres did not see yet. */
  begin: Uint8Array | null;
  /** Values this client was told. */
  readonly parameters: Map<string, string>;
  /** Parameters that changed during the current transaction. */
  readonly changed: Set<string>;
  /** After an error in the extended protocol: ignore everything until Sync. */
  skipping: boolean;
  gone: boolean;
}

class Refusal extends Error {
  readonly error: pg.PgError;

  constructor(error: pg.PgError) {
    super(error.message);
    this.error = error;
  }
}

export class Pooler {
  /** Rejects when Postgres dies. */
  readonly crashed: Promise<never>;
  readonly #session: Session;
  readonly #disk: Flushable;
  readonly #options: PoolerOptions;
  readonly #clients = new Set<Client>();
  readonly #plans = new Plans();
  readonly #turns = new Turns();
  /** Postgres has the statements of RESET. */
  #resetPrepared = false;
  readonly #queue: Work[] = [];
  /** Work of the client that has the session. */
  #next: Work | null = null;
  #owner: Client | null = null;
  #ownerSince = 0;
  #status: pg.TransactionStatus = 'I';
  #timer: ReturnType<typeof setTimeout> | undefined;
  #held: (() => void)[] = [];
  #pumping = false;
  /** What clients hear after the end of the pooler. */
  #ended: pg.PgError | null = null;
  #lastPid = 0;
  #crash: (err: Error) => void = () => {};
  readonly #count = { connections: 0, transactions: 0, rollbacksForced: 0, refused: 0, cancelled: 0, waitMs: 0, busyMs: 0, longestWaitMs: 0 };

  constructor(session: Session, disk: Flushable, options: Partial<PoolerOptions> = {}) {
    this.#session = session;
    this.#disk = disk;
    this.#options = { ...DEFAULTS, ...options };
    this.crashed = new Promise((_, reject) => (this.#crash = reject));
    disk.deferred = true;
  }

  /** Serves a connection until it ends. */
  async accept(conn: PodConn, from: string): Promise<void> {
    const stream = new Stream(conn);
    if (this.#ended) return stream.close();
    const client: Client = {
      pid: ++this.#lastPid,
      secret: crypto.getRandomValues(new Int32Array(1))[0] ?? 0,
      from,
      stream,
      reader: new Reader(stream, this.#options.maxMessageBytes),
      application: '',
      settings: null,
      dialect: '',
      begin: null,
      parameters: new Map(),
      changed: new Set(),
      skipping: false,
      gone: false,
    };
    stream.onEnd(() => this.#leave(client));
    try {
      if (await this.#welcome(client)) await this.#serve(client);
    } catch (err) {
      // First, because the farewell may wait for a client that does not read.
      this.#leave(client);
      const error = err instanceof Refusal ? err.error : { code: 'XX000', message: `the pooler failed: ${String(err)}` };
      try {
        await stream.write(pg.errorResponse({ ...error, severity: 'FATAL' }));
        if (!(err instanceof Refusal)) console.error('pooler:', err);
      } catch {
        // The connection is broken, which is also why we are here: there is nobody to tell.
      }
    } finally {
      this.#leave(client);
      stream.close();
    }
  }

  /** Runs `job` between transactions, in line with everybody else. */
  async exclusive(job: () => Promise<void>): Promise<void> {
    if (this.#ended) throw new Refusal(this.#ended);
    await new Promise<void>((resolve, reject) => {
      const run = async (): Promise<Uint8Array> => {
        await job().catch((err: unknown) => {
          reject(err);
          if (err instanceof EngineCrash) throw err;
        });
        return NOTHING;
      };
      this.#queue.push({ client: null, run, answer: () => resolve(), reject, aborts: false, since: performance.now() });
      void this.#pump();
    });
  }

  /** Lets who is already in line finish, then disconnects everybody. Nothing uses Postgres after it. */
  async close(): Promise<void> {
    if (this.#ended) return;
    await this.exclusive(async () => {
      await this.#session.run(DISCARD_ALL);
      this.#acknowledge();
      this.#disk.deferred = false;
      // A turn, so that the last answers leave before the farewell.
      await this.#turns.next();
      this.#end({ code: '57P01', message: 'terminating connection due to administrator command' });
    });
    this.#turns.close();
  }

  metrics(): Record<string, unknown> {
    const owner = this.#owner;
    return {
      clients: this.#clients.size,
      waiting: this.#queue.length,
      active: owner && { pid: owner.pid, pod: owner.from, application: owner.application, status: this.#status, ms: Math.round(performance.now() - this.#ownerSince) },
      ...this.#count,
      plans: this.#plans.stats,
      limits: this.#options,
    };
  }

  // Connection

  /** The startup phase. False when the connection was only a cancel request. */
  async #welcome(client: Client): Promise<boolean> {
    const late = setTimeout(() => client.stream.close(), STARTUP_MS);
    try {
      for (;;) {
        const packet = await client.reader.startup();
        if (!packet) return false;
        const { code, body } = packet;
        if (code === pg.SSL_REQUEST || code === pg.GSS_REQUEST) {
          await client.stream.write(Uint8Array.of('N'.charCodeAt(0)));
        } else if (code === pg.CANCEL_REQUEST) {
          const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
          if (body.length >= 8) this.#cancel(view.getInt32(0), view.getInt32(4));
          return false;
        } else if (code >> 16 === 3) {
          // From here on it waits like any other client.
          clearTimeout(late);
          await this.#login(client, code & 0xffff, body);
          return true;
        } else {
          throw new Refusal({ code: '0A000', message: `unsupported frontend protocol ${code >> 16}.${code & 0xffff}: server supports 3.0` });
        }
      }
    } finally {
      clearTimeout(late);
    }
  }

  async #login(client: Client, minor: number, body: Uint8Array): Promise<void> {
    if (this.#ended) throw new Refusal(this.#ended);
    if (client.gone) return;
    if (this.#clients.size >= this.#options.maxClients) throw new Refusal({ code: '53300', message: 'sorry, too many clients already' });
    // Now, and not after the wait for the session: it may leave in the meantime, and others count too.
    this.#clients.add(client);
    const words = pg.cstrings(body, Infinity);
    const given = new Map<string, string>();
    for (let i = 0; i + 1 < words.length && words[i]; i += 2) given.set(words[i] ?? '', words[i + 1] ?? '');

    const user = given.get('user');
    const database = given.get('database') ?? user;
    if (!user) throw new Refusal({ code: '28000', message: 'no PostgreSQL user name specified in startup packet' });
    if (user !== 'postgres') throw new Refusal({ code: '28000', message: `role "${user}" does not exist` });
    if (database !== 'postgres') throw new Refusal({ code: '3D000', message: `database "${database}" does not exist` });

    const extensions = [...given.keys()].filter((k) => k.startsWith('_pq_.'));
    const settings = new Map(options(given.get('options') ?? ''));
    for (const [k, v] of given) if (!['user', 'database', 'options', ...extensions].includes(k)) settings.set(k, v);
    client.application = settings.get('application_name') ?? '';

    const told = [...this.#session.parameters];
    if (settings.size) {
      const sql = `select ${Array.from(settings, ([k, v]) => `set_config(${literal(k)}, ${literal(v)}, false)`).join(', ')}`;
      // Running them now proves that they are valid, and shows the values as Postgres writes them.
      for (const m of pg.messages(await this.#submit(client, [...pg.messages(pg.query(sql))]))) {
        if (m.type === 'S') told.push(m.bytes);
        if (m.type === 'E') throw new Refusal({ code: m.fields()['C'] ?? 'XX000', message: m.fields()['M'] ?? 'invalid startup parameter' });
      }
      if (client.gone) return;
      const others = [...settings].filter(([k]) => k !== 'application_name');
      const set = others.map(([k, v]) => `set_config(${literal(k)}, ${literal(v)}, false)`).join(', ');
      // SET costs a quarter of a SELECT, but it reads a list as one name.
      client.settings = [client.application && `set application_name = ${literal(client.application)}`, set && `select ${set}`].filter(Boolean).join('; ');
      client.dialect = set;
    }
    for (const bytes of told) for (const m of pg.messages(bytes)) client.parameters.set(...pair(m));
    client.parameters.set('session_authorization', user);

    this.#count.connections++;
    const negotiation = minor > 0 || extensions.length ? [pg.negotiateProtocolVersion(extensions)] : [];
    const parameters = Array.from(client.parameters, ([k, v]) => pg.parameterStatus(k, v));
    await client.stream.write(pg.concat([...negotiation, pg.authenticationOk, ...parameters, pg.backendKeyData(client.pid, client.secret), pg.readyForQuery('I')]));
  }

  async #serve(client: Client): Promise<void> {
    let batch: pg.Message[] = [];
    let size = 0;
    for (;;) {
      const m = await client.reader.message();
      // What a client sent before it left may be the rest of a transaction that was rolled back.
      if (!m || m.type === 'X' || client.gone) return;
      // The rows of a COPY that was refused may still be on their way.
      if ('dcf'.includes(m.type)) continue;
      if (client.skipping && m.type !== 'S') continue;
      if (!'QPBDEHSCF'.includes(m.type)) throw new Refusal({ code: '08P01', message: `invalid frontend message type ${m.type.charCodeAt(0)}` });
      batch.push(m);
      size += m.bytes.length;
      if (size > this.#options.maxMessageBytes) throw new Refusal({ code: '54000', message: `a batch may have ${this.#options.maxMessageBytes} bytes at most` });
      // Query, Sync, Flush and FunctionCall are the ones that ask for an answer.
      if (!'QSHF'.includes(m.type)) continue;
      const out = await this.#answer(client, batch, m.type);
      batch = [];
      size = 0;
      if (client.gone) return;
      await client.stream.write(out);
    }
  }

  async #answer(client: Client, batch: pg.Message[], last: string): Promise<Uint8Array> {
    if (client.skipping) {
      client.skipping = false;
      return this.#afterError(client);
    }
    try {
      this.#examine(client, batch);
      const [only] = batch;
      if (only?.type === 'Q' && batch.length === 1 && this.#owner !== client && !client.begin) {
        const begun = begins(only.strings(1)[0] ?? '');
        if (begun) {
          client.begin = only.bytes;
          return begun;
        }
      }
      return await this.#submit(client, batch);
    } catch (err) {
      if (!(err instanceof Refusal)) throw err;
      // With FULL the client believes it is in a transaction, and there is no session to say that it failed.
      if (err.error.severity === 'FATAL' || (err.error === FULL && client.begin)) throw err;
      if (err.error !== CANCELED) this.#count.refused++;
      const error = pg.errorResponse(err.error);
      if (last === 'H') {
        client.skipping = true;
        return error;
      }
      return pg.concat([error, await this.#afterError(client)]);
    }
  }

  /** Refuses what only pretends to work behind a pooler, before any of it runs. */
  #examine(client: Client, batch: pg.Message[]): void {
    const inTransaction = this.#owner === client || client.begin !== null;
    const lastParse = batch.findLast((m) => m.type === 'P');
    for (const m of batch) {
      if (m.type !== 'Q' && m.type !== 'P') continue;
      const [first = '', second = ''] = m.strings(2);
      if (m.type === 'P' && first) {
        throw new Refusal({ code: '0A000', message: 'named prepared statements are not available behind a pooler in transaction mode', hint: 'Use the unnamed statement (pgx: QueryExecModeExec).' });
      }
      const verdict = inspect(m.type === 'P' ? second : first);
      if (verdict.refused) throw new Refusal(verdict.refused);
      if (verdict.futile && !inTransaction && (m.type === 'Q' || m === lastParse)) throw new Refusal(verdict.futile);
    }
  }

  /** ReadyForQuery after an error that Postgres did not see. An open transaction fails, as with any other error. */
  async #afterError(client: Client): Promise<Uint8Array> {
    if (this.#owner !== client && !client.begin) return pg.readyForQuery('I');
    const out = await this.#submit(client, ABORT);
    return out.slice(-READY);
  }

  #leave(client: Client): void {
    if (client.gone) return;
    client.gone = true;
    this.#clients.delete(client);
    const waiting = this.#queue.findIndex((w) => w.client === client);
    if (waiting >= 0) this.#queue.splice(waiting, 1)[0]?.answer(NOTHING);
    if (this.#owner !== client) return;
    this.#next?.answer(NOTHING);
    this.#next = null;
    void this.#pump();
  }

  #cancel(pid: number, secret: number): void {
    // What is running cannot be interrupted, but what waits can.
    const waiting = this.#queue.findIndex((w) => w.client?.pid === pid && w.client.secret === secret && !w.aborts);
    if (waiting < 0) return;
    this.#count.cancelled++;
    this.#queue.splice(waiting, 1)[0]?.reject(new Refusal(CANCELED));
  }

  // Session

  /** A client has one piece of work at a time, so the queue is fair. */
  #submit(client: Client, batch: pg.Message[]): Promise<Uint8Array> {
    if (this.#ended) return Promise.reject(new Refusal(this.#ended));
    // Its transaction is about to be rolled back, and this would fall into the one of the next client.
    if (client.gone) return Promise.resolve(NOTHING);
    return new Promise((resolve, reject) => {
      const run = (): Promise<Uint8Array> =>
        this.#run(client, batch).catch((err: unknown) => {
          if (!(err instanceof Refusal)) throw err;
          reject(err);
          return NOTHING;
        });
      const work: Work = { client, run, answer: resolve, reject, aborts: batch === ABORT, since: performance.now() };
      if (this.#owner === client) {
        clearTimeout(this.#timer);
        // The timer alone never fires for a client that sends its statements ahead.
        if (performance.now() - this.#ownerSince >= this.#options.transactionMs) {
          reject(new Refusal(TOO_LONG));
          return;
        }
        this.#next = work;
      } else if (this.#queue.length >= this.#options.maxWaiting) {
        reject(new Refusal(FULL));
        return;
      } else {
        this.#queue.push(work);
      }
      void this.#pump();
    });
  }

  async #pump(): Promise<void> {
    if (this.#pumping) return;
    this.#pumping = true;
    try {
      while (!this.#ended || this.#held.length > 0) {
        if (this.#owner?.gone) await this.#rollback(this.#owner);
        const work = this.#take();
        if (!work && this.#held.length === 0) return;
        if (work) {
          const start = performance.now();
          const out = await work.run();
          this.#count.busyMs += performance.now() - start;
          this.#held.push(() => work.answer(out));
          // Lets messages in, and with them the transactions that can share this flush.
          if (this.#disk.owesFlush && this.#held.length < MAX_GROUP) {
            await this.#turns.next();
            continue;
          }
        }
        this.#acknowledge();
        await this.#turns.next();
      }
    } catch (err) {
      this.#die(err);
    } finally {
      this.#pumping = false;
    }
  }

  /** Sends the answers that wait for the disk. */
  #acknowledge(): void {
    this.#disk.settle();
    for (const answer of this.#held.splice(0)) answer();
  }

  #take(): Work | null {
    if (this.#owner) {
      const work = this.#next;
      this.#next = null;
      return work;
    }
    const work = this.#queue.shift() ?? null;
    if (work?.client) {
      const waited = performance.now() - work.since;
      this.#count.waitMs += waited;
      this.#count.longestWaitMs = Math.max(this.#count.longestWaitMs, waited);
    }
    return work;
  }

  async #run(client: Client, batch: pg.Message[]): Promise<Uint8Array> {
    if (this.#owner !== client) {
      this.#owner = client;
      this.#ownerSince = performance.now();
      const error = client.settings && errorIn(await this.#session.run(pg.query(client.settings)));
      if (error) {
        // They were valid at the login. Without them a statement may do something else, or have more rights.
        await this.#release(client);
        throw new Refusal({ ...error, severity: 'FATAL' });
      }
    }
    if (client.begin) {
      const { begin } = client;
      client.begin = null;
      const error = errorIn(await this.#session.run(begin));
      if (error) {
        // The client believes it is in a transaction, so there has to be one, which then fails.
        await this.#session.run(NEW_BEGIN);
        if (batch !== ABORT) {
          this.#watch(client);
          throw new Refusal(error);
        }
      }
    }
    const { input, restore } = this.#plans.rewrite(batch, client.dialect);
    const out = restore(await this.#session.run(input));
    let status: pg.TransactionStatus | null = null;
    let failed = false;
    for (const m of pg.messages(out)) {
      if (m.type === 'E') failed = true;
      if (m.type === 'Z') status = String.fromCharCode(m.bytes[5] ?? 0) as pg.TransactionStatus;
      // None are known during the login, which sets them.
      if (m.type === 'S' && client.parameters.size > 0) client.changed.add(pair(m)[0]);
    }
    // Postgres ignores the rest until Sync too, even a Query, and does not answer it.
    if (status === null && failed) client.skipping = true;
    else if (status === null && batch.at(-1)?.type !== 'H') throw new EngineCrash('no answer to a query');
    this.#status = status ?? 'T';
    if (status !== 'I') {
      this.#watch(client);
      return out;
    }
    this.#count.transactions++;
    const restored = await this.#release(client);
    return restored.length ? pg.concat([out.subarray(0, -READY), restored, out.subarray(-READY)]) : out;
  }

  /** Takes the session back. Returns what the client must hear about it. */
  async #release(client: Client): Promise<Uint8Array> {
    clearTimeout(this.#timer);
    this.#owner = null;
    this.#status = 'I';
    await this.#reset();
    // A setting changed in the transaction is back to what the client asked for at the start.
    const restored = Array.from(client.changed, (name) => pg.parameterStatus(name, client.parameters.get(name) ?? ''));
    client.changed.clear();
    return pg.concat(restored);
  }

  async #reset(): Promise<void> {
    if (!this.#plans.end()) {
      const out = await this.#session.run(this.#resetPrepared ? RESET : pg.concat([PREPARE_RESET, RESET]));
      this.#resetPrepared = true;
      if (!errorIn(out)) return;
      // A function that the client called dropped these statements, and the kept ones with them.
      this.#plans.forget();
    }
    this.#resetPrepared = false;
    const error = errorIn(await this.#session.run(DISCARD_ALL));
    if (error) throw new EngineCrash(error.message);
  }

  async #rollback(client: Client): Promise<void> {
    this.#count.rollbacksForced++;
    // The failed statement ends a pipeline that has no Sync yet. A plain Sync would commit it.
    await this.#session.run(pg.concat([...ABORT.map((m) => m.bytes), pg.query('rollback')]));
    await this.#release(client);
  }

  #watch(client: Client): void {
    clearTimeout(this.#timer);
    const { idleInTransactionMs, transactionMs } = this.#options;
    const left = this.#ownerSince + transactionMs - performance.now();
    const error = left < idleInTransactionMs ? TOO_LONG : TOO_IDLE;
    this.#timer = setTimeout(() => void this.#evict(client, error), Math.max(0, Math.min(idleInTransactionMs, left, MAX_DELAY)));
  }

  async #evict(client: Client, error: pg.PgError): Promise<void> {
    if (this.#owner !== client || this.#next) return;
    this.#leave(client);
    await client.stream.write(pg.errorResponse(error)).catch(() => {});
    client.stream.close();
  }

  #die(cause: unknown): void {
    if (this.#ended) return;
    // What is held was never acknowledged and must not be: it may not be on the disk.
    this.#held = [];
    this.#end(CRASHED, cause);
    this.#turns.close();
    this.#crash(cause instanceof Error ? cause : new Error(String(cause)));
  }

  /** `cause` is for the work of the server that still waits. */
  #end(reason: pg.PgError, cause: unknown = new Refusal(reason)): void {
    this.#ended = reason;
    clearTimeout(this.#timer);
    for (const client of [...this.#clients]) {
      client.gone = true;
      const bye = client.stream.write(pg.errorResponse({ ...reason, severity: 'FATAL' }));
      void bye.catch(() => {}).finally(() => client.stream.close());
    }
    this.#clients.clear();
    for (const w of this.#queue.splice(0)) {
      if (w.client) w.answer(NOTHING);
      else w.reject(cause);
    }
  }
}

const CRASHED: pg.PgError = { code: '57P02', message: 'terminating connection because the server crashed', hint: 'Connect again in a moment.' };
const FULL: pg.PgError = { code: '53300', message: 'too many clients are waiting for the database session', hint: 'Try again later, with a delay that grows.' };
const CANCELED: pg.PgError = { code: '57014', message: 'canceling statement due to user request' };
const TOO_LONG: pg.PgError = { severity: 'FATAL', code: '25P04', message: 'terminating connection due to transaction timeout' };
const TOO_IDLE: pg.PgError = { severity: 'FATAL', code: '25P03', message: 'terminating connection due to idle-in-transaction timeout' };
/** The answer for a client that does not get one anymore. */
const NOTHING = new Uint8Array(0);
/** The failed one may have left a transaction that is aborted, or none. */
const NEW_BEGIN = pg.query('rollback; begin');
const DISCARD_ALL = pg.query('discard all');
/** The manual defines DISCARD ALL as these and two more, which would throw the kept statements away. */
const RESETS = ['close all', 'set session authorization default', 'reset all', 'unlisten *', 'select pg_advisory_unlock_all()', 'discard temp', 'discard sequences'];
const PREPARE_RESET = pg.concat(RESETS.map((sql, i) => pg.parse(sql, `reset ${i}`)));
/** The unnamed statement of the client goes too. */
const RESET = pg.concat([...RESETS.flatMap((_, i) => [pg.bind(`reset ${i}`), pg.execute]), pg.closeStatement(''), pg.sync]);
/** A statement that always fails, which aborts any transaction, and the end of its pipeline. */
const ABORT = [...pg.messages(pg.concat([pg.parse('aborted by the pooler'), pg.sync]))];
/** Length of ReadyForQuery, which ends every answer. */
const READY = 6;

const LEVEL = '(isolation\\s+level\\s+(serializable|repeatable\\s+read|read\\s+committed|read\\s+uncommitted)|read\\s+(only|write)|(not\\s+)?deferrable)';
/** Only what hardly fails: BEGIN, and after it SET LOCAL for a name that belongs to the application. */
const BEGIN = new RegExp(`^\\s*begin(\\s+${LEVEL}((\\s*,\\s*|\\s+)${LEVEL})*)?\\s*(;\\s*(set\\s+local\\s+(?!plpgsql\\.|pg_)[a-z_]+\\.[a-z_]+\\s*=\\s*'[^'\\\\]*'\\s*(;\\s*)?)?)?$`, 'i');

/** What Postgres will answer to a plain BEGIN, or null for anything else. */
function begins(sql: string): Uint8Array | null {
  const match = BEGIN.exec(sql);
  if (!match) return null;
  const set = /;\s*set\b/i.test(sql) ? [pg.commandComplete('SET')] : [];
  return pg.concat([pg.commandComplete('BEGIN'), ...set, pg.readyForQuery('T')]);
}

/** Waits for a task, not a microtask: lets the messages of other connections arrive. */
class Turns {
  readonly #channel = new MessageChannel();
  readonly #waiting: (() => void)[] = [];

  constructor() {
    this.#channel.port1.onmessage = () => this.#waiting.shift()?.();
  }

  next(): Promise<void> {
    return new Promise((resolve) => {
      this.#waiting.push(resolve);
      this.#channel.port2.postMessage(null);
    });
  }

  /** An open channel keeps a Node process alive. */
  close(): void {
    this.#channel.port1.close();
    for (const resolve of this.#waiting.splice(0)) resolve();
  }
}

/** The first error in an answer. */
function errorIn(out: Uint8Array): pg.PgError | null {
  for (const m of pg.messages(out)) if (m.type === 'E') return { code: m.fields()['C'] ?? 'XX000', message: m.fields()['M'] ?? 'unknown error' };
  return null;
}

function pair(m: pg.Message): [string, string] {
  const [name = '', value = ''] = m.strings(2);
  return [name, value];
}

function literal(text: string): string {
  return `'${text.replaceAll("'", "''")}'`;
}

/** The `options` startup parameter: -c name=value or --name=value, where a backslash protects a space. */
function options(text: string): [string, string][] {
  const words = text.match(/(?:\\.|[^\s\\])+/gs)?.map((w) => w.replace(/\\(.)/gs, '$1')) ?? [];
  const out: [string, string][] = [];
  for (let i = 0; i < words.length; i++) {
    const word = words[i] ?? '';
    const setting = word === '-c' ? (words[++i] ?? '') : word.replace(/^(-c|--)/, '');
    const eq = setting.indexOf('=');
    if (!word.startsWith('-') || eq < 1) throw new Refusal({ code: '42601', message: `invalid command-line argument for server process: ${word}` });
    out.push([setting.slice(0, eq).replaceAll('-', '_'), setting.slice(eq + 1)]);
  }
  return out;
}

/** For a longer Sync, Flush, Execute, Describe or Close Postgres ends its process. */
const MAX_SHORT_MESSAGE = 10_000;

/** Finds messages in a stream whose chunks may split or join them. */
class Reader {
  readonly #stream: Stream;
  readonly #max: number;
  #chunks: Uint8Array[] = [];
  #length = 0;

  constructor(stream: Stream, max: number) {
    this.#stream = stream;
    this.#max = max;
  }

  /** The first packets have no type. Null when the connection ends between messages. */
  async startup(): Promise<{ code: number; body: Uint8Array } | null> {
    if (!(await this.#fill(4))) return null;
    const length = new DataView(this.#peek(4).buffer).getInt32(0);
    if (length < 8 || length > 10_000) throw new Refusal({ code: '08P01', message: 'invalid length of startup packet' });
    if (!(await this.#fill(length))) return null;
    const packet = this.#take(length);
    return { code: new DataView(packet.buffer, packet.byteOffset).getInt32(4), body: packet.subarray(8) };
  }

  async message(): Promise<pg.Message | null> {
    if (!(await this.#fill(5))) return null;
    const head = this.#peek(5);
    const type = String.fromCharCode(head[0] ?? 0);
    const max = 'SHEDC'.includes(type) ? Math.min(this.#max, MAX_SHORT_MESSAGE) : this.#max;
    const length = new DataView(head.buffer).getInt32(1);
    if (length < 4 || length > max) throw new Refusal({ code: '08P01', message: 'invalid message length' });
    if (!(await this.#fill(length + 1))) return null;
    return new pg.Message(type, this.#take(length + 1));
  }

  async #fill(n: number): Promise<boolean> {
    while (this.#length < n) {
      const chunk = await this.#stream.read();
      if (!chunk) return false;
      this.#chunks.push(chunk);
      this.#length += chunk.length;
    }
    return true;
  }

  /** A copy of the next bytes. */
  #peek(n: number): Uint8Array {
    const out = new Uint8Array(n);
    let at = 0;
    for (const c of this.#chunks) {
      if (at === n) break;
      const part = c.subarray(0, n - at);
      out.set(part, at);
      at += part.length;
    }
    return out;
  }

  #take(n: number): Uint8Array {
    const parts: Uint8Array[] = [];
    let missing = n;
    let used = 0;
    for (const c of this.#chunks) {
      if (missing === 0) break;
      const part = c.subarray(0, missing);
      parts.push(part);
      missing -= part.length;
      if (part.length === c.length) used++;
      else this.#chunks[used] = c.subarray(part.length);
    }
    this.#chunks.splice(0, used);
    this.#length -= n;
    return pg.concat(parts);
  }
}
