// Many connections, one Postgres session: a pooler in transaction mode.
//
// A client gets the session with its first message and keeps it until
// Postgres reports that no transaction is open. Then the session is reset with
// DISCARD ALL, so nothing leaks: settings, temporary tables, prepared
// statements, advisory locks. Clients that wait are served in order of
// arrival, one transaction each.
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
/** Transactions that may share one flush. */
const MAX_GROUP = 32;

interface Work {
  /** Null for the maintenance of the server. */
  client: Client | null;
  run: () => Promise<Uint8Array>;
  answer: (out: Uint8Array) => void;
  since: number;
}

interface Client {
  readonly pid: number;
  readonly secret: number;
  readonly from: string;
  readonly stream: Stream;
  readonly reader: Reader;
  application: string;
  /** Applies the startup parameters, which DISCARD ALL undoes. */
  settings: string | null;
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
  readonly #queue: Work[] = [];
  /** Work of the client that has the session. */
  #next: Work | null = null;
  #owner: Client | null = null;
  #ownerSince = 0;
  #status: pg.TransactionStatus = 'I';
  #timer: ReturnType<typeof setTimeout> | undefined;
  #held: (() => void)[] = [];
  #pumping = false;
  #dead = false;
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
    if (this.#dead) return stream.close();
    const client: Client = {
      pid: ++this.#lastPid,
      secret: crypto.getRandomValues(new Int32Array(1))[0] ?? 0,
      from,
      stream,
      reader: new Reader(stream, this.#options.maxMessageBytes),
      application: '',
      settings: null,
      parameters: new Map(),
      changed: new Set(),
      skipping: false,
      gone: false,
    };
    stream.onEnd(() => this.#leave(client));
    try {
      if (await this.#welcome(client)) await this.#serve(client);
    } catch (err) {
      if (err instanceof Refusal) await stream.write(pg.errorResponse({ ...err.error, severity: 'FATAL' })).catch(() => {});
      // Anything else is a broken connection: there is nobody to tell.
    } finally {
      this.#leave(client);
      stream.close();
    }
  }

  /** Runs `job` between transactions, in line with everybody else. */
  async exclusive(job: () => Promise<void>): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      const run = async (): Promise<Uint8Array> => {
        await job().catch((err: unknown) => {
          reject(err);
          if (err instanceof EngineCrash) throw err;
        });
        return new Uint8Array(0);
      };
      this.#queue.push({ client: null, run, answer: () => resolve(), since: performance.now() });
      void this.#pump();
    });
  }

  metrics(): Record<string, unknown> {
    const owner = this.#owner;
    return {
      clients: this.#clients.size,
      waiting: this.#queue.length,
      active: owner && { pid: owner.pid, pod: owner.from, application: owner.application, status: this.#status, ms: Math.round(performance.now() - this.#ownerSince) },
      ...this.#count,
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
          this.#cancel(view.getInt32(0), view.getInt32(4));
          return false;
        } else if (code >> 16 === 3) {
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
    if (this.#clients.size >= this.#options.maxClients) throw new Refusal({ code: '53300', message: 'sorry, too many clients already' });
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
      for (const m of pg.messages(await this.#submit(client, pg.query(sql)))) {
        if (m.type === 'S') told.push(m.bytes);
        if (m.type === 'E') throw new Refusal({ code: m.fields()['C'] ?? 'XX000', message: m.fields()['M'] ?? 'invalid startup parameter' });
      }
      client.settings = sql;
    }
    for (const bytes of told) for (const m of pg.messages(bytes)) client.parameters.set(...pair(m));
    client.parameters.set('session_authorization', user);

    this.#clients.add(client);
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
      if (!m || m.type === 'X') return;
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
      return await this.#submit(client, pg.concat(batch.map((m) => m.bytes)));
    } catch (err) {
      if (!(err instanceof Refusal)) throw err;
      this.#count.refused++;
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
    const inTransaction = this.#owner === client;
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
    if (this.#owner !== client) return pg.readyForQuery('I');
    const out = await this.#submit(client, ABORT);
    return out.slice(-READY);
  }

  #leave(client: Client): void {
    if (client.gone) return;
    client.gone = true;
    this.#clients.delete(client);
    const waiting = this.#queue.findIndex((w) => w.client === client);
    if (waiting >= 0) this.#queue.splice(waiting, 1)[0]?.answer(new Uint8Array(0));
    if (this.#owner === client) void this.#pump();
  }

  #cancel(pid: number, secret: number): void {
    // What is running cannot be interrupted, but what waits can.
    const at = this.#queue.findIndex((w) => w.client?.pid === pid && w.client.secret === secret);
    if (at < 0) return;
    this.#count.cancelled++;
    this.#queue.splice(at, 1)[0]?.answer(pg.concat([pg.errorResponse({ code: '57014', message: 'canceling statement due to user request' }), pg.readyForQuery('I')]));
  }

  // Session

  /** A client has one piece of work at a time, so the queue is fair. */
  #submit(client: Client, input: Uint8Array): Promise<Uint8Array> {
    if (this.#dead) return Promise.reject(new Refusal(CRASHED));
    return new Promise((resolve, reject) => {
      const work: Work = { client, run: () => this.#run(client, input), answer: resolve, since: performance.now() };
      if (this.#owner === client) {
        clearTimeout(this.#timer);
        this.#next = work;
      } else if (this.#queue.length >= this.#options.maxWaiting) {
        reject(new Refusal({ code: '53300', message: 'too many clients are waiting for the database session', hint: 'Try again later, with a delay that grows.' }));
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
      while (!this.#dead) {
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
            await turn();
            continue;
          }
        }
        this.#disk.settle();
        for (const answer of this.#held.splice(0)) answer();
        await turn();
      }
    } catch (err) {
      this.#die(err);
    } finally {
      this.#pumping = false;
    }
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

  async #run(client: Client, input: Uint8Array): Promise<Uint8Array> {
    if (this.#owner !== client) {
      this.#owner = client;
      this.#ownerSince = performance.now();
      if (client.settings) await this.#session.run(pg.query(client.settings));
    }
    const out = await this.#session.run(input);
    let status: pg.TransactionStatus | null = null;
    for (const m of pg.messages(out)) {
      if (m.type === 'Z') status = String.fromCharCode(m.bytes[5] ?? 0) as pg.TransactionStatus;
      if (m.type === 'S' && this.#clients.has(client)) client.changed.add(pair(m)[0]);
    }
    if (status === null && input.at(-5) !== FLUSH) throw new EngineCrash('no answer to a query');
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
    this.#next = null;
    this.#status = 'I';
    for (const m of pg.messages(await this.#session.run(DISCARD))) {
      if (m.type === 'E') throw new EngineCrash(m.fields()['M'] ?? 'DISCARD ALL failed');
    }
    // A setting changed in the transaction is back to what the client asked for at the start.
    const restored = Array.from(client.changed, (name) => pg.parameterStatus(name, client.parameters.get(name) ?? ''));
    client.changed.clear();
    return pg.concat(restored);
  }

  async #rollback(client: Client): Promise<void> {
    this.#count.rollbacksForced++;
    // The failed statement ends a pipeline that has no Sync yet. A plain Sync would commit it.
    await this.#session.run(pg.concat([ABORT, pg.query('rollback')]));
    await this.#release(client);
  }

  #watch(client: Client): void {
    clearTimeout(this.#timer);
    const { idleInTransactionMs, transactionMs } = this.#options;
    const left = this.#ownerSince + transactionMs - performance.now();
    const error: pg.PgError =
      left < idleInTransactionMs
        ? { code: '25P04', message: 'terminating connection due to transaction timeout' }
        : { code: '25P03', message: 'terminating connection due to idle-in-transaction timeout' };
    this.#timer = setTimeout(() => void this.#evict(client, error), Math.max(0, Math.min(idleInTransactionMs, left)));
  }

  async #evict(client: Client, error: pg.PgError): Promise<void> {
    if (this.#owner !== client || this.#next) return;
    this.#leave(client);
    await client.stream.write(pg.errorResponse({ ...error, severity: 'FATAL' })).catch(() => {});
    client.stream.close();
  }

  #die(cause: unknown): void {
    if (this.#dead) return;
    this.#dead = true;
    clearTimeout(this.#timer);
    // What is held was never acknowledged and must not be: it may not be on the disk.
    this.#held = [];
    for (const client of [...this.#clients]) {
      client.gone = true;
      const bye = client.stream.write(pg.errorResponse({ ...CRASHED, severity: 'FATAL' }));
      void bye.catch(() => {}).finally(() => client.stream.close());
    }
    this.#crash(cause instanceof Error ? cause : new Error(String(cause)));
  }
}

const CRASHED: pg.PgError = { code: '57P02', message: 'terminating connection because the server crashed', hint: 'Connect again in a moment.' };
const DISCARD = pg.query('discard all');
/** A statement that always fails, which aborts any transaction, and the end of its pipeline. */
const ABORT = pg.concat([pg.parse('aborted by the pooler'), pg.sync]);
const FLUSH = 'H'.charCodeAt(0);
/** Length of ReadyForQuery, which ends every answer. */
const READY = 6;

/** A task, not a microtask: lets the messages of other connections arrive. */
function turn(): Promise<void> {
  return new Promise((resolve) => {
    const { port1, port2 } = new MessageChannel();
    port1.onmessage = () => {
      port1.close();
      resolve();
    };
    port2.postMessage(null);
  });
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
    const length = new DataView(head.buffer).getInt32(1);
    if (length < 4 || length > this.#max) throw new Refusal({ code: '08P01', message: 'invalid message length' });
    if (!(await this.#fill(length + 1))) return null;
    return new pg.Message(String.fromCharCode(head[0] ?? 0), this.#take(length + 1));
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
