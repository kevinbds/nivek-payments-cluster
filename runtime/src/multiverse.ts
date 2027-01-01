// What a page uses to play universes of internal/multiverse, without a cluster:
// the code of the services on doubles of Postgres and of the queue. They run in
// workers that share one compiled program. docs/multiverse.md explains what a
// universe is.

import { Images } from './images.ts';
import type { MultiverseToPage, PageToMultiverse } from './protocol.ts';

/** Which protections are on. docs/concurrency.md explains each. */
export interface Protections {
  strategy: 'atomic' | 'optimistic' | 'pessimistic' | 'naive';
  dedup: boolean;
  idempotency: boolean;
  outbox: boolean;
}

export interface Order {
  /** The Idempotency-Key. */
  key: string;
  customer: string;
  merchant: string;
  /** In cents, as every amount. */
  amount: number;
}

/** Bad luck at a step: another pod goes first, the pod dies, the answer gets lost, or the pod freezes for `arg` seconds. */
export interface Fault {
  step: number;
  kind: 'swap' | 'crash' | 'lose' | 'pause';
  arg?: number;
}

/** All that decides a history, besides the version of the services and the protections. */
export interface Universe {
  seed: number;
  orders: Order[];
  faults: Fault[];
}

export interface Violation {
  kind: 'double_charge' | 'wrong_balance' | 'stuck_payment' | 'endless';
  order?: string;
  account?: string;
  times: number;
  amount: number;
}

/** What a step changed. */
export interface Fact {
  kind: 'payment' | 'status' | 'entry' | 'balance' | 'delivery' | 'dead';
  payment?: string;
  order?: string;
  account?: string;
  text?: string;
  amount?: number;
}

/** Each step is one trip of a pod: to the database, to the queue or to the customer. */
export interface Step {
  n: number;
  /** Seconds since the beginning, by the clock of the universe. */
  at: number;
  pod: string;
  kind: 'db' | 'lock' | 'pull' | 'publish' | 'ack' | 'send' | 'answer' | 'crash' | 'pause' | 'return';
  what: string;
  fault?: Fault['kind'];
  order?: string;
  payment?: string;
  subject?: string;
  attempt?: number;
  facts?: Fact[];
  /** There when the step changed a table. `sums` has what the entries of each account add up to, and `charges` how often each order took money. */
  state?: { balances: Record<string, number>; sums: Record<string, number>; charges: Record<string, number> };
  sql?: { text: string; args: (string | null)[] }[];
  /** Where the code of the service was, the innermost call first. */
  stack?: { file: string; line: number; func: string }[];
}

export interface History {
  universe: Universe;
  violations: Violation[];
  steps: number;
  seconds: number;
  /** The faults that fitted in the history. */
  happened: Fault[];
  trace?: Step[];
}

export interface Failure {
  seed: number;
  violation: Violation;
}

export interface Played {
  failures: Failure[];
  steps: number;
  /** The sum of the fingerprint of every history. The same seeds give the same sum, in any browser and on Linux. */
  fingerprint: string;
}

export interface Shrunk {
  before: History;
  /** With its trace. Equal to `before` when nothing went wrong. */
  after: History;
  /** How many universes it took. */
  runs: number;
}

export interface Checked {
  /** How many answers of Postgres were the ones of the double. */
  compared: number;
  violations: Violation[];
  /** What GET /v1/invariants says about the tables of Postgres. */
  report: { ok: boolean; violations: string[] | null; double_postings: number; repeated_keys: number; stuck_payments: number };
  /** The version of Postgres. */
  version: string;
}

export interface MultiverseOptions {
  /** Directory with the output of `npm run build`. Must be on the origin of the page. */
  baseUrl: string;
  /** How many universes run at the same time. Each worker takes about 110 MB. */
  workers: number;
  signal?: AbortSignal;
}

type Method = (PageToMultiverse & { t: 'call' })['method'];

const IMAGE = 'multiverse';
/** Go collects garbage long before it, see multiverse-worker.ts. */
const MEMORY_MIB = 256;
/** Short enough to show progress, and long enough to not wait for messages. */
const CHUNK = 10;

export class Multiverse {
  readonly #workers: Player[];
  readonly #idle: Player[] = [];
  readonly #waiting: PromiseWithResolvers<Player>[] = [];
  #closed: unknown;

  private constructor(workers: Player[]) {
    this.#workers = workers;
  }

  /** Downloads the program, unless the browser has it, and starts the workers. */
  static async open({ baseUrl, workers, signal }: MultiverseOptions): Promise<Multiverse> {
    signal?.throwIfAborted();
    const base = new URL(baseUrl, document.baseURI);
    if (!base.pathname.endsWith('/')) base.pathname += '/';
    const images = await Images.open(base.href);
    const spec = { name: IMAGE, args: [], env: {}, memoryMiB: MEMORY_MIB, labels: {} };
    const [program, postgres] = await Promise.all([images.program({ ...spec, image: IMAGE }), images.program({ ...spec, image: 'postgres' })]);
    signal?.throwIfAborted();
    if (program.kind !== 'go' || postgres.kind !== 'js') throw new Error('the images are not the ones of this build');
    const multiverse = new Multiverse(Array.from({ length: Math.max(1, workers) }, () => new Player(base.href)));
    const close = (): void => multiverse.close(signal?.reason);
    signal?.addEventListener('abort', close);
    try {
      await Promise.all(multiverse.#workers.map((w) => w.boot({ t: 'boot', program, memoryMiB: MEMORY_MIB, postgres })));
    } catch (err) {
      multiverse.close(err);
      throw err;
    } finally {
      signal?.removeEventListener('abort', close);
    }
    multiverse.#idle.push(...multiverse.#workers);
    return multiverse;
  }

  /** Plays the universes of `count` seeds, from `from` on. An abort leaves the ones that did not start. */
  async play(
    protections: Protections,
    { from = 0, count, onprogress, signal }: { from?: number; count: number; onprogress?: (chunk: Played & { from: number; count: number }) => void; signal?: AbortSignal },
  ): Promise<Played> {
    const failures: Failure[] = [];
    let steps = 0;
    let sum = 0n;
    const chunks: Promise<void>[] = [];
    for (let seed = from; seed < from + count; seed += CHUNK) {
      const chunk = { seed, count: Math.min(CHUNK, from + count - seed) };
      chunks.push(
        this.#call<Played>('play', protections, chunk, signal).then((played) => {
          failures.push(...played.failures);
          steps += played.steps;
          sum += BigInt(`0x${played.fingerprint}`);
          onprogress?.({ ...played, from: chunk.seed, count: chunk.count });
        }),
      );
    }
    await Promise.all(chunks);
    failures.sort((a, b) => a.seed - b.seed);
    return { failures, steps, fingerprint: BigInt.asUintN(64, sum).toString(16).padStart(16, '0') };
  }

  /** Plays one universe and tells every step of it. */
  tell(protections: Protections, universe: Universe): Promise<History> {
    return this.#call('tell', protections, { universe });
  }

  /** Takes orders and faults away while the universe of this seed still fails in the same way. */
  shrink(protections: Protections, seed: number, signal?: AbortSignal): Promise<Shrunk> {
    return this.#call('shrink', protections, { seed }, signal);
  }

  /**
   * Plays one universe with a real Postgres answering every statement too. It is
   * the one of the cluster, and it is downloaded the first time. Fails when an answer is not
   * the one of the double.
   */
  async check(protections: Protections, universe: Universe, signal?: AbortSignal): Promise<Checked> {
    const { result, version } = await this.#call<{ result: Omit<Checked, 'version'>; version: string }>('check', protections, { universe }, signal);
    return { compared: result.compared, violations: result.violations, report: result.report, version };
  }

  /** Ends the workers. What was running rejects. */
  close(reason: unknown = new Error('the multiverse was closed')): void {
    this.#closed ??= reason;
    for (const w of this.#workers) w.end(this.#closed);
    for (const w of this.#waiting.splice(0)) w.reject(this.#closed);
  }

  async #call<T>(method: Method, config: Protections, input: object, signal?: AbortSignal): Promise<T> {
    const worker = await this.#worker(method);
    try {
      signal?.throwIfAborted();
      return (await worker.call(method, JSON.stringify({ config, ...input }))) as T;
    } finally {
      this.#free(worker);
    }
  }

  async #worker(method: Method): Promise<Player> {
    if (this.#closed !== undefined) throw this.#closed;
    // The one that has Postgres already, if it is free.
    const at = method === 'check' ? this.#idle.findIndex((w) => w.checked) : 0;
    const [idle] = this.#idle.splice(Math.max(0, at), 1);
    if (idle) return idle;
    const waiting = Promise.withResolvers<Player>();
    // A long search does not hold back who looks at one universe.
    if (method === 'play') this.#waiting.push(waiting);
    else this.#waiting.unshift(waiting);
    return waiting.promise;
  }

  #free(worker: Player): void {
    const next = this.#waiting.shift();
    if (next) next.resolve(worker);
    else this.#idle.push(worker);
  }
}

/** One worker. It does one thing at a time. */
class Player {
  /** It started Postgres once. */
  checked = false;
  readonly #worker: Worker;
  #answer = Promise.withResolvers<string>();
  #ended: unknown;

  constructor(baseUrl: string) {
    this.#worker = new Worker(new URL(`multiverse-worker.js?v=${BUILD}`, baseUrl), { type: 'module', name: IMAGE });
    this.#worker.onmessage = ({ data: m }: MessageEvent<MultiverseToPage>) => {
      if (m.t === 'ready') this.#answer.resolve('');
      else if (m.error === null) this.#answer.resolve(m.output);
      else this.#answer.reject(new Error(m.error));
    };
    this.#worker.onerror = (e) => this.end(new Error(e.message || 'the worker could not start'));
  }

  boot(m: PageToMultiverse & { t: 'boot' }): Promise<string> {
    return this.#ask(m);
  }

  async call(method: Method, input: string): Promise<unknown> {
    const output = JSON.parse(await this.#ask({ t: 'call', method, input })) as unknown;
    this.checked ||= method === 'check';
    return output;
  }

  end(reason: unknown): void {
    this.#ended ??= reason;
    this.#worker.terminate();
    this.#answer.reject(this.#ended);
    this.#answer.promise.catch(() => {});
  }

  #ask(m: PageToMultiverse): Promise<string> {
    if (this.#ended !== undefined) return Promise.reject(this.#ended);
    this.#answer = Promise.withResolvers();
    this.#worker.postMessage(m);
    return this.#answer.promise;
  }
}
