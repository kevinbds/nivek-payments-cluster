// Three brokers that keep the same stream, each in a process of its own, and
// the leader killed again and again while messages go in.
//
//   npm run test:members                the deaths that fit in CI
//   DEATHS=200 npm run test:members     what a new version of nats-server must go through

import assert from 'node:assert/strict';
import { type ChildProcess, execFileSync, fork } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { Nats, type Reply } from '../../runtime/src/nats.ts';
import { socketNet } from './sockets.ts';

const root = path.resolve(import.meta.dirname, '../..');
const wasm = path.join(root, 'build/wasm/broker.wasm');
const NAMES = ['nats-1', 'nats-2', 'nats-3'];
const DEATHS = Number(process.env.DEATHS ?? 6);
/** No death may leave the cluster without a leader for longer. */
const PATIENCE = 20_000;
const text = new TextDecoder();
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Only a sequence without an error says that a majority has the message. An error comes with status 200 too, and with `seq: 0`. */
function stored(reply: Reply | null): boolean {
  if (reply?.status !== 200) return false;
  const answer = JSON.parse(text.decode(reply.data)) as { seq?: number; error?: object };
  return !answer.error && (answer.seq ?? 0) > 0;
}

class Broker {
  readonly name: string;
  readonly process: ChildProcess;
  readonly log: string[] = [];
  readonly #net: ReturnType<typeof socketNet>;
  #nats: Nats | null = null;

  constructor(name: string, dir: string, goroot: string) {
    this.name = name;
    this.#net = socketNet(dir, 'test');
    const env = { PATH: process.env.PATH, POD_NAME: name, NATS_MEMBERS: NAMES.join(','), SOCKETS: dir, DATA: path.join(dir, `data-${name}`), WASM: wasm, WASM_EXEC: path.join(goroot, 'lib/wasm/wasm_exec.js') };
    this.process = fork(path.join(import.meta.dirname, 'process.ts'), { env, stdio: ['ignore', 'pipe', 'pipe', 'ipc'], execArgv: ['--no-warnings'] });
    for (const out of [this.process.stdout, this.process.stderr]) out?.on('data', (b: Buffer) => this.log.push(b.toString()));
  }

  async request(subject: string, body = '', headers?: Record<string, string>, timeoutMs = 700): Promise<Reply> {
    if (!this.#nats || this.#nats.broken) this.#nats = new Nats(await this.#net.dial(this.name, 4222));
    return this.#nats.request(subject, body, { timeoutMs, ...(headers && { headers }) });
  }

  async api<T>(subject: string, body: object | '' = ''): Promise<T> {
    const reply = await this.request(`$JS.API.${subject}`, body && JSON.stringify(body), undefined, 3_000);
    if (reply.status !== 200) throw new Error(`${subject}: ${reply.status} ${reply.reason}`);
    const answer = JSON.parse(text.decode(reply.data)) as T & { error?: { description: string } };
    if (answer.error) throw new Error(answer.error.description);
    return answer;
  }

  /** What is on the disk of this member, in order. Nobody else may answer. */
  async copy(): Promise<string[]> {
    const all: string[] = [];
    for (;;) {
      const nats = this.#nats;
      if (!nats) throw new Error('not connected');
      const replies = await nats.requestMany('$JS.API.DIRECT.GET.PAYMENTS', JSON.stringify({ seq: all.length + 1, batch: 500 }), { timeoutMs: 3_000 });
      if (replies.some((r) => r.status === 404)) return all;
      const wrong = replies.find((r) => r.status !== 200);
      if (wrong) throw new Error(`${wrong.status} ${wrong.reason}`);
      for (const r of replies) assert.equal(Number(r.headers['nats-sequence']), all.push(text.decode(r.data)), `${this.name} has a hole`);
    }
  }

  kill(signal: NodeJS.Signals = 'SIGKILL'): void {
    this.process.kill(signal);
  }
}

async function until<T>(what: string, ask: () => Promise<T | false | undefined>, ms = PATIENCE): Promise<T> {
  let last: unknown;
  for (const end = Date.now() + ms; Date.now() < end; await pause(50)) {
    try {
      const found = await ask();
      if (found) return found;
    } catch (err) {
      last = err;
    }
  }
  throw new Error(`waited too long for ${what}`, { cause: last });
}

describe('three brokers', () => {
  let dir: string;
  let goroot: string;
  const alive = new Map<string, Broker>();
  const frozen: Broker[] = [];
  /** Every message that was confirmed, by when. */
  const confirmed = new Map<string, number>();
  let sent = 0;
  let writing = true;
  const writers: Promise<void>[] = [];

  const start = (name: string): Broker => {
    const b = new Broker(name, dir, goroot);
    alive.set(name, b);
    return b;
  };

  /** One message after the other. Who gets no answer asks again with the same id, as a payment does. */
  const write = async (b: Broker): Promise<void> => {
    while (writing && alive.get(b.name) === b) {
      const id = String(++sent);
      for (;;) {
        const reply = await b.request('payments.new', id, { 'Nats-Msg-Id': id }).catch(() => null);
        if (stored(reply)) break;
        if (!writing || alive.get(b.name) !== b) return;
        await pause(100);
      }
      confirmed.set(id, performance.now());
      await pause(30);
    }
  };

  const leader = async (): Promise<Broker> =>
    until('a leader', async () => {
      const [b] = alive.values();
      const { cluster } = await b!.api<{ cluster: { leader?: string } }>('STREAM.INFO.PAYMENTS');
      return cluster.leader !== undefined && alive.get(cluster.leader);
    });

  /** All three have the same messages in the same order, and nothing is missing or there twice. */
  const compare = async (): Promise<number> => {
    const copies = await until('three equal copies', async () => {
      const found = await Promise.all([...alive.values()].map((b) => b.copy()));
      return found.length === 3 && new Set(found.map(String)).size === 1 && found;
    });
    const [copy] = copies;
    assert.equal(new Set(copy).size, copy!.length, 'no message is there twice');
    const has = new Set(copy);
    assert.deepEqual([...confirmed.keys()].filter((id) => !has.has(id)), [], 'every confirmed message is there');
    return copy!.length;
  };

  before(async () => {
    const { build } = (await import(path.join(root, 'scripts/build.mjs'))) as { build(o: object): Promise<unknown> };
    await build({ out: path.join(root, 'build/test-dist'), go: { broker: './cmd/broker' }, js: {}, keep: true });
    goroot = execFileSync('go', ['env', 'GOROOT'], { cwd: root, encoding: 'utf8' }).trim();
    dir = await mkdtemp(path.join(tmpdir(), 'members-'));
    for (const name of NAMES) start(name);
    const stream = { name: 'PAYMENTS', subjects: ['payments.>'], num_replicas: 3, storage: 'file', retention: 'limits', discard: 'old', allow_direct: true, duplicate_window: 120e9 };
    await until('the stream', () => alive.get('nats-1')!.api('STREAM.CREATE.PAYMENTS', stream), 60_000);
  });
  after(async () => {
    for (const b of [...alive.values(), ...frozen]) b.kill();
    await pause(200);
    await rm(dir, { recursive: true, force: true });
  });

  test(`${DEATHS} dead leaders cost seconds and no message`, { timeout: 120_000 + DEATHS * 30_000 }, async (t) => {
    for (const b of alive.values()) writers.push(write(b));
    const gaps: number[] = [];
    for (let death = 0; death < DEATHS; death++) {
      await pause(1_500);
      const dead = await leader();
      alive.delete(dead.name);
      const at = performance.now();
      // Every second one goes silent instead: a phone without a network closes nothing.
      const silent = death % 2 === 1;
      dead.kill(silent ? 'SIGSTOP' : 'SIGKILL');
      if (silent) {
        frozen.push(dead);
        setTimeout(() => dead.kill(), 10_000);
      }
      const first = await until(`a confirmed message after the death ${death + 1}, of ${dead.name}`, async () => {
        const after = [...confirmed.values()].filter((ms) => ms > at + 100);
        return after.length > 3 && after[0];
      }).catch((err: unknown) => {
        for (const b of alive.values()) console.error(`--- ${b.name}\n${b.log.join('').slice(-4_000)}`);
        throw err;
      });
      gaps.push(Math.round(first - at));
      const back = start(dead.name);
      writers.push(write(back));
      await until(`${back.name} to write again`, () => back.api('STREAM.INFO.PAYMENTS'));
      // Cuts one side of what it connected to. The other side must notice by itself, or the next death is the end.
      for (const b of alive.values()) if (b !== back) b.process.send(back.name);
    }
    writing = false;
    await Promise.all(writers);
    gaps.sort((a, b) => a - b);
    t.diagnostic(`without a leader: median ${gaps[gaps.length >> 1]} ms, longest ${gaps.at(-1)} ms`);
    t.diagnostic(`${confirmed.size} confirmed, ${await compare()} stored`);
  });

  test('a message that comes again after the window is stored once', async () => {
    const [b] = alive.values();
    await b!.api('STREAM.CREATE.ORDERS', { name: 'ORDERS', subjects: ['orders.*'], num_replicas: 3, storage: 'file', retention: 'limits', discard: 'old', duplicate_window: 1e9 });
    const send = async () => {
      const reply = await b!.request('orders.7', 'hello', { 'Nats-Msg-Id': '7', 'Nats-Expected-Last-Subject-Sequence': '0' }, 3_000);
      return JSON.parse(text.decode(reply.data)) as { seq?: number; duplicate?: boolean; error?: { err_code: number } };
    };
    const first = await until('a leader of the new stream', async () => {
      const answer = await send();
      return answer.seq === 1 && !answer.error;
    });
    assert.ok(first);
    await pause(1_500);
    assert.equal((await send()).error?.err_code, 10071);
    const { state } = await b!.api<{ state: { messages: number } }>('STREAM.INFO.ORDERS');
    assert.equal(state.messages, 1);
  });

  test('a member alone confirms nothing and still has its copy', async () => {
    const [alone, ...others] = alive.values();
    const before = await alone!.copy();
    for (const b of others) {
      b.kill();
      alive.delete(b.name);
    }
    const id = String(++sent);
    const end = Date.now() + 8_000;
    let last: Reply | null = null;
    while (Date.now() < end && last?.status !== 503) {
      last = await alone!.request('payments.new', id, { 'Nats-Msg-Id': id }).catch(() => null);
      assert.ok(!stored(last), 'one of three is not a majority');
      await pause(100);
    }
    assert.equal(last?.status, 503, 'once it knows that it is alone it says no at once');
    assert.deepEqual(await alone!.copy(), before);

    for (const b of others) start(b.name);
    await until('the same message to be stored', async () => stored(await alone!.request('payments.new', id, { 'Nats-Msg-Id': id })));
    confirmed.set(id, performance.now());
    for (const b of alive.values()) await until(`${b.name} to answer`, () => b.api('STREAM.INFO.PAYMENTS'));
    await compare();
  });

  test('a member that comes back with an empty disk does not help to forget', async () => {
    // One misses a message that the other two stored. Then one of the two loses its disk.
    const [late, lost, keeper] = [...alive.values()] as [Broker, Broker, Broker];
    late.kill();
    alive.delete(late.name);
    const id = String(++sent);
    await until('the message to be stored', async () => (await keeper.request('payments.new', id, { 'Nats-Msg-Id': id })).status === 200);
    confirmed.set(id, performance.now());
    for (const b of [lost, keeper]) {
      b.kill();
      alive.delete(b.name);
    }
    await pause(200);
    await rm(path.join(dir, `data-${lost.name}`), { recursive: true });
    start(late.name);
    start(lost.name);

    // Two of three are here, and neither has it: they must not go on without the third.
    const other = String(++sent);
    for (const end = Date.now() + 10_000; Date.now() < end; await pause(200)) {
      for (const b of alive.values()) {
        const reply = await b.request('payments.new', other, { 'Nats-Msg-Id': other }).catch(() => null);
        assert.notEqual(reply?.status, 200, 'a majority without the last message is not one');
      }
    }
    const back = start(keeper.name);
    await until('the three to go on', async () => (await back.request('payments.new', other, { 'Nats-Msg-Id': other })).status === 200);
    confirmed.set(other, performance.now());
    for (const b of alive.values()) await until(`${b.name} to answer`, () => b.api('STREAM.INFO.PAYMENTS'));
    await compare();
  });
});
