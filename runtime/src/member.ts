// A broker of this page that is a member of a cluster of brokers, each on a page
// of its own and usually on a device of its own. There is no kernel and no
// control plane: one pod, and links to the pages of the other members.
//
//   const member = await Member.start({ baseUrl, name: 'nats-1', members: ['nats-1', 'nats-2', 'nats-3'], volume: 'nats-1' });
//   const link = member.link('nats-2', (bytes) => channel.send(bytes));
//   channel.onmessage = (e) => link.receive(new Uint8Array(e.data));
//   await member.request('orders', 'hello', { headers: { 'Nats-Msg-Id': '1' } });
//
// The page brings the channel. It may be WebRTC, a WebSocket or anything else
// that carries messages of up to 64 KiB whole, in order and without loss.

import { request as http } from './http.ts';
import { Images } from './images.ts';
import { Mux } from './mux.ts';
import { Nats } from './nats.ts';
import type { Reply, RequestInfo } from './nats.ts';
import { type Frame, Network } from './net.ts';
import type { KernelToPod, NetToKernel, PodToKernel } from './protocol.ts';
import { isName } from './spec.ts';
import type { PodEvent, PodSpec } from './types.ts';

export type { Reply, RequestInfo } from './nats.ts';
export type { PodEvent } from './types.ts';

/** The port between brokers. The same value as in cmd/broker/cluster.go. */
const ROUTES = 6222;
const CLIENTS = 4222;
const IMAGE = 'broker';
const READY = 30_000;

export interface MemberOptions {
  /** Directory with the output of `npm run build`. Must be on the origin of the page. */
  baseUrl: string;
  /** This member. Its streams and its votes are in the volume: a name keeps the same volume for ever. */
  name: string;
  /** Every member, this one included, in the same order on every page. Three or more. */
  members: string[];
  /** Where it stores. One member at a time may use it: a second one waits for the first to end. */
  volume: string;
  memoryMiB?: number;
  /** More variables for the broker. */
  env?: Record<string, string>;
  /** Sees every event, including the ones before `start` resolves. */
  onpod?: (event: PodEvent) => void;
  /** Gives up a start. Nothing happens once it resolved. */
  signal?: AbortSignal;
}

/** The side of this page of a channel to another member. It lives as long as the channel: a new channel needs a new link on both sides. */
export interface Link {
  /** Takes a message of the channel. Throws, and closes the link, when it is not something a member would send. */
  receive(bytes: Uint8Array): void;
  /** Ends every connection over the channel, as the loss of a cable does. Call it as soon as the other page is known to be gone. */
  close(): void;
}

export class Member {
  readonly name: string;
  readonly #pod: Worker;
  readonly #network: Network;
  readonly #members: readonly string[];
  readonly #links = new Map<string, Wire>();
  readonly #started = Promise.withResolvers<void>();
  readonly #ended = Promise.withResolvers<void>();
  readonly #onpod: (event: PodEvent) => void;
  #linked = 0;
  #over = false;
  #nats: Promise<Nats> | null = null;

  private constructor({ baseUrl, name, members, onpod }: MemberOptions) {
    this.name = name;
    this.#members = members;
    this.#onpod = onpod ?? (() => {});
    this.#pod = new Worker(new URL(`pod.js?v=${BUILD}`, baseUrl), { type: 'module', name });
    this.#network = new Network('page', (m, transfer) => this.#dial(m, transfer));
    this.#pod.onmessage = (e: MessageEvent<PodToKernel>) => this.#receive(e.data);
    this.#pod.onerror = (e) => {
      e.preventDefault();
      this.#log(e.message || 'the worker could not start');
      this.#end(1, 'Error');
    };
  }

  /** Resolves when the broker takes clients. It has a leader only when a majority of the members is linked. */
  static async start(options: MemberOptions): Promise<Member> {
    const { name, members, volume, signal } = options;
    signal?.throwIfAborted();
    for (const n of [...members, name]) if (!isName(n)) throw new Error(`invalid member name ${JSON.stringify(n)}`);
    const baseUrl = new URL(options.baseUrl, document.baseURI);
    if (!baseUrl.pathname.endsWith('/')) baseUrl.pathname += '/';
    const spec: PodSpec = {
      name,
      image: IMAGE,
      args: [],
      env: { ...options.env, NATS_MEMBERS: members.join(',') },
      memoryMiB: options.memoryMiB ?? 128,
      volume: { name: volume, path: '/data' },
      labels: {},
    };
    const program = await (await Images.open(baseUrl.href)).program(spec);
    signal?.throwIfAborted();
    const member = new Member({ ...options, baseUrl: baseUrl.href });
    const onabort = (): void => member.#started.reject(signal?.reason);
    signal?.addEventListener('abort', onabort);
    try {
      member.#post({ t: 'boot', uid: name, spec, program, host: false });
      await member.#started.promise;
      await member.#ready(signal);
      return member;
    } catch (err) {
      member.kill();
      throw err;
    } finally {
      signal?.removeEventListener('abort', onabort);
    }
  }

  /** Joins this member to another one. `send` gets messages for the other page, each in a buffer of its own. */
  link(to: string, send: (bytes: Uint8Array<ArrayBuffer>) => void): Link {
    const [here, there] = [this.#members.indexOf(this.name), this.#members.indexOf(to)];
    if (there < 0 || there === here) throw new Error(`${to} is not another member`);
    this.#links.get(to)?.close();
    const wire = new Wire(`${to}#${++this.#linked}`, here < there ? 'kernel' : 'node', send, (m, transfer) => this.#post(m, transfer), () => {
      if (this.#links.get(to) === wire) this.#links.delete(to);
    });
    if (this.#over) wire.close();
    else this.#links.set(to, wire);
    return wire;
  }

  /**
   * A request to NATS through this member. JetStream answers a message only when
   * a majority stored it, so the three ends of a publish mean different things:
   * an answer, it is stored; a status 503, there is no leader and it was not
   * stored; a TimeoutError, nobody knows. Send it again with the same
   * `Nats-Msg-Id` inside the `duplicate_window` of the stream, and it is stored once.
   */
  async request(subject: string, body?: Uint8Array | string, options?: RequestInfo): Promise<Reply> {
    return (await this.#client()).request(subject, body, options);
  }

  /** For a request with many answers, such as a `$JS.API.DIRECT.GET` with a `batch`. */
  async requestMany(subject: string, body?: Uint8Array | string, options?: RequestInfo): Promise<Reply[]> {
    return (await this.#client()).requestMany(subject, body, options);
  }

  /** The monitoring endpoints of the server: /varz, /jsz, /healthz. They say what this member knows. */
  fetch(path: string, signal?: AbortSignal): Promise<Response> {
    if (this.#over) return Promise.reject(new Error('the broker ended'));
    return http(this.#network, this.name, path, { signal: signal ?? null });
  }

  /** Resolves when the broker ended, for whatever reason. */
  get ended(): Promise<void> {
    return this.#ended.promise;
  }

  /** Ends the broker with no warning, like SIGKILL. */
  kill(): void {
    this.#end(137, 'Killed');
  }

  /** Lets the broker finish and give up its leadership, for the time given. */
  async stop(graceMs = 5_000): Promise<void> {
    if (this.#over) return;
    const killer = setTimeout(() => this.kill(), graceMs);
    this.#post({ t: 'stop' });
    await this.#ended.promise;
    clearTimeout(killer);
  }

  async #ready(signal?: AbortSignal): Promise<void> {
    const deadline = AbortSignal.timeout(READY);
    const either = signal ? AbortSignal.any([signal, deadline]) : deadline;
    let last: unknown;
    while (!either.aborted && !this.#over) {
      try {
        const res = await this.fetch('/varz', either);
        await res.body?.cancel();
        if (res.ok) return;
      } catch (err) {
        last = err;
      }
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    signal?.throwIfAborted();
    throw new Error('the broker did not become ready', { cause: last });
  }

  async #client(): Promise<Nats> {
    if (this.#over) throw new Error('the broker ended');
    const nats = await (this.#nats ??= this.#network.dial(this.name, CLIENTS).then((conn) => new Nats(conn)));
    if (!nats.broken) return nats;
    this.#nats = null;
    return this.#client();
  }

  #post(m: KernelToPod, transfer: Transferable[] = []): void {
    if (!this.#over) this.#pod.postMessage(m, transfer);
  }

  /** The page connects to its own broker. */
  #dial(m: NetToKernel, transfer: Transferable[]): void {
    if (m.t !== 'dial') return;
    if (this.#over) refuse(m.via, 'the broker ended');
    else this.#post({ t: 'conn', id: m.id, port: m.port, from: 'page', via: m.via }, transfer);
  }

  #receive(m: PodToKernel): void {
    if (this.#over) return;
    switch (m.t) {
      case 'dial': {
        const wire = this.#links.get(m.service);
        // What a machine that is off looks like. The server tries again in a second.
        if (!wire || m.port !== ROUTES) return refuse(m.via, `no link to ${m.service}`);
        return wire.dial(m.id, m.via);
      }
      case 'closed':
        for (const wire of this.#links.values()) wire.forget(m.id);
        return;
      case 'started':
        this.#started.resolve();
        return this.#emit({ type: 'started' });
      case 'log':
        return this.#emit({ type: 'log', stream: m.stream, line: m.line });
      case 'usage':
        return this.#emit({ type: 'usage', memoryBytes: m.bytes });
      case 'exited':
        return this.#end(m.oom ? 137 : m.code, m.oom ? 'OOMKilled' : m.code === 0 ? 'Completed' : 'Error');
    }
  }

  #end(code: number, reason: NonNullable<PodEvent['reason']>): void {
    if (this.#over) return;
    this.#over = true;
    this.#pod.terminate();
    for (const wire of [...this.#links.values()]) wire.close();
    void this.#nats?.then((nats) => nats.close(new Error('the broker ended')), () => {});
    this.#started.reject(new Error(`the broker ended with code ${code}`));
    this.#started.promise.catch(() => {});
    this.#emit({ type: 'exited', code, reason });
    this.#ended.resolve();
  }

  #log(line: string): void {
    this.#emit({ type: 'log', stream: 'stderr', line });
  }

  #emit(event: Omit<PodEvent, 'pod' | 'at'>): void {
    this.#onpod({ pod: this.name, at: Date.now(), ...event });
  }
}

/** The connections between two brokers over one channel. */
class Wire implements Link {
  readonly #label: string;
  readonly #mux: Mux;
  readonly #pod: (m: KernelToPod, transfer?: Transferable[]) => void;
  readonly #forgotten: () => void;
  /** What the broker calls each connection. It hears about the end of all of them when the channel ends. */
  readonly #conns = new Set<string>();
  #over = false;

  constructor(
    label: string,
    side: 'kernel' | 'node',
    send: (bytes: Uint8Array<ArrayBuffer>) => void,
    pod: (m: KernelToPod, transfer?: Transferable[]) => void,
    forgotten: () => void,
  ) {
    this.#label = label;
    this.#pod = pod;
    this.#forgotten = forgotten;
    this.#mux = new Mux({ side, send, control: (m, via) => this.#accept(m, via) });
  }

  dial(id: string, via: MessagePort): void {
    this.#conns.add(id);
    this.#mux.tell({ t: 'dial', pod: 'broker', id }, via);
  }

  receive(bytes: Uint8Array): void {
    if (this.#over) return;
    try {
      this.#mux.receive(bytes);
    } catch (err) {
      this.close();
      throw err;
    }
  }

  forget(id: string): void {
    this.#conns.delete(id);
  }

  close(): void {
    if (this.#over) return;
    this.#over = true;
    this.#mux.close();
    for (const id of this.#conns) this.#pod({ t: 'reset', id });
    this.#conns.clear();
    this.#forgotten();
  }

  /** The other broker dialed this one. That is all that it may ask. */
  #accept(m: Record<string, unknown>, via: MessagePort | null): void {
    if (m.t !== 'dial' || !via) return;
    const id = `${this.#label}/${String(m.id)}`;
    this.#conns.add(id);
    this.#pod({ t: 'conn', id, port: ROUTES, from: this.#label, via }, [via]);
  }
}

function refuse(via: MessagePort, refused: string): void {
  via.postMessage({ refused } satisfies Frame);
  via.close();
}
