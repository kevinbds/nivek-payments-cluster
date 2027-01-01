// Another device that lends its memory to the cluster, as the kernel sees it: a
// process started there behaves like a worker of this browser. Everything that
// the device says is checked before the rest of the kernel hears about it.

import { Mux, Violation } from './mux.ts';
import type { KernelToPod, PodToKernel } from './protocol.ts';
import { isMemory, isName } from './spec.ts';
import type { PodSpec } from './types.ts';

/** Changes when two builds could no longer understand each other. */
export const PROTOCOL = 1;
/** How often a node says that it is there. */
export const HEARTBEAT = 1_000;
/** A node that is there says so at once. */
const HELLO_PATIENCE = 15_000;
/** A line of a pod is cut at 16 KiB. Written as JSON it can grow six times, and a frame has 64 KiB. */
const MAX_LINE = 8 << 10;
/** More than any program reports, and still a number that adds up. */
const MAX_BYTES = 2 ** 40;

/** A running pod, wherever it is. */
export interface Process {
  post(m: KernelToPod, transfer: Transferable[]): void;
  /** Ends it with no warning. Nothing is heard from it after this. */
  end(): void;
}

export interface NodeHooks {
  /** It is there. Said about once per HEARTBEAT at most. */
  alive: () => void;
  /** The channel is over, for the reason given. Called once, and not after `close`. */
  lost: (reason: string) => void;
}

type Hear = (m: PodToKernel) => void;

/** One pod of the node. */
interface Remote {
  hear: Hear;
  /** Settles the start: null once the worker exists. */
  created: ((error: string | null) => void) | null;
  /** Connections it opened so far. */
  dialed: number;
}

export class RemoteNode {
  readonly #channel: MessagePort;
  readonly #mux: Mux;
  readonly #hooks: NodeHooks;
  readonly #pods = new Map<string, Remote>();
  readonly #hello = Promise.withResolvers<number>();
  #welcomed = false;
  #over = false;
  #heardAt = -Infinity;
  readonly #patience: ReturnType<typeof setTimeout>;

  constructor(channel: MessagePort, hooks: NodeHooks) {
    this.#channel = channel;
    this.#hooks = hooks;
    this.#mux = new Mux({
      side: 'kernel',
      send: (frame) => channel.postMessage(frame, [frame.buffer]),
      control: (m, via) => this.#control(m, via),
    });
    channel.onmessage = ({ data }: MessageEvent<unknown>) => {
      try {
        this.#mux.receive(data);
      } catch (err) {
        if (!(err instanceof Violation)) throw err;
        return this.#lose(`it sent ${err.message}`);
      }
      this.#heard();
    };
    this.#patience = setTimeout(() => this.#lose('it did not introduce itself'), HELLO_PATIENCE);
  }

  /** Resolves with the memory that the device lends, in MiB, once it said that it is the same build. */
  get ready(): Promise<number> {
    return this.#hello.promise;
  }

  /** Resolves when the worker exists over there. The image does not travel: the device downloads its own copy, and it must be the same. */
  start(uid: string, spec: PodSpec, image: string, hear: Hear): Promise<Process> {
    const process: Process = {
      post: (m, transfer) => this.#post(uid, m, transfer),
      end: () => this.end(uid),
    };
    return new Promise((resolve, reject) => {
      if (this.#over) return reject(new Error('the node is gone'));
      const created = (error: string | null): void => {
        if (error === null) return resolve(process);
        this.#pods.delete(uid);
        reject(new Error(error));
      };
      this.#pods.set(uid, { hear, created, dialed: 0 });
      this.#mux.tell({ t: 'boot', pod: uid, spec, image });
    });
  }

  /** Ends a pod with no warning, also one whose image is still on its way. */
  end(uid: string): void {
    const pod = this.#pods.get(uid);
    if (!pod) return;
    this.#pods.delete(uid);
    pod.created?.('the pod ended while it was starting');
    this.#mux.endAll(uid);
    this.#mux.tell({ t: 'kill', pod: uid });
  }

  /** Says goodbye and lets the device go. */
  close(reason: string): void {
    if (this.#over) return;
    this.#mux.tell({ t: 'goodbye', reason });
    this.#finish(reason);
  }

  /** Everything that arrives says that the device is there. On a slow channel the heartbeat waits behind the data. */
  #heard(): void {
    const now = performance.now();
    if (!this.#welcomed || this.#over || now - this.#heardAt < HEARTBEAT / 2) return;
    this.#heardAt = now;
    this.#hooks.alive();
  }

  #lose(reason: string): void {
    if (this.#over) return;
    this.close(reason);
    this.#hooks.lost(reason);
  }

  #finish(reason: string): void {
    this.#over = true;
    clearTimeout(this.#patience);
    this.#hello.reject(new Error(reason));
    this.#hello.promise.catch(() => {});
    for (const pod of this.#pods.values()) pod.created?.('the node is gone');
    this.#pods.clear();
    this.#mux.close();
    this.#channel.onmessage = null;
    // Later, so that the goodbye gets out.
    setTimeout(() => this.#channel.close());
  }

  #post(uid: string, m: KernelToPod, [via]: Transferable[]): void {
    if (this.#over || !this.#pods.has(uid)) return;
    switch (m.t) {
      case 'conn':
        if (via instanceof MessagePort) this.#mux.tell({ t: 'conn', pod: uid, id: m.id, port: m.port, from: m.from }, via);
        return;
      case 'reset':
        this.#mux.tell({ t: 'reset', pod: uid, id: m.id });
        return this.#mux.end(uid, m.id);
      case 'stop':
        return this.#mux.tell({ t: 'stop', pod: uid });
      default:
        // The rest is for the control plane, which never leaves this browser.
        throw new Error(`a pod on another device never gets ${m.t}`);
    }
  }

  #control(m: Record<string, unknown>, via: MessagePort | null): void {
    if (!this.#welcomed) {
      if (m.t !== 'hello' || via) throw new Violation('something before its introduction');
      if (m.protocol !== PROTOCOL || m.build !== BUILD) throw new Violation('the name of another build: load the same version of the page on both devices');
      if (!isMemory(m.memoryMiB)) throw new Violation('an amount of memory that is not one');
      this.#welcomed = true;
      clearTimeout(this.#patience);
      this.#mux.tell({ t: 'welcome' });
      return this.#hello.resolve(m.memoryMiB);
    }
    if (m.t === 'alive') return;
    if (m.t === 'goodbye') return this.#lose('it left');
    const uid = m.pod;
    if (typeof uid !== 'string') throw new Violation(`a message ${JSON.stringify(m.t)} about no pod`);
    const pod = this.#pods.get(uid);
    // The kernel may have ended the pod while the message was on its way.
    if (!pod) return void via?.close();
    if ((m.t === 'dial') !== (via !== null)) throw new Violation('a connection out of place');
    if (m.t === 'created') {
      if (!pod.created) throw new Violation('a pod that started twice');
      const created = pod.created;
      pod.created = null;
      return created(m.error === undefined ? null : sentence(m.error));
    }
    if (pod.created) throw new Violation('a message of a pod that did not start');
    pod.hear(this.#understand(uid, pod, m, via));
  }

  /** Only what a pod may say, rebuilt field by field. */
  #understand(uid: string, pod: Remote, m: Record<string, unknown>, via: MessagePort | null): PodToKernel {
    switch (m.t) {
      case 'started':
        return { t: 'started' };
      case 'log':
        if (typeof m.line !== 'string') break;
        return { t: 'log', stream: m.stream === 'stderr' ? 'stderr' : 'stdout', line: m.line };
      case 'usage':
        if (!isCount(m.bytes, MAX_BYTES)) break;
        return { t: 'usage', bytes: m.bytes };
      case 'exited':
        if (!isCount(m.code, 255)) break;
        this.#mux.endAll(uid);
        return { t: 'exited', code: m.code, oom: m.oom === true };
      case 'dial':
        // The names of connections are shared by all pods, so nobody may take the name of another one's.
        if (!via || !isService(m.service) || !isCount(m.port, 65_535) || m.id !== `${uid}/${pod.dialed + 1}`) break;
        pod.dialed++;
        return { t: 'dial', id: m.id, service: m.service, port: m.port, via };
      case 'closed':
        if (typeof m.id !== 'string') break;
        return { t: 'closed', id: m.id };
    }
    throw new Violation(`a message ${JSON.stringify(m.t)} that makes no sense`);
  }
}

const isCount = (v: unknown, max: number): v is number => Number.isInteger(v) && Number(v) >= 0 && Number(v) <= max;
const isService = (v: unknown): v is string => typeof v === 'string' && isName(v.replace(/\.pod$/, ''));
const sentence = (v: unknown): string => (typeof v === 'string' ? v.slice(0, 1_000) : 'it does not say why');

/** Cuts a line so that it fits in a frame whatever is in it. */
export const shortLine = (line: string): string => (line.length > MAX_LINE ? line.slice(0, MAX_LINE) : line);
