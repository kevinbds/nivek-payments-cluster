// The kernel: one dedicated worker that starts pods as nested workers and
// connects them. It decides nothing about what should run. That is the job of
// the control plane, which is itself a pod and the only one started from here.

import { Images } from './images.ts';
import type { Frame } from './net.ts';
import { type Process, RemoteNode } from './node.ts';
import type { KernelToNet, KernelToPage, KernelToPod, NetToKernel, PageToKernel, PodToKernel } from './protocol.ts';
import { isName, isRecord, PAGE, parseSpec } from './spec.ts';
import type { NodeEvent, PodEvent, PodSpec } from './types.ts';

/** What the control plane calls this browser. */
const LOCAL_NODE = 'local';
/** Delay before the control plane starts again: doubles until it stays up for a while. */
const RESTART_MIN = 200;
const RESTART_MAX = 10_000;
const STABLE = 30_000;
/** The longest delay of a timer, about 24 days. A longer one would fire at once. */
const MAX_DELAY = 2 ** 31 - 1;

/** Someone with a side of a connection: a pod or the page. */
interface Peer {
  readonly name: string;
  /** Whether it may open connections there. */
  mayDial(service: string, port: number): boolean;
  send(m: KernelToNet, transfer: Transferable[]): void;
}

/** Knows who is connected to whom, never what they say. */
class Switch {
  readonly #conns = new Map<string, { from: Peer; to: Peer }>();
  readonly #services = new Map<string, { pods: string[]; next: number }>();
  readonly #find: (pod: string) => Peer | undefined;

  constructor(find: (pod: string) => Peer | undefined) {
    this.#find = find;
  }

  setEndpoints(service: string, pods: string[]): void {
    const next = this.#services.get(service)?.next ?? 0;
    this.#services.set(service, { pods, next });
  }

  handle(from: Peer, m: NetToKernel): void {
    if (m.t === 'closed') {
      const conn = this.#conns.get(m.id);
      if (conn?.from === from || conn?.to === from) this.#conns.delete(m.id);
      return;
    }
    const allowed = from.mayDial(m.service, m.port);
    const to = allowed ? this.#route(m.service) : undefined;
    if (!to) {
      m.via.postMessage({ refused: allowed ? `no ready pod for ${m.service}` : `${m.service}:${m.port} is not in the egress of ${from.name}` } satisfies Frame);
      m.via.close();
      return;
    }
    this.#conns.set(m.id, { from, to });
    to.send({ t: 'conn', id: m.id, port: m.port, from: from.name, via: m.via }, [m.via]);
  }

  /** Every connection of a dead pod ends with a reset on the other side. */
  drop(dead: Peer): void {
    for (const [id, { from, to }] of this.#conns) {
      if (from !== dead && to !== dead) continue;
      this.#conns.delete(id);
      const peer = from === dead ? to : from;
      if (peer !== dead) peer.send({ t: 'reset', id }, []);
    }
  }

  #route(name: string): Peer | undefined {
    if (name.endsWith('.pod')) return this.#find(name.slice(0, -'.pod'.length));
    const service = this.#services.get(name);
    if (!service) return undefined;
    // The control plane learns about a death after the kernel does.
    const alive = service.pods.map(this.#find).filter((p) => p !== undefined);
    return alive[service.next++ % alive.length];
  }
}

class Pod implements Peer {
  readonly uid: string;
  readonly spec: PodSpec;
  /** The device where it runs, or null for this browser. */
  readonly node: RemoteNode | null;
  /** Null while the image is being downloaded and compiled. */
  process: Process | null = null;
  startedAt = 0;
  dead = false;
  /** When the grace period of a stop ends, on the clock of performance.now(). */
  deadline = Infinity;
  killer: ReturnType<typeof setTimeout> | undefined;
  readonly ended = Promise.withResolvers<void>();

  constructor(uid: string, spec: PodSpec, node: RemoteNode | null) {
    this.uid = uid;
    this.spec = spec;
    this.node = node;
  }

  get name(): string {
    return this.spec.name;
  }

  mayDial(service: string, port: number): boolean {
    const { egress } = this.spec;
    return egress ? egress.includes(`${service}:${port}`) : !this.node;
  }

  send(m: KernelToPod, transfer: Transferable[] = []): void {
    this.process?.post(m, transfer);
  }
}

/** A device that joined. */
interface Node {
  readonly remote: RemoteNode;
  /** What was said about it when it joined, or null before that. */
  joined: NodeEvent | null;
}

class Kernel {
  readonly #images: Images;
  readonly #controlPlane: PodSpec;
  readonly #page: (m: KernelToPage, transfer?: Transferable[]) => void;
  readonly #pods = new Map<string, Pod>();
  readonly #nodes = new Map<string, Node>();
  readonly #switch = new Switch((name) => {
    const pod = this.#pods.get(name);
    return pod?.process ? pod : undefined;
  });
  #created = 0;
  #watcher: Pod | null = null;
  #restartDelay = RESTART_MIN;
  #stopping = false;

  constructor(images: Images, controlPlane: PodSpec, page: (m: KernelToPage, transfer?: Transferable[]) => void) {
    this.#images = images;
    this.#controlPlane = controlPlane;
    this.#page = page;
    this.#switch.setEndpoints(controlPlane.name, [controlPlane.name]);
  }

  readonly page: Peer = { name: PAGE, mayDial: () => true, send: (m, transfer) => this.#page(m, transfer) };

  net(from: Peer, m: NetToKernel): void {
    this.#switch.handle(from, m);
  }

  /** Resolves when the worker exists, or rejects when the pod can never start. */
  async create(spec: PodSpec): Promise<void> {
    if (this.#stopping) throw new Error('the cluster is stopping');
    if (this.#pods.has(spec.name)) throw new Error(`pod ${spec.name} already exists`);
    const node = spec.node === undefined ? null : this.#nodes.get(spec.node);
    if (node === undefined || (node && !node.joined)) throw new Error(`node ${spec.node} is not in the cluster`);
    const pod = new Pod(`${spec.name}#${++this.#created}`, spec, node?.remote ?? null);
    this.#pods.set(spec.name, pod);
    let process;
    try {
      process = await this.#start(pod);
    } catch (err) {
      // It may have been killed meanwhile, and the name may belong to another pod.
      if (!pod.dead) this.#pods.delete(spec.name);
      throw err;
    }
    pod.process = process;
  }

  async #start(pod: Pod): Promise<Process> {
    const { uid, spec, node } = pod;
    if (node) return node.start(uid, spec, this.#images.identity(spec.image), (m) => this.#fromPod(pod, m));
    const program = await this.#images.program(spec);
    if (pod.dead) throw new Error(`pod ${spec.name} was killed before it started`);
    const worker = new Worker(new URL(`pod.js?v=${BUILD}`, import.meta.url), { type: 'module', name: spec.name });
    worker.onmessage = (e: MessageEvent<PodToKernel>) => this.#fromPod(pod, e.data);
    worker.onerror = (e) => {
      e.preventDefault();
      this.#emit({ pod: spec.name, type: 'log', at: Date.now(), stream: 'stderr', line: e.message || 'the worker could not start' });
      this.#end(pod, 1, 'Error');
    };
    const process: Process = { post: (m, transfer) => worker.postMessage(m, transfer), end: () => worker.terminate() };
    process.post({ t: 'boot', uid, spec, program, host: spec === this.#controlPlane }, []);
    return process;
  }

  /** Resolves when the device at the other end of the channel introduced itself. */
  async join(name: string, labels: Record<string, string>, channel: MessagePort): Promise<void> {
    if (!isName(name) || name === LOCAL_NODE) throw new Error(`invalid name for a node: ${JSON.stringify(name)}`);
    if (!isRecord(labels)) throw new Error('invalid labels');
    if (this.#stopping) throw new Error('the cluster is stopping');
    if (this.#nodes.has(name)) throw new Error(`node ${name} already exists`);
    const remote = new RemoteNode(channel, {
      alive: () => this.#tellWatcher({ node: name, type: 'alive', at: Date.now() }),
      lost: (reason) => this.#leave(name, node, reason),
    });
    const node: Node = { remote, joined: null };
    this.#nodes.set(name, node);
    const memoryMiB = await remote.ready;
    node.joined = { node: name, type: 'joined', at: Date.now(), labels, memoryMiB };
    this.#page({ t: 'node', event: node.joined });
    this.#tellWatcher(node.joined);
  }

  /** Lets a device go. Its pods are over, and the control plane puts others in their place. */
  remove(name: string): void {
    const node = this.#nodes.get(name);
    if (!node) return;
    node.remote.close('the cluster let this device go');
    this.#leave(name, node, 'it was removed');
  }

  #leave(name: string, node: Node, reason: string): void {
    if (this.#nodes.get(name) !== node) return;
    this.#nodes.delete(name);
    if (node.joined) {
      // Before the ends of its pods, or they would count as crashes.
      const event: NodeEvent = { node: name, type: 'left', at: Date.now(), reason };
      this.#page({ t: 'node', event });
      this.#tellWatcher(event);
    }
    for (const pod of [...this.#pods.values()]) if (pod.node === node.remote) this.#end(pod, 137, 'NodeLost');
  }

  kill(name: string): void {
    const pod = this.#pods.get(name);
    if (pod) this.#end(pod, 137, 'Killed');
  }

  /** The pod reports its own exit code when it ends in time. Asking again can only shorten the time. */
  stop(name: string, graceMs: number): void {
    const pod = this.#pods.get(name);
    if (!pod) return;
    // While the image is on its way nothing runs that could be left half done.
    if (!pod.process) return this.kill(name);
    const asked = pod.deadline !== Infinity;
    const deadline = performance.now() + graceMs;
    if (deadline < pod.deadline) {
      pod.deadline = deadline;
      clearTimeout(pod.killer);
      pod.killer = setTimeout(() => this.#end(pod, 137, 'Killed'), Math.min(graceMs, MAX_DELAY));
    }
    if (!asked) pod.send({ t: 'stop' });
  }

  /** The control plane is a static pod: nobody above it would bring it back. */
  async startControlPlane(): Promise<void> {
    await this.create(this.#controlPlane);
  }

  /**
   * Stops every pod. The control plane goes first, or it would report crashes.
   * Pods with a volume go last, because they store what the others finish.
   */
  async stopAll(graceMs: number): Promise<void> {
    this.#stopping = true;
    const rank = ({ spec }: Pod): number => (spec === this.#controlPlane ? 0 : spec.volume ? 2 : 1);
    for (const turn of [0, 1, 2]) {
      const pods = [...this.#pods.values()].filter((p) => rank(p) === turn);
      for (const p of pods) this.stop(p.name, graceMs);
      await Promise.all(pods.map((p) => p.ended.promise));
    }
    for (const { remote } of this.#nodes.values()) remote.close('the cluster stopped');
  }

  #fromPod(pod: Pod, m: PodToKernel): void {
    if (pod.dead) return;
    const at = Date.now();
    switch (m.t) {
      case 'dial':
      case 'closed':
        return this.#switch.handle(pod, m);
      case 'started':
        pod.startedAt = at;
        return this.#emit({ pod: pod.name, type: 'started', at });
      case 'log':
        return this.#emit({ pod: pod.name, type: 'log', at, stream: m.stream, line: m.line });
      case 'usage':
        return this.#emit({ pod: pod.name, type: 'usage', at, memoryBytes: m.bytes });
      case 'exited':
        return this.#end(pod, m.oom ? 137 : m.code, m.oom ? 'OOMKilled' : m.code === 0 ? 'Completed' : 'Error');
    }
    // The rest belongs to the control plane.
    if (pod.spec !== this.#controlPlane) return;
    switch (m.t) {
      case 'create':
        this.#createFrom(m.spec).then(
          () => pod.send({ t: 'created', call: m.call }),
          (err: unknown) => pod.send({ t: 'created', call: m.call, error: message(err) }),
        );
        return;
      case 'stop':
        return this.stop(m.pod, m.graceMs);
      case 'kill':
        return this.kill(m.pod);
      case 'endpoints':
        return this.#switch.setEndpoints(m.service, JSON.parse(m.pods) as string[]);
      case 'watch':
        this.#watcher = pod;
        // A control plane that came back must find the devices and the pods that kept running.
        for (const { joined } of this.#nodes.values()) if (joined) this.#tellWatcher(joined);
        for (const p of this.#pods.values()) {
          if (p !== pod && p.startedAt > 0) this.#tellWatcher({ pod: p.name, type: 'started', at: p.startedAt });
        }
        return;
    }
  }

  #end(pod: Pod, code: number, reason: NonNullable<PodEvent['reason']>): void {
    if (pod.dead) return;
    pod.dead = true;
    if (pod.node) pod.node.end(pod.uid);
    else pod.process?.end();
    clearTimeout(pod.killer);
    if (this.#pods.get(pod.name) === pod) this.#pods.delete(pod.name);
    this.#switch.drop(pod);
    if (this.#watcher === pod) this.#watcher = null;
    this.#emit({ pod: pod.name, type: 'exited', at: Date.now(), code, reason });
    pod.ended.resolve();
    if (pod.spec === this.#controlPlane) this.#restartControlPlane(pod);
  }

  #restartControlPlane(last: Pod): void {
    if (this.#stopping) return;
    if (last.startedAt > 0 && Date.now() - last.startedAt > STABLE) this.#restartDelay = RESTART_MIN;
    setTimeout(() => {
      this.startControlPlane().catch((err: unknown) => {
        this.#emit({ pod: this.#controlPlane.name, type: 'log', at: Date.now(), stream: 'stderr', line: message(err) });
        this.#restartControlPlane(last);
      });
    }, this.#restartDelay);
    this.#restartDelay = Math.min(this.#restartDelay * 2, RESTART_MAX);
  }

  async #createFrom(text: string): Promise<void> {
    await this.create(parseSpec(JSON.parse(text)));
  }

  #emit(event: PodEvent): void {
    this.#page({ t: 'event', event });
    this.#tellWatcher(event);
  }

  #tellWatcher(event: PodEvent | NodeEvent): void {
    this.#watcher?.send({ t: 'event', event: JSON.stringify(event) });
  }
}

function message(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

const toPage = (m: KernelToPage, transfer: Transferable[] = []): void => self.postMessage(m, { transfer });
let kernel: Kernel | undefined;

self.onmessage = ({ data: m }: MessageEvent<PageToKernel>) => {
  if (m.t === 'start') {
    start(m.controlPlane).then(
      () => toPage({ t: 'ready' }),
      (err: unknown) => toPage({ t: 'failed', error: message(err) }),
    );
    return;
  }
  if (!kernel) return;
  switch (m.t) {
    case 'kill':
      kernel.kill(m.pod);
      return toPage({ t: 'done', call: m.call });
    case 'stop':
      void kernel.stopAll(m.graceMs).then(() => toPage({ t: 'done', call: m.call }));
      return;
    case 'join':
      kernel.join(m.node, m.labels, m.via).then(
        () => toPage({ t: 'done', call: m.call }),
        (err: unknown) => toPage({ t: 'done', call: m.call, error: message(err) }),
      );
      return;
    case 'remove':
      kernel.remove(m.node);
      return toPage({ t: 'done', call: m.call });
    default:
      return kernel.net(kernel.page, m);
  }
};

/** How long to wait for the lock: after a reload the workers of the old page take a moment to end. */
const LOCK_PATIENCE = 10_000;

async function start(controlPlane: PodSpec): Promise<void> {
  // Volumes have one writer, so the origin runs one cluster at a time.
  await new Promise<void>((resolve, reject) => {
    navigator.locks
      .request('payments-cluster', { signal: AbortSignal.timeout(LOCK_PATIENCE) }, () => {
        resolve();
        return new Promise<never>(() => {}); // Held until this worker ends.
      })
      .catch(() => reject(new Error('the cluster is already running in another tab')));
  });
  const images = await Images.open(new URL('.', import.meta.url).href);
  kernel = new Kernel(images, controlPlane, toPage);
  await kernel.startControlPlane();
}
