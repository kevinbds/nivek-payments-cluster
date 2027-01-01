// The side of a device that lends its memory: it starts the pods that the
// cluster sends and passes their connections on. Named after the program that
// does the same on a real node.
//
// Whoever invited this device is also a stranger to it. It runs only images that
// its own site publishes and that its page agreed to, within the memory that it
// offered, and never a pod with a volume: that would open the private storage of
// this browser.

import { Images } from './images.ts';
import { type Control, Mux, Violation } from './mux.ts';
import { HEARTBEAT, PROTOCOL, shortLine } from './node.ts';
import type { KernelToPod, PodToKernel } from './protocol.ts';
import { parseSpec } from './spec.ts';
import type { PodEvent, PodSpec } from './types.ts';

/** The cluster answers the introduction at once, unless it is not there. */
const WELCOME_PATIENCE = 15_000;
/**
 * Each pod costs the browser more than the memory of its program, and the limit of memory does not see that.
 * The five services that may move and `telemetry` are six. The rest is for a pod that arrives before the old one is gone.
 */
export const MAX_PODS = 8;

export interface KubeletOptions {
  /** Directory with the output of `npm run build`. Must be on the origin of the page, and the same build that the cluster runs. */
  baseUrl: string;
  /** This end of whatever joins the two devices. See docs/nodes.md. */
  channel: MessagePort;
  /** What the pods may use here, all together. */
  memoryMiB: number;
  /** The images that this device agrees to run. */
  images: string[];
  /** Sees every event of the pods of this device. */
  onpod?: (event: PodEvent) => void;
}

interface Running {
  spec: PodSpec;
  /** Null while the image is being downloaded and compiled. */
  worker: Worker | null;
}

/** Fired once as `end` when the device no longer belongs to the cluster, with the reason. */
export type KubeletEnd = CustomEvent<string>;

export class Kubelet extends EventTarget {
  readonly #options: KubeletOptions;
  readonly #base: string;
  readonly #images: Images;
  readonly #mux: Mux;
  readonly #pods = new Map<string, Running>();
  readonly #welcome = Promise.withResolvers<void>();
  #heart: ReturnType<typeof setInterval> | undefined;
  #over = false;

  private constructor(options: KubeletOptions, base: string, images: Images) {
    super();
    const { channel } = options;
    this.#options = options;
    this.#base = base;
    this.#images = images;
    this.#mux = new Mux({
      side: 'node',
      send: (frame) => channel.postMessage(frame, [frame.buffer]),
      control: (m, via) => this.#control(m, via),
    });
    channel.onmessage = ({ data }: MessageEvent<unknown>) => {
      try {
        this.#mux.receive(data);
      } catch (err) {
        if (!(err instanceof Violation)) throw err;
        this.#finish(`the cluster sent ${err.message}`);
      }
    };
  }

  /** Joins the cluster at the other end of the channel. Resolves when it accepted this device. */
  static async start(options: KubeletOptions): Promise<Kubelet> {
    const base = new URL(options.baseUrl, document.baseURI);
    if (!base.pathname.endsWith('/')) base.pathname += '/';
    const kubelet = new Kubelet(options, base.href, await Images.open(base.href));
    await kubelet.#join();
    return kubelet;
  }

  /** Names of the pods that run here, or are on their way. */
  get pods(): string[] {
    return [...this.#pods.values()].map(({ spec }) => spec.name);
  }

  /** Says goodbye and ends the pods. The cluster starts them again somewhere else. */
  stop(): void {
    this.#tell({ t: 'goodbye' });
    this.#finish('this device left');
  }

  /** Ends everything with no word to anybody, as when the power goes out. */
  unplug(): void {
    this.#finish('the power went out');
  }

  async #join(): Promise<void> {
    const timer = setTimeout(() => this.#finish('the cluster does not answer'), WELCOME_PATIENCE);
    this.#tell({ t: 'hello', protocol: PROTOCOL, build: BUILD, memoryMiB: this.#options.memoryMiB });
    try {
      await this.#welcome.promise;
    } finally {
      clearTimeout(timer);
    }
    this.#heart = setInterval(() => this.#tell({ t: 'alive' }), HEARTBEAT);
  }

  #finish(reason: string): void {
    if (this.#over) return;
    this.#over = true;
    clearInterval(this.#heart);
    for (const { worker } of this.#pods.values()) worker?.terminate();
    this.#pods.clear();
    this.#mux.close();
    this.#options.channel.onmessage = null;
    // Later, so that a goodbye gets out.
    setTimeout(() => this.#options.channel.close());
    this.#welcome.reject(new Error(reason));
    this.#welcome.promise.catch(() => {});
    this.dispatchEvent(new CustomEvent('end', { detail: reason }));
  }

  #tell<T extends Control>(m: T, via?: MessagePort): void {
    this.#mux.tell(m, via);
  }

  #control(m: Record<string, unknown>, via: MessagePort | null): void {
    const { t, pod: uid } = m;
    if (t === 'welcome') return this.#welcome.resolve();
    if (t === 'goodbye') return this.#finish(typeof m.reason === 'string' ? m.reason : 'the cluster ended');
    if (typeof uid !== 'string') throw new Violation(`a message ${JSON.stringify(t)} about no pod`);
    if (t === 'boot') {
      // Every pod has its own uid. A second one would take the place of the first, whose worker nobody would count or end.
      if (this.#pods.has(uid)) throw new Violation(`a second boot of the pod ${JSON.stringify(uid)}`);
      return void this.#boot(uid, m.spec, m.image);
    }
    const pod = this.#pods.get(uid);
    if (!pod) return void via?.close();
    if (t === 'kill') return this.#end(uid);
    this.#post(uid, pod, understand(m, via));
  }

  #post(uid: string, { worker }: Running, m: KernelToPod): void {
    worker?.postMessage(m, m.t === 'conn' ? [m.via] : []);
    if (m.t === 'reset') this.#mux.end(uid, m.id);
  }

  async #boot(uid: string, text: unknown, image: unknown): Promise<void> {
    let pod: Running | undefined;
    try {
      const spec = this.#accept(parseSpec(text), image);
      this.#pods.set(uid, (pod = { spec, worker: null }));
      const program = await this.#images.program(spec);
      if (this.#pods.get(uid) !== pod) return; // ended meanwhile, and the cluster knows
      const worker = new Worker(new URL(`pod.js?v=${BUILD}`, this.#base), { type: 'module', name: spec.name });
      pod.worker = worker;
      worker.onmessage = ({ data }: MessageEvent<PodToKernel>) => this.#hear(uid, spec.name, data);
      worker.onerror = (e) => {
        e.preventDefault();
        this.#hear(uid, spec.name, { t: 'log', stream: 'stderr', line: e.message || 'the worker could not start' });
        this.#hear(uid, spec.name, { t: 'exited', code: 1, oom: false });
      };
      this.#tell({ t: 'created', pod: uid });
      worker.postMessage({ t: 'boot', uid, spec, program, host: false } satisfies KernelToPod);
    } catch (err) {
      if (pod && this.#pods.get(uid) !== pod) return;
      this.#pods.delete(uid);
      this.#tell({ t: 'created', pod: uid, error: err instanceof Error ? err.message : String(err) });
    }
  }

  /** Refuses what this device did not agree to. */
  #accept(spec: PodSpec, image: unknown): PodSpec {
    const { images, memoryMiB } = this.#options;
    if (spec.volume) throw new Error('this device runs no pod with a volume');
    if (!images.includes(spec.image)) throw new Error(`this device did not agree to run ${JSON.stringify(spec.image)}`);
    if (image !== this.#images.identity(spec.image)) throw new Error(`the image ${spec.image} is not the same on both devices: load the same version of the page`);
    if (this.#pods.size >= MAX_PODS) throw new Error(`this device already has ${MAX_PODS} pods, which is the most it runs`);
    const used = [...this.#pods.values()].reduce((n, { spec }) => n + spec.memoryMiB, 0);
    if (used + spec.memoryMiB > memoryMiB) throw new Error(`this device has ${memoryMiB - used} of ${memoryMiB} MiB left`);
    return spec;
  }

  #hear(uid: string, name: string, m: PodToKernel): void {
    if (!this.#pods.has(uid)) return;
    const at = Date.now();
    switch (m.t) {
      case 'dial': {
        const { via, ...rest } = m;
        return this.#tell({ ...rest, pod: uid }, via);
      }
      case 'started':
      case 'closed':
      case 'usage':
        this.#tell({ ...m, pod: uid });
        if (m.t === 'started') this.#emit({ pod: name, type: 'started', at });
        if (m.t === 'usage') this.#emit({ pod: name, type: 'usage', at, memoryBytes: m.bytes });
        return;
      case 'log': {
        const line = shortLine(m.line);
        this.#tell({ ...m, line, pod: uid });
        return this.#emit({ pod: name, type: 'log', at, stream: m.stream, line });
      }
      case 'exited': {
        const code = m.code & 255;
        this.#tell({ ...m, code, pod: uid });
        this.#end(uid);
        return this.#emit({ pod: name, type: 'exited', at, code: m.oom ? 137 : code, reason: m.oom ? 'OOMKilled' : code === 0 ? 'Completed' : 'Error' });
      }
      // Nothing else makes sense away from the control plane.
    }
  }

  #end(uid: string): void {
    const pod = this.#pods.get(uid);
    this.#pods.delete(uid);
    this.#mux.endAll(uid);
    pod?.worker?.terminate();
  }

  #emit(event: PodEvent): void {
    this.#options.onpod?.(event);
  }
}

/** What the kernel may say to a pod, rebuilt field by field. */
function understand(m: Record<string, unknown>, via: MessagePort | null): KernelToPod {
  const { t, id, port, from } = m;
  if (t === 'stop' && !via) return { t };
  if (t === 'reset' && !via && typeof id === 'string') return { t, id };
  if (t === 'conn' && via && typeof id === 'string' && typeof port === 'number' && typeof from === 'string') return { t, id, port, from, via };
  throw new Violation(`a message ${JSON.stringify(t)} that makes no sense`);
}
