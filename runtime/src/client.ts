// What a page uses to run a cluster.

import { listenForScores } from './scoring.ts';
import { request } from './http.ts';
import { Network } from './net.ts';
import type { KernelToPage, PageToKernel } from './protocol.ts';
import type { PodEvent, PodSpec } from './types.ts';

export type { PodEvent, PodSpec } from './types.ts';

export type RiskSignals = [number, number, number, number, number, number, number, number, number];

export interface RiskResult {
  score: number;
  reasons: string[];
  decision: 'approve' | 'decline';
}

export interface ScoreTask {
  paymentId: string;
  deviceId: string;
  attemptId: string;
  signals: RiskSignals;
}

export interface ScoreEvent {
  paymentId: string;
  attemptId: string;
  outcome: 'accepted' | 'invalid' | 'timeout' | 'local' | 'late';
}

export interface ClusterOptions {
  /** Only synthetic device ids starting with this nonempty prefix can call score. */
  scoreDevicePrefix?: string;
  /** Return null for local scoring. Never send paymentId or deviceId to another device. */
  score?: (task: ScoreTask, signal: AbortSignal) => Promise<RiskResult | null> | RiskResult | null;
  /** Time to answer the page request. Default 3500 ms, range 100..6000 ms. */
  scoreTimeoutMs?: number;
  /** Accepted means the image has already checked the answer against its built-in model. */
  onscore?: (event: ScoreEvent) => void;
  /** Directory with the output of `npm run build`. Must be on the origin of the page. */
  baseUrl: string;
  /** YAML documents to apply after the control plane starts. Empty keeps the state of the last visit. */
  manifests: string;
  /** Changes to the pod that runs the control plane. */
  controlPlane?: Partial<PodSpec>;
  /** Sees every event, including the ones before `start` resolves. */
  onpod?: (event: PodEvent) => void;
  /** Gives up a start: everything that runs ends and `start` rejects with the reason. Nothing happens once it resolved. */
  signal?: AbortSignal;
}

const CONTROL_PLANE: PodSpec = {
  name: 'control-plane',
  image: 'payments-cluster',
  args: ['control-plane'],
  env: {},
  memoryMiB: 128,
  volume: { name: 'control-plane', path: '/data' },
  labels: { app: 'control-plane' },
};

/** Fired as `pod` for everything that happens to a pod, log lines included. `error` means that the kernel broke. */
export type ClusterEvent = CustomEvent<PodEvent>;

interface ClusterEvents {
  pod: ClusterEvent;
  error: ErrorEvent;
}

export interface Cluster {
  addEventListener<T extends keyof ClusterEvents>(type: T, listener: (event: ClusterEvents[T]) => void, options?: boolean | AddEventListenerOptions): void;
  addEventListener(type: string, listener: EventListenerOrEventListenerObject | null, options?: boolean | AddEventListenerOptions): void;
  removeEventListener<T extends keyof ClusterEvents>(type: T, listener: (event: ClusterEvents[T]) => void, options?: boolean | EventListenerOptions): void;
  removeEventListener(type: string, listener: EventListenerOrEventListenerObject | null, options?: boolean | EventListenerOptions): void;
}

export class Cluster extends EventTarget {
  static readonly supportsScoring = true;
  readonly #scoring = new AbortController();
  readonly #options: Pick<ClusterOptions, 'score' | 'onscore' | 'scoreTimeoutMs'>;
  readonly #kernel: Worker;
  readonly #network: Network;
  readonly #calls = new Map<number, (error?: string) => void>();
  readonly #started = Promise.withResolvers<void>();
  #called = 0;
  #stopped: Promise<void> | null = null;

  private constructor(baseUrl: string, { score, onscore, scoreTimeoutMs }: ClusterOptions) {
    super();
    this.#options = { score, onscore, scoreTimeoutMs };
    this.#kernel = new Worker(new URL(`kernel.js?v=${BUILD}`, baseUrl), { type: 'module', name: 'kernel' });
    this.#network = new Network('page', (m, transfer) => this.#send(m, transfer));
    this.#kernel.onmessage = (e: MessageEvent<KernelToPage>) => this.#receive(e.data);
    this.#kernel.onerror = (e) => {
      this.#scoring.abort();
      const error = new Error(e.message || 'the kernel worker could not start');
      this.#started.reject(error);
      this.dispatchEvent(new ErrorEvent('error', { message: error.message, error }));
    };
  }

  /** Resolves when the control plane answers and accepted the manifests. */
  static async start(options: ClusterOptions): Promise<Cluster> {
    const { onpod, signal } = options;
    signal?.throwIfAborted();
    const baseUrl = new URL(options.baseUrl, document.baseURI);
    if (!baseUrl.pathname.endsWith('/')) baseUrl.pathname += '/';
    const scorePrefix = options.score ? options.scoreDevicePrefix : undefined;
    if (options.score && !scorePrefix?.trim()) throw new Error('score needs a nonempty scoreDevicePrefix');
    const ms = options.scoreTimeoutMs ?? 3500;
    if (!Number.isInteger(ms) || ms < 100 || ms > 6000) throw new Error('scoreTimeoutMs must be an integer from 100 to 6000');
    const cluster = new Cluster(baseUrl.href, options);
    if (onpod) cluster.addEventListener('pod', (e) => onpod(e.detail));
    const onabort = (): void => cluster.#started.reject(signal?.reason);
    signal?.addEventListener('abort', onabort);
    try {
      cluster.#send({ t: 'start', uid: 'page', scorePrefix, controlPlane: { ...CONTROL_PLANE, ...options.controlPlane } });
      await cluster.#started.promise;
      await cluster.#ready(signal);
      if (options.manifests.trim() !== '') {
        const res = await cluster.fetch('control-plane', '/api/manifests', {
          method: 'PUT',
          headers: { 'content-type': 'application/yaml' },
          body: options.manifests,
          signal: signal ?? null,
        });
        if (!res.ok) throw new Error(`manifests refused: ${await res.text()}`);
        await res.body?.cancel();
      }
      return cluster;
    } catch (err) {
      // Takes the pods with it and frees the lock, so another start can follow at once.
      cluster.#scoring.abort();
      cluster.#kernel.terminate();
      throw err;
    } finally {
      signal?.removeEventListener('abort', onabort);
    }
  }

  /** Real HTTP/1.1 to a pod of the service, on port 8080 unless the name says another (`telemetry:4318`). */
  fetch(service: string, path: string, init: RequestInit = {}): Promise<Response> {
    if (this.#stopped) return Promise.reject(new Error('the cluster was asked to stop'));
    const { method, headers, body, signal } = init;
    return request(this.#network, service, path, {
      ...(method !== undefined && { method }),
      ...(headers !== undefined && { headers }),
      body: body ?? null,
      signal: signal ?? null,
    });
  }

  /** Ends a pod with no warning, like SIGKILL. */
  kill(pod: string): Promise<void> {
    if (this.#stopped) return Promise.reject(new Error('the cluster was asked to stop'));
    return this.#call((call) => ({ t: 'kill', call, pod }));
  }

  /**
   * Asks every pod to stop and kills the ones that take longer than the grace
   * period: first the control plane, then the pods without a volume, then the
   * rest. Volumes stay. The browser takes back the memory when it resolves.
   */
  stop(graceMs = 5_000): Promise<void> {
    this.#scoring.abort();
    this.#stopped ??= this.#call((call) => ({ t: 'stop', call, graceMs })).then(() => this.#kernel.terminate());
    return this.#stopped;
  }

  async #ready(signal?: AbortSignal): Promise<void> {
    let last: unknown;
    const deadline = AbortSignal.timeout(60_000);
    const either = signal ? AbortSignal.any([signal, deadline]) : deadline;
    while (!deadline.aborted) {
      try {
        const res = await this.fetch('control-plane', '/readyz', { signal: either });
        last = new Error(`${res.status} ${await res.text()}`);
        if (res.ok) return;
      } catch (err) {
        last = err;
      }
      signal?.throwIfAborted();
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    throw new Error('the control plane did not become ready', { cause: last });
  }

  #call(m: (call: number) => PageToKernel): Promise<void> {
    const call = ++this.#called;
    return new Promise((resolve, reject) => {
      this.#calls.set(call, (error) => (error === undefined ? resolve() : reject(new Error(error))));
      this.#send(m(call));
    });
  }

  #send(m: PageToKernel, transfer: Transferable[] = []): void {
    this.#kernel.postMessage(m, transfer);
  }

  #receive(m: KernelToPage): void {
    switch (m.t) {
      case 'scoring':
        return listenForScores(m.port, this.#options, this.#scoring.signal);
      case 'ready':
        return this.#started.resolve();
      case 'failed':
        return this.#started.reject(new Error(m.error));
      case 'done':
        this.#calls.get(m.call)?.(m.error);
        this.#calls.delete(m.call);
        return;
      case 'event':
        this.dispatchEvent(new CustomEvent('pod', { detail: m.event }));
        return;
      default:
        return this.#network.handle(m);
    }
  }
}
