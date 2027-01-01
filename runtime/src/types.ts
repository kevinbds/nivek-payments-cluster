// Types shared by the kernel, the pods and the page. See docs/contracts.md.

export interface PodConn {
  /** Data that arrived before bind is delivered right after it. */
  bind(ondata: (b: Uint8Array) => void, oncredit: (n: number) => void, onclose: (reset: boolean) => void): void;
  /** Takes ownership of the bytes and transfers the buffer. */
  send(b: Uint8Array): void;
  /** Tells the sender that n bytes were consumed. */
  credit(n: number): void;
  /** Half close: the peer reads the end of the stream and may keep sending. */
  closeWrite(): void;
  /** After this no callback fires. */
  close(): void;
}

export interface PodNet {
  dial(service: string, port: number): Promise<PodConn>;
  /** Returns an error text when the port is taken. */
  listen(port: number, onconn: (c: PodConn, from: string) => void): string | undefined;
  unlisten(port: number): void;
}

export interface PodSpec {
  name: string;
  image: string;
  args: string[];
  env: Record<string, string>;
  memoryMiB: number;
  volume?: { name: string; path: string };
  labels: Record<string, string>;
  /** The joined device where it runs. Missing means this browser. */
  node?: string;
  /**
   * The only services it may open connections to, as `service:port`. Without the
   * list there is no limit in this browser, and nothing is allowed on another device.
   */
  egress?: string[];
}

export interface PodEvent {
  pod: string;
  type: 'started' | 'exited' | 'log' | 'usage';
  at: number;
  code?: number;
  /** `NodeLost`: the device where it ran is gone. */
  reason?: 'Completed' | 'Error' | 'OOMKilled' | 'Killed' | 'NodeLost';
  stream?: 'stdout' | 'stderr';
  line?: string;
  memoryBytes?: number;
}

/** What happens to a device that lends its memory. */
export interface NodeEvent {
  node: string;
  type: 'joined' | 'alive' | 'left';
  at: number;
  labels?: Record<string, string>;
  memoryMiB?: number;
  /** Why it left. */
  reason?: string;
}

export interface PodHost {
  create(spec: string): Promise<void>;
  /** Asks the pod to stop, like SIGTERM, and kills it when the grace period ends first. */
  stop(pod: string, graceMs: number): void;
  kill(pod: string): void;
  endpoints(service: string, pods: string): void;
  watch(cb: (event: string) => void): void;
}

/** What a JavaScript image receives. The module exports `run` with this shape. */
export interface JsPodContext {
  pod: PodSpec;
  net: PodNet;
  /**
   * Aborts when the pod is asked to stop. An image that uses it ends by itself:
   * `run` returns when the work in progress is done. One that never touches it
   * is ended at once, as a process without a handler for SIGTERM.
   */
  readonly stopping: AbortSignal;
  log(line: string): void;
  /** Absolute URL of a file published next to the image. Fails for a file that was split. */
  asset(path: string): string;
  /** The same file as a response, joined again when the build had to split it. */
  fetchAsset(path: string): Promise<Response>;
}

export type JsPodMain = (ctx: JsPodContext) => Promise<void>;

/** dist/images/index.json, written by scripts/build.mjs. Paths are relative to dist/images/. */
export type ImageIndex = Record<string, GoImage | JsImage>;

/** A file cut in pieces, because static hosts limit the size of each file. */
export interface SplitFile {
  size: number;
  sha256: string;
  parts: string[];
}

export interface GoImage extends SplitFile {
  kind: 'go';
}

export interface JsImage {
  kind: 'js';
  entry: string;
  sha256: string;
  assets: Record<string, SplitFile>;
}
