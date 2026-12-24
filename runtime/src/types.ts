// Types shared by the kernel, the pods and the page. See docs/contracts.md.

export interface PodConn {
  /** Data that arrived before bind is delivered right after it. */
  bind(ondata: (b: Uint8Array) => void, oncredit: (n: number) => void, onclose: (reset: boolean) => void): void;
  /** Takes ownership of the bytes and transfers the buffer. */
  send(b: Uint8Array): void;
  /** Tells the sender that n bytes were consumed. */
  credit(n: number): void;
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
}

export interface PodEvent {
  pod: string;
  type: 'started' | 'exited' | 'log' | 'usage';
  at: number;
  code?: number;
  reason?: 'Completed' | 'Error' | 'OOMKilled' | 'Killed';
  stream?: 'stdout' | 'stderr';
  line?: string;
  memoryBytes?: number;
}

export interface PodHost {
  create(spec: string): Promise<void>;
  kill(pod: string): void;
  endpoints(service: string, pods: string): void;
  watch(cb: (event: string) => void): void;
}

/** What a JavaScript image receives. The module exports `run` with this shape. */
export interface JsPodContext {
  pod: PodSpec;
  net: PodNet;
  log(line: string): void;
  /** Absolute URL of a file published next to the image. */
  asset(path: string): string;
}

export type JsPodMain = (ctx: JsPodContext) => Promise<void>;
