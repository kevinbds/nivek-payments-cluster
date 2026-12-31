// What runs inside the worker of a pod: it gives the program a network, files,
// standard output and a way to die.

import { FileSystem, nodeFs, type Output } from './fs.ts';
import { joined } from './images.ts';
import { type Limiter, limitGlobals } from './limits.ts';
import { Network } from './net.ts';
import { openVolume } from './opfs.ts';
import type { Download, KernelToPod, PodToKernel, Program } from './protocol.ts';
import type { JsPodContext, JsPodMain, PodHost, PodNet, PodSpec } from './types.ts';
import { MEMORY, PAGES_PER_MIB } from './wasm.ts';

/** wasm_exec.js of the Go toolchain defines this class. */
interface GoProgram {
  argv: string[];
  env: Record<string, string>;
  exit: (code: number) => void;
  importObject: WebAssembly.Imports;
  run(instance: WebAssembly.Instance): Promise<void>;
}

declare global {
  var podnet: PodNet;
  var podhost: PodHost | undefined;
  /** Set by a program that wants to end by itself when it is asked to stop. */
  var onpodstop: (() => void) | undefined;
  var Go: new () => GoProgram;
}

/** Long lines are cut, as container runtimes do. */
const MAX_LINE = 16 << 10;

const post = (m: PodToKernel, transfer: Transferable[] = []): void => self.postMessage(m, { transfer });
let network: Network | undefined;
let host: Host | null = null;
let exiting = false;

// Not `onmessage`: an image may set it.
self.addEventListener('message', ({ data: m }: MessageEvent<KernelToPod>) => {
  switch (m.t) {
    case 'boot':
      network = new Network(m.uid, post);
      globalThis.podnet = network;
      if (m.host) globalThis.podhost = host = new Host();
      main(m.spec, m.program, m.scoring).catch(crash);
      return;
    case 'stop':
      return stop();
    case 'created':
      return host?.created(m.call, m.error);
    case 'event':
      return host?.event(m.event);
    default:
      return network?.handle(m);
  }
});

// A trap or an exception in a callback ends the program, as it does in Node.
// preventDefault keeps the kernel from hearing about it twice.
self.addEventListener('error', (e) => {
  e.preventDefault();
  crash(e.error ?? e.message);
});
self.addEventListener('unhandledrejection', (e) => {
  e.preventDefault();
  crash(e.reason);
});

async function main(spec: PodSpec, program: Program, scoring?: JsPodContext['scoring']): Promise<void> {
  if (program.kind === 'js') return runJs(spec, program, scoring);
  return runGo(spec, program);
}

/** 128 + SIGTERM: what a shell reports for a process that has no handler for it. */
const TERMINATED = 143;

function stop(): void {
  if (globalThis.onpodstop) globalThis.onpodstop();
  else exit(TERMINATED);
}

// ---- output

class Lines {
  readonly #stream: 'stdout' | 'stderr';
  readonly #decoder = new TextDecoder();
  #rest = '';

  constructor(stream: 'stdout' | 'stderr') {
    this.#stream = stream;
  }

  write(bytes: Uint8Array): void {
    const lines = (this.#rest + this.#decoder.decode(bytes, { stream: true })).split('\n');
    this.#rest = lines.pop() ?? '';
    for (const l of lines) this.line(l);
    while (this.#rest.length > MAX_LINE) {
      this.line(this.#rest.slice(0, MAX_LINE));
      this.#rest = this.#rest.slice(MAX_LINE);
    }
  }

  line(text: string): void {
    for (let at = 0; at === 0 || at < text.length; at += MAX_LINE) post({ t: 'log', stream: this.#stream, line: text.slice(at, at + MAX_LINE) });
  }

  flush(): void {
    if (this.#rest) this.line(this.#rest);
    this.#rest = '';
  }
}

const out = { stdout: new Lines('stdout'), stderr: new Lines('stderr') };

function exit(code: number, oom = false): void {
  if (exiting) return;
  exiting = true;
  out.stdout.flush();
  out.stderr.flush();
  reportUsage();
  network?.close();
  // The kernel terminates this worker, which also gives the volume back.
  post({ t: 'exited', code, oom });
}

function crash(reason: unknown): void {
  if (exiting) return;
  const text = reason instanceof Error ? (reason.stack ?? String(reason)) : String(reason);
  for (const l of text.split('\n')) out.stderr.line(l);
  exit(1, limiter?.refused === true || /out of memory|cannot allocate memory/i.test(text));
}

// ---- memory

const USAGE_INTERVAL = 1000;
let memoryBytes: () => number = () => 0;
let limiter: Limiter | null = null;
let reported = 0;

function reportUsage(): void {
  const bytes = memoryBytes();
  if (bytes === reported) return;
  reported = bytes;
  post({ t: 'usage', bytes });
}

function watchUsage(read: () => number): void {
  memoryBytes = read;
  reportUsage();
  setInterval(reportUsage, USAGE_INTERVAL);
}

// ---- Go

async function runGo(spec: PodSpec, { module, pages }: Program & { kind: 'go' }): Promise<void> {
  const files = new FileSystem();
  if (spec.volume) files.mount(spec.volume.path, await openVolume(spec.volume.name, (m) => out.stderr.line(m)));

  let oom = false;
  /** The line that the runtime is printing. It comes in pieces. */
  let printing = '';
  const output: Output = (stream, bytes, runtime) => {
    // Only the runtime prints through this door, so a log line cannot fake it.
    if (runtime && !oom) {
      const lines = (printing + new TextDecoder().decode(bytes)).split('\n');
      // The reason comes first. The stack of every goroutine follows, and in a server that is long.
      oom = lines.some((l) => /^fatal error: .*(out of memory|cannot allocate memory)/.test(l));
      printing = lines.at(-1)?.slice(0, MAX_LINE) ?? '';
    }
    out[stream].write(bytes);
  };
  // Set before wasm_exec.js loads, which otherwise installs versions that always fail.
  Object.assign(globalThis, {
    fs: nodeFs(files, output),
    path: { resolve: (...parts: string[]) => '/' + files.resolve(parts.join('/')).join('/') },
    process: {
      pid: 1,
      ppid: 0,
      getuid: () => 0,
      getgid: () => 0,
      geteuid: () => 0,
      getegid: () => 0,
      getgroups: () => [],
      umask: () => 0o022,
      cwd: () => files.cwd(),
      chdir: (dir: string) => files.chdir(dir),
    },
  });

  await import(new URL(`wasm_exec.js?v=${BUILD}`, import.meta.url).href);
  const go = new Go();
  go.argv = [spec.image, ...spec.args];
  go.env = {
    HOME: '/',
    POD_NAME: spec.name,
    // Go does not see the limit of the wasm memory. Without this it would grow
    // until it dies instead of collecting garbage more often.
    GOMEMLIMIT: `${Math.floor(spec.memoryMiB * 0.8)}MiB`,
    ...spec.env,
  };
  let code = 0;
  go.exit = (c) => (code = c);
  let memory: WebAssembly.Memory;
  let instance: WebAssembly.Instance;
  try {
    memory = new WebAssembly.Memory({ initial: pages, maximum: spec.memoryMiB * PAGES_PER_MIB });
    instance = await WebAssembly.instantiate(module, { ...go.importObject, [MEMORY.module]: { [MEMORY.name]: memory } });
  } catch (err) {
    out.stderr.line(String(err));
    return exit(1, err instanceof RangeError);
  }
  post({ t: 'started' });
  watchUsage(() => memory.buffer.byteLength);
  await go.run(instance);
  exit(code, code === 2 && oom);
}

// ---- JavaScript

async function runJs(spec: PodSpec, program: Program & { kind: 'js' }, scoring?: JsPodContext['scoring']): Promise<void> {
  const text = (values: unknown[]): string => values.map(show).join(' ');
  for (const level of ['log', 'info', 'debug'] as const) console[level] = (...v: unknown[]) => print('stdout', text(v));
  for (const level of ['warn', 'error'] as const) console[level] = (...v: unknown[]) => print('stderr', text(v));

  const limits = (limiter = limitGlobals(spec.memoryMiB));
  const file = (path: string): Download => {
    const found = program.assets[path];
    if (!found) throw new Error(`image ${spec.image} has no asset ${JSON.stringify(path)}`);
    return found;
  };
  let stopping: AbortSignal | undefined;
  const ctx: JsPodContext = {
    pod: spec,
    scoring,
    net: globalThis.podnet,
    get stopping() {
      if (!stopping) {
        const asked = new AbortController();
        stopping = asked.signal;
        globalThis.onpodstop = () => asked.abort(new Error('the pod is stopping'));
      }
      return stopping;
    },
    log: (line) => print('stdout', line),
    asset: (path) => {
      const [url, ...more] = file(path).urls;
      if (url === undefined || more.length > 0) throw new Error(`asset ${path} is split: use fetchAsset`);
      return url;
    },
    fetchAsset: async (path) => {
      const type = path.endsWith('.wasm') ? 'application/wasm' : 'application/octet-stream';
      return new Response(joined(file(path)), { headers: { 'content-type': type } });
    },
  };
  const image = (await import(program.entry)) as { run?: JsPodMain };
  if (typeof image.run !== 'function') throw new Error(`image ${spec.image} does not export run`);
  post({ t: 'started' });
  watchUsage(() => limits.bytes);
  await image.run(ctx);
  exit(0);
}

function print(stream: 'stdout' | 'stderr', text: string): void {
  for (const l of text.split('\n')) out[stream].line(l);
}

function show(value: unknown): string {
  if (typeof value === 'string') return value;
  if (value instanceof Error) return value.stack ?? String(value);
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return String(value);
  }
}

// ---- kernel API of the control plane

class Host implements PodHost {
  readonly #calls = new Map<number, { resolve: () => void; reject: (err: Error) => void }>();
  #called = 0;
  #watcher: ((event: string) => void) | null = null;

  create(spec: string): Promise<void> {
    const call = ++this.#called;
    return new Promise((resolve, reject) => {
      this.#calls.set(call, { resolve, reject });
      post({ t: 'create', call, spec });
    });
  }

  stop(pod: string, graceMs: number): void {
    post({ t: 'stop', pod, graceMs });
  }

  kill(pod: string): void {
    post({ t: 'kill', pod });
  }

  endpoints(service: string, pods: string): void {
    post({ t: 'endpoints', service, pods });
  }

  watch(cb: (event: string) => void): void {
    this.#watcher = cb;
    post({ t: 'watch' });
  }

  created(call: number, error?: string): void {
    const waiting = this.#calls.get(call);
    this.#calls.delete(call);
    if (error === undefined) waiting?.resolve();
    else waiting?.reject(new Error(error));
  }

  event(event: string): void {
    this.#watcher?.(event);
  }
}
