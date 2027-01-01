// The Postgres session. PGlite is Postgres compiled to WebAssembly in single
// user mode: one backend, no postmaster, no background processes.

import { PGlite } from '@electric-sql/pglite';
import type { PgData } from './pgdata.ts';
import { concat, messages, query, startup } from './protocol.ts';

/** Exit status PGlite uses for the longjmp of an ordinary SQL error. */
const LONGJMP = 100;
/** Lines of its log that go into the message of a crash. */
const SAID = 3;

const settings: Record<string, string> = {
  search_path: 'public',
  exit_on_error: 'false',
  shared_buffers: '16MB',
  // The memory of a WebAssembly instance never shrinks, so one big sort would stay forever.
  work_mem: '2MB',
  maintenance_work_mem: '16MB',
  // The smallest value Postgres accepts. It measures its own stack, but the one of the
  // browser, about 500 KB in a worker, may be full first, and that ends the whole server.
  max_stack_depth: '100kB',
  // Our filesystem implements fsync and not fdatasync.
  fsync: 'on',
  wal_sync_method: 'fsync',
  synchronous_commit: 'on',
  // The image has segments of 1 MB.
  min_wal_size: '4MB',
  // There is no other process to run any of these.
  autovacuum: 'off',
  io_method: 'sync',
  max_worker_processes: '0',
  max_parallel_workers: '0',
  max_parallel_workers_per_gather: '0',
  max_parallel_maintenance_workers: '0',
  log_checkpoints: 'false',
};

export interface EngineAssets {
  wasm: WebAssembly.Module;
  bundle: Blob;
}

/** Postgres stopped working. Only a new process can help, and the volume is safe. */
export class EngineCrash extends Error {
  /** `said` is what Postgres wrote to its log. */
  constructor(cause: unknown, said: string[] = []) {
    // An exit of Emscripten has a message and is not an Error.
    const why = (cause as { message?: string } | null)?.message ?? String(cause);
    super(`postgres crashed: ${[why, ...said].join('; ')}`, { cause });
    this.name = 'EngineCrash';
  }
}

export class Engine {
  /** ParameterStatus messages of a new session. */
  readonly parameters: Uint8Array[];
  readonly #db: PGlite;
  /** The end of the log of Postgres, from the current call only. */
  readonly #said: string[];
  #crash: EngineCrash | null = null;

  private constructor(db: PGlite, parameters: Uint8Array[], said: string[]) {
    this.#db = db;
    this.parameters = parameters;
    this.#said = said;
  }

  static async start(files: PgData, assets?: EngineAssets, overrides: Record<string, string> = {}): Promise<Engine> {
    const said: string[] = [];
    const db = await PGlite.create({
      fs: files,
      onStderr: (line) => {
        // Not the lines with the statement and its values.
        const [text] = /\b(WARNING|ERROR|LOG|FATAL|PANIC): .*/.exec(line) ?? [];
        if (text && said.push(text) > SAID) said.shift();
        return false;
      },
      startParams: ['--single', '-O', '-j', ...Object.entries({ ...settings, ...overrides }).flatMap(([k, v]) => ['-c', `${k}=${v}`])],
      // The data directory always exists, but PGlite downloads initdb anyway unless it gets a module.
      ...(assets && { pgliteWasmModule: assets.wasm, fsBundle: assets.bundle, initdbWasmModule: new WebAssembly.Module(EMPTY_MODULE) }),
    }).catch((err: unknown) => {
      throw new EngineCrash(err, said);
    });
    const engine = new Engine(db, [], said);
    engine.#watch();
    const hello = await engine.run(startup({ user: 'postgres', database: 'postgres' }));
    for (const m of messages(hello)) if (m.type === 'S') engine.parameters.push(m.bytes.slice());
    return engine;
  }

  /**
   * Runs complete frontend messages and returns everything Postgres answered.
   * It blocks the thread until they finish: nothing can interrupt a query.
   */
  async run(input: Uint8Array): Promise<Uint8Array> {
    if (this.#crash) throw this.#crash;
    this.#said.length = 0;
    const out: Uint8Array[] = [];
    try {
      // The plain execProtocolRaw keeps a parsed copy of every answer forever.
      await this.#db.execProtocolRawStream(input, { syncToFs: false, onRawData: (b) => void out.push(b.slice()) });
    } catch (err) {
      throw this.#crash ?? this.#failed(err);
    }
    if (this.#crash) throw this.#crash;
    return concat(out);
  }

  /** `run` for who cannot wait for a promise. */
  runNow(input: Uint8Array): Uint8Array {
    if (this.#crash) throw this.#crash;
    this.#said.length = 0;
    let out: Uint8Array;
    try {
      out = this.#db.execProtocolRawSync(input);
    } catch (err) {
      throw this.#crash ?? this.#failed(err);
    }
    if (this.#crash) throw this.#crash;
    return out;
  }

  /** Runs statements that must not fail, such as maintenance. */
  async command(sql: string): Promise<string[][]> {
    const rows: string[][] = [];
    for (const m of messages(await this.run(query(sql)))) {
      if (m.type === 'E') throw new Error(`${sql}: ${m.fields().M ?? 'failed'}`);
      if (m.type === 'D') rows.push(m.row());
    }
    return rows;
  }

  memoryBytes(): number {
    return this.#db.Module.HEAPU8.length;
  }

  async close(): Promise<void> {
    await this.#db.close();
  }

  #failed(cause: unknown): EngineCrash {
    return (this.#crash = new EngineCrash(cause, this.#said));
  }

  /**
   * PGlite ignores every exception inside its message loop, including the ones
   * that mean Postgres is dead. From then on it would answer all queries with
   * silence, or loop forever.
   */
  #watch(): void {
    const mod = this.#db.Module;
    const loop = mod._PostgresMainLoopOnce;
    const restore = mod.stackRestore;
    mod._PostgresMainLoopOnce = () => {
      try {
        loop();
      } catch (err) {
        if ((err as { status?: unknown }).status !== LONGJMP) this.#failed(err);
        throw err;
      }
    };
    // The first thing the loop does with an exception, and the way out of it.
    mod.stackRestore = (sp) => {
      if (this.#crash) throw this.#crash;
      return restore(sp);
    };
  }
}

const EMPTY_MODULE = Uint8Array.of(0, 0x61, 0x73, 0x6d, 1, 0, 0, 0);
