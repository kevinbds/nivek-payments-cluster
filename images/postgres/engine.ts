// The Postgres session. PGlite is Postgres compiled to WebAssembly in single
// user mode: one backend, no postmaster, no background processes.

import { PGlite } from '@electric-sql/pglite';
import type { PgData } from './pgdata.ts';
import { concat, messages, query, startup } from './protocol.ts';

/** Exit status PGlite uses for the longjmp of an ordinary SQL error. */
const LONGJMP = 100;

const settings: Record<string, string> = {
  search_path: 'public',
  exit_on_error: 'false',
  shared_buffers: '16MB',
  // The memory of a WebAssembly instance never shrinks, so one big sort would stay forever.
  work_mem: '2MB',
  maintenance_work_mem: '16MB',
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
  constructor(cause: unknown) {
    super(`postgres crashed: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
    this.name = 'EngineCrash';
  }
}

export class Engine {
  /** ParameterStatus messages of a new session. */
  readonly parameters: Uint8Array[];
  readonly #db: PGlite;
  #crash: EngineCrash | null = null;

  private constructor(db: PGlite, parameters: Uint8Array[]) {
    this.#db = db;
    this.parameters = parameters;
  }

  static async start(files: PgData, assets?: EngineAssets, overrides: Record<string, string> = {}): Promise<Engine> {
    const db = await PGlite.create({
      fs: files,
      startParams: ['--single', '-O', '-j', ...Object.entries({ ...settings, ...overrides }).flatMap(([k, v]) => ['-c', `${k}=${v}`])],
      // The data directory always exists, but PGlite downloads initdb anyway unless it gets a module.
      ...(assets && { pgliteWasmModule: assets.wasm, fsBundle: assets.bundle, initdbWasmModule: new WebAssembly.Module(EMPTY_MODULE) }),
    });
    const engine = new Engine(db, []);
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
    return (this.#crash = new EngineCrash(cause));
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
