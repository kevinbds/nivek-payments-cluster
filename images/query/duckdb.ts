// DuckDB with files that come from Pages.
//
// This is the blocking build, so it lives in the thread and in the memory limit
// of the pod. Its runtime object, which answers the file calls of the engine,
// is replaced by one that knows nothing but the objects of the lake and is read
// only.

import type { DuckDBBindings, DuckDBModule, DuckDBRuntime } from '../../node_modules/@duckdb/duckdb-wasm/dist/duckdb-browser-blocking.js';
import { BROWSER_RUNTIME, createDuckDB, DuckDBDataProtocol, VoidLogger } from '../../node_modules/@duckdb/duckdb-wasm/dist/duckdb-browser-blocking.mjs';
import { inBucket } from './objects.ts';
import type { Pages } from './pages.ts';

/** Where the engine believes its extensions are. No request ever leaves for it. */
const EXTENSIONS = 'http://extensions.invalid';
const NULL_IF_NOT_EXISTS = 1 << 7;
const WRITE = 1 << 1;

/** Loads a file published next to the image. */
export type Asset = (path: string) => Promise<Response>;

export interface Options {
  pages: Pages;
  /** The only one whose objects can be opened. */
  bucket: string;
  asset: Asset;
  /** Upper bound of what DuckDB allocates for data. */
  memoryMiB: number;
  log: (line: string) => void;
}

/** The parts of the bindings that TypeScript hides and this file needs. */
interface Opened extends DuckDBBindings {
  instantiateWasm(imports: WebAssembly.Imports, done: (instance: WebAssembly.Instance, module: WebAssembly.Module) => void): WebAssembly.Exports;
  readonly mod: DuckDBModule;
}

/** An error of the engine, with its class as DuckDB names it: Parser, Binder, Conversion, ... */
export class SqlError extends Error {
  readonly kind: string;

  constructor(message: string) {
    const m = /^([A-Z][\w -]*?) Error: ([\s\S]*)$/.exec(message);
    super(m?.[2] ?? message);
    this.name = 'SqlError';
    this.kind = m?.[1] ?? '';
  }
}

/** The engine stopped in the middle of a call. What it holds in memory is in an unknown state, so it cannot be used again. */
export class EngineDied extends Error {
  constructor(cause: Error) {
    super(`the engine stopped: ${cause.message}`, { cause });
    this.name = 'EngineDied';
  }
}

export const literal = (s: string): string => `'${s.replaceAll("'", "''")}'`;
export const identifier = (s: string): string => `"${s.replaceAll('"', '""')}"`;

export class DuckDB {
  readonly #db: Opened;
  readonly #conn: number;
  readonly #extensions: Extensions;
  readonly #death = Promise.withResolvers<never>();
  #died: EngineDied | undefined;

  private constructor(db: Opened, extensions: Extensions) {
    this.#db = db;
    this.#extensions = extensions;
    const conn = db.connect() as unknown as { _conn: number };
    this.#conn = conn._conn;
    this.#death.promise.catch(() => {});
  }

  static async start({ pages, bucket, asset, memoryMiB, log }: Options): Promise<DuckDB> {
    const module = WebAssembly.compileStreaming(asset('duckdb.wasm'));
    const extensions = new Extensions(asset);
    const ready = extensions.load(['parquet', 'avro', 'iceberg', 'json']);
    ready.catch(() => {});
    const runtime = fileCalls(pages, bucket);
    // The names are never opened: instantiateWasm below brings the module.
    const bundle = { mainModule: 'duckdb.wasm', mainWorker: '' };
    const db = (await createDuckDB({ mvp: bundle, eh: bundle }, new VoidLogger(), runtime)) as Opened;
    const failed = Promise.withResolvers<never>();
    db.instantiateWasm = (imports, done) => {
      Object.assign(globalThis, { DUCKDB_RUNTIME: runtime });
      module.then(async (m) => done(await WebAssembly.instantiate(m, imports), m)).catch(failed.reject);
      return {};
    };
    await Promise.race([db.instantiate(() => {}), failed.promise]);
    // Short slices, so a cancel or a health check does not wait long.
    db.open({ path: ':memory:', maximumThreads: 1, query: { queryPollingInterval: 20 } });
    await ready;
    const duck = new DuckDB(db, extensions);
    for (const s of [
      `set custom_extension_repository = '${EXTENSIONS}'`,
      'set autoinstall_known_extensions = false',
      'set autoload_known_extensions = false',
      // Pages keeps the data. A second copy in here would only take memory.
      'set enable_external_file_cache = false',
      "set temp_directory = ''",
      `set memory_limit = '${memoryMiB}MiB'`,
      ...['parquet', 'avro', 'iceberg', 'json'].map((e) => `load ${e}`),
      // The most common question is about today, and only this part of it needs the time zones. The pod is in UTC.
      ...['today', 'current_date'].map((f) => `create macro ${f}() as make_timestamp(epoch_us(now()))::date`),
    ]) {
      duck.execute(s);
    }
    extensions.forget();
    log(`DuckDB ${db.getVersion()}, ${memoryMiB} MiB for data`);
    return duck;
  }

  /** Rejects when the engine dies. From then on every call throws the same error. */
  get died(): Promise<never> {
    return this.#death.promise;
  }

  /** Size of the memory of the engine. It never shrinks. */
  get memoryBytes(): number {
    return this.#db.mod.HEAPU8.length;
  }

  /** Runs a short statement to its end and returns the result as an Arrow stream. */
  execute(sql: string): Uint8Array {
    return this.#run(() => this.#db.runQuery(this.#conn, sql));
  }

  /** Starts a query. The answer is the schema, or null until poll returns it. */
  start(sql: string): Uint8Array | null {
    return this.#run(() => this.#db.startPendingQuery(this.#conn, sql, true));
  }

  poll(): Uint8Array | null {
    return this.#run(() => this.#db.pollPendingQuery(this.#conn));
  }

  /** The next record batch, or null at the end. */
  fetch(): Uint8Array | null {
    const batch = this.#run(() => this.#db.fetchQueryResults(this.#conn));
    return batch && batch.length > 0 ? batch : null;
  }

  /** Runs a COPY into a file in memory and returns its content. */
  copyOut(statement: (file: string) => string): Uint8Array<ArrayBuffer> {
    const file = 'out.parquet';
    this.#call(() => this.#db.registerFileBuffer(file, new Uint8Array(0)));
    try {
      this.execute(statement(literal(file)));
      return this.#call(() => new Uint8Array(this.#db.copyFileToBuffer(file)));
    } finally {
      this.drop(file);
    }
  }

  /**
   * Gives the engine a file in reads of any size, until it is dropped. Any other file comes in pages of 16 KiB, and the
   * Avro reader, which asks for a whole file at once, takes the first page for all of it.
   */
  unpaged(path: string): void {
    this.#call(() => this.#db.registerFileURL(path, path, DuckDBDataProtocol.S3, true));
  }

  /** Makes the engine forget what it has of a file. */
  drop(path: string): void {
    this.#call(() => this.#db.dropFile(path));
  }

  cancel(): void {
    this.#call(() => this.#db.cancelPendingQuery(this.#conn));
  }

  /** Time zones and calendars: 6 MB that most queries do not need. */
  async loadTimeZones(): Promise<void> {
    await this.#extensions.load(['icu']);
    this.execute('load icu');
    // Loading it sets the time zone of the machine again.
    this.execute("set timezone = 'UTC'");
    this.#extensions.forget();
  }

  /** Runs a part of a statement: when it fails, the statement is wrong. */
  #run<T>(f: () => T): T {
    try {
      return this.#call(f);
    } catch (err) {
      if (err instanceof EngineDied) throw err;
      throw new SqlError(err instanceof Error ? err.message : String(err));
    }
  }

  /** Every call into the engine. */
  #call<T>(f: () => T): T {
    if (this.#died) throw this.#died;
    try {
      return f();
    } catch (err) {
      if (!isFatal(err)) throw err;
      this.#died = new EngineDied(err);
      this.#death.reject(this.#died);
      throw this.#died;
    }
  }
}

/**
 * A trap, or a stack that overflowed. Both leave the engine without unwinding its frames: its stack pointer and its
 * locks stay as they were in the middle of the call. An error of a statement is an ordinary Error.
 */
function isFatal(err: unknown): err is Error {
  // Firefox has a class of its own for the stack.
  return err instanceof WebAssembly.RuntimeError || err instanceof RangeError || (err instanceof Error && err.name === 'InternalError');
}

/**
 * The engine loads an extension with a synchronous XMLHttpRequest. This class
 * takes its place in the pod and answers from memory, so nothing else can be
 * fetched either: not by an extension, not by a query.
 */
class Extensions {
  readonly #asset: Asset;
  readonly #files = new Map<string, ArrayBuffer>();

  constructor(asset: Asset) {
    this.#asset = asset;
    const files = this.#files;
    class LocalRequest {
      status = 0;
      response: ArrayBuffer | null = null;
      responseType = '';
      #name = '';
      open(_method: string, url: string): void {
        this.#name = url.startsWith(EXTENSIONS + '/') ? url.slice(url.lastIndexOf('/') + 1) : '';
      }
      setRequestHeader(): void {}
      getResponseHeader(): null {
        return null;
      }
      send(): void {
        this.response = files.get(this.#name) ?? null;
        this.status = this.response ? 200 : 404;
      }
    }
    Object.assign(globalThis, { XMLHttpRequest: LocalRequest });
  }

  async load(names: string[]): Promise<void> {
    await Promise.all(
      names.map(async (name) => {
        const file = `${name}.duckdb_extension.wasm`;
        const res = await this.#asset(file);
        if (!res.ok) throw new Error(`${file}: ${res.status}`);
        this.#files.set(file, await res.arrayBuffer());
      }),
    );
  }

  /** Frees the files once the engine has compiled them. */
  forget(): void {
    this.#files.clear();
  }
}

/** The file calls of the engine. Everything outside this list keeps failing as in the original. */
function fileCalls(pages: Pages, bucket: string): DuckDBRuntime {
  const decoder = new TextDecoder();
  const text = (mod: DuckDBModule, at: number, length: number): string => decoder.decode(mod.HEAPU8.slice(at, at + length));
  // Throws a C++ exception, which ends the query and unwinds the engine.
  const fail = (mod: DuckDBModule, message: string): void => void mod.ccall('duckdb_web_fail_with', null, ['string'], [message]);
  const names = new Map<number, string>();

  const nameOf = (mod: DuckDBModule, id: number): string => {
    const known = names.get(id);
    if (known !== undefined) return known;
    const stack = mod.stackSave();
    const answer = mod.stackAlloc(3 * 8);
    mod.ccall('duckdb_web_fs_get_file_info_by_id', null, ['number', 'number', 'number'], [answer, id, 0]);
    const at = mod.HEAPF64[(answer >> 3) + 1] ?? 0;
    const length = mod.HEAPF64[(answer >> 3) + 2] ?? 0;
    const info = JSON.parse(text(mod, at, length)) as { fileName?: string } | null;
    mod.stackRestore(stack);
    mod.ccall('duckdb_web_clear_response', null, [], []);
    const name = info?.fileName ?? '';
    names.set(id, name);
    return name;
  };
  const refuse = (mod: DuckDBModule): void => fail(mod, 'IO Error: the files of the lake are read only here');

  return {
    ...BROWSER_RUNTIME,
    openFile(mod, id, flags) {
      // An open that failed is never closed, and its id goes to another file.
      names.delete(id);
      const name = nameOf(mod, id);
      if (!inBucket(bucket, name)) {
        if (!(flags & NULL_IF_NOT_EXISTS)) fail(mod, `IO Error: cannot open ${name}: only s3:// objects of the lake`);
        return 0;
      }
      if (flags & WRITE) refuse(mod);
      const size = pages.size(name);
      if (size === undefined) fail(mod, `IO Error: ${name} is not loaded`);
      const answer = mod._malloc(3 * 8);
      mod.HEAPF64[(answer >> 3) + 0] = size ?? 0;
      mod.HEAPF64[(answer >> 3) + 1] = 0;
      mod.HEAPF64[(answer >> 3) + 2] = 0;
      return answer;
    },
    readFile(mod, id, buffer, bytes, at) {
      const name = nameOf(mod, id);
      let n: number | undefined;
      try {
        n = pages.copy(name, at, mod.HEAPU8.subarray(buffer, buffer + bytes));
      } catch (err) {
        fail(mod, `IO Error: ${err instanceof Error ? err.message : String(err)}`);
      }
      if (n === undefined) fail(mod, `IO Error: ${name} is not loaded`);
      return n ?? 0;
    },
    closeFile(_mod, id) {
      names.delete(id);
    },
    dropFile() {},
    syncFile() {},
    getLastFileModificationTime: () => 0,
    checkFile: (mod, at, length) => {
      const name = text(mod, at, length);
      return inBucket(bucket, name) && pages.size(name) !== undefined;
    },
    glob(mod, at, length) {
      const name = text(mod, at, length);
      // Also one outside of the lake: opening it is an error, and no match would be no rows.
      if (name.startsWith('s3://')) mod.ccall('duckdb_web_fs_glob_add_path', null, ['string'], [name]);
    },
    checkDirectory: () => false,
    listDirectoryEntries: () => false,
    writeFile(mod) {
      refuse(mod);
      return 0;
    },
    truncateFile: refuse,
    createDirectory: refuse,
    removeDirectory: refuse,
    moveFile: refuse,
    removeFile: refuse,
  };
}
