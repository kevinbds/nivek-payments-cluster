// Runs queries, one at a time: the pod has one thread and the database one
// connection.
//
// DuckDB works in slices of a few milliseconds and the pod does everything else
// between them, such as answering a health check or taking a cancel. A slice
// that finds a block of a file missing ends the query with an error; the block
// is loaded and the query starts again (see pages.ts). What it already read is
// in memory then, so the repeated part is short.

import { DataType, RecordBatch, Table as ArrowTable, tableFromIPC, tableToIPC, type Field, type Schema } from 'apache-arrow';
import { DuckDB, identifier, literal, SqlError, type Asset } from './duckdb.ts';
import { columns, Lake, NAMESPACES, NoSuchTable, version, type Version } from './lake.ts';
import { inBucket, ObjectError, type Objects } from './objects.ts';
import { Pages, TooMuchData } from './pages.ts';
import { rowsWithin, UnsupportedType } from './result.ts';

/** A data file of a table. */
export interface File {
  path: string;
  bytes: number;
}

/** How a query sees one table. The builder of the models depends on it; docs/contracts.md explains the fields. */
export interface Source {
  snapshot?: string | undefined;
  files?: File[] | undefined;
  columns?: Record<string, string> | undefined;
}

interface Request {
  sql: string;
  timeoutMs: number;
  /** Reads some tables in another way than they are now. */
  sources?: Record<string, Source> | undefined;
  signal: AbortSignal;
  trace?: string | undefined;
}

export interface Query extends Request {
  maxRows: number;
  /** Reads every table as it was at this time, in milliseconds. */
  asOf?: number | undefined;
}

/** Writes the result of a SELECT to Parquet files. */
export interface Build extends Request {
  /** The folder for the files, `s3://...`. */
  folder: string;
  /** The columns to write, with their ids in the table. */
  fieldIds: Record<string, number>;
  /** An expression over the result. Each of its values gets a file. */
  partitionBy?: string | undefined;
}

export interface Built {
  files: (File & { rows: number; partition: string | number | null })[];
  stats: Stats;
}

/** Which columns of the sources matter to a statement. */
export interface Lineage {
  /** For each column of the result, everything its value depends on, also the filters and keys that choose the row. */
  columns: Record<string, string[]>;
  /** What decides which rows there are. */
  rows: string[];
}

export interface Result {
  schema: Schema;
  batches: RecordBatch[];
  rows: number;
  /** Whether there were more rows, or more bytes, than the limits allow. */
  truncated: boolean;
  tables: Record<string, { snapshot_id: string | null; at: string | null }>;
  stats: Stats;
}

export interface Stats {
  elapsed_ms: number;
  queued_ms: number;
  /** How many times the query started. The first pass over new data takes a few. */
  passes: number;
  /** Requests to the object store. */
  requests: number;
  bytes_read: number;
}

export class Busy extends Error {}
export class TimedOut extends Error {}
export class Cancelled extends Error {}

/** A statement that is not a single SELECT, or that does not parse. */
export class BadStatement extends Error {
  /** Offset of the problem in the text, when known. */
  readonly position: number | undefined;

  constructor(message: string, position?: number) {
    super(message);
    this.name = 'BadStatement';
    this.position = position;
  }
}

export interface Options {
  objects: Objects;
  bucket: string;
  asset: Asset;
  cacheMiB: number;
  memoryMiB: number;
  maxWaiting: number;
  maxResultBytes: number;
  log: (line: string) => void;
}

/** What a snapshot is made of, learned once from its manifests. */
interface Contents {
  metadata: string[];
  files: { path: string; size: number }[];
}

/** How many snapshots to know at once. Each one has the path of every file of its table. */
const KNOWN_SNAPSHOTS = 32;

/** A table that has the columns that the request declares and no rows. */
const PLANS = 'plans';

/**
 * Functions that take SQL or the name of a table as a text. The pod does not see that table, so it could be at another
 * snapshot, or its metadata not loaded, which ends the engine. And functions that change the engine for the next query.
 */
const REFUSED = new Set([
  'query',
  'query_table',
  'json_execute_serialized_sql',
  'json_serialize_plan',
  'histogram_values',
  'pragma_show',
  'pragma_table_info',
  'enable_logging',
  'disable_logging',
  'truncate_duckdb_logs',
  'enable_profiling',
  'disable_profiling',
  'checkpoint',
  'force_checkpoint',
]);

export class Engine {
  readonly lake: Lake;
  readonly #duck: DuckDB;
  readonly #pages: Pages;
  readonly #options: Options;
  /** What each view points at. */
  readonly #views = new Map<string, string>();
  readonly #contents = new Map<string, Contents>();
  /** Metadata files that the engine knows by name since this query started. */
  readonly #unpaged = new Set<string>();
  readonly #totals = { queries: 0, failed: 0, passes: 0 };
  #trace: string | undefined;
  #timeZones = false;
  #waiting = 0;
  #last: Promise<unknown> = Promise.resolve();

  private constructor(options: Options, duck: DuckDB, pages: Pages, trace: { get: () => string | undefined }) {
    this.#options = options;
    this.#duck = duck;
    this.#pages = pages;
    this.lake = new Lake(options.objects, options.bucket);
    trace.get = () => this.#trace;
    for (const ns of [...NAMESPACES, PLANS]) duck.execute(`create schema ${ns}`);
  }

  static async start(options: Options): Promise<Engine> {
    const trace = { get: (): string | undefined => undefined };
    const pages = new Pages((path, from, to, signal) => {
      if (!inBucket(options.bucket, path)) throw new SqlError(`IO Error: cannot open ${path}: only s3:// objects of the lake`);
      return options.objects.range(path, from, to, signal, trace.get());
    }, options.cacheMiB << 20);
    const duck = await DuckDB.start({ pages, asset: options.asset, memoryMiB: options.memoryMiB, log: options.log });
    return new Engine(options, duck, pages, trace);
  }

  /** Rejects when DuckDB broke. The pod has to end then, because only a new one can answer. */
  get died(): Promise<never> {
    return this.#duck.died;
  }

  metrics(): Record<string, number> {
    return {
      ...this.#totals,
      waiting: this.#waiting,
      requests: this.#pages.stats.requests,
      bytesRead: this.#pages.stats.bytesRead,
      cacheBytes: this.#pages.bytes,
      memoryBytes: this.#duck.memoryBytes,
    };
  }

  /** Resolves when the queries that have arrived are done. */
  async idle(): Promise<void> {
    await this.#last;
  }

  /** Runs one SELECT. */
  query(q: Query): Promise<Result> {
    return this.#turn(q, async (signal) => {
      const versions = await this.#prepare(q, signal, q.asOf);
      const out = await this.#select(q.sql, q.maxRows, signal);
      const tables = versions.map(([name, v]) => [
        name,
        { snapshot_id: v?.snapshot?.['snapshot-id'] ?? null, at: v?.snapshot ? new Date(v.snapshot['timestamp-ms']).toISOString() : null },
      ]);
      return { ...out, tables: Object.fromEntries(tables) as Result['tables'] };
    });
  }

  /** Runs one SELECT and writes what it returns. The files belong to no table until somebody commits them. */
  build(b: Build): Promise<Built> {
    return this.#turn(b, async (signal) => {
      const columns = Object.keys(b.fieldIds).map(identifier).join(', ');
      const ids = Object.entries(b.fieldIds).map(([name, id]) => `${identifier(name)}: ${id}`);
      const partition = b.partitionBy === undefined ? 'null' : `(${b.partitionBy}\n)`;
      const rows = `select *, ${partition} as partition from (${b.sql}\n)`;
      // Alone first, or it could end the parentheses that it is in.
      this.#check(b.sql);
      await this.#prepare({ ...b, sql: rows }, signal);
      try {
        await this.#select(`create or replace table ${PLANS}.built as ${rows}`, 1, signal);
        const files: Built['files'] = [];
        for (const [value, count] of this.#small(`select partition::varchar, count(*), any_value(typeof(partition)) from ${PLANS}.built group by all order by 1`)) {
          const same = value === null ? 'partition is null' : `partition::varchar = ${literal(String(value))}`;
          const bytes = this.#duck.copyOut(
            (file) => `copy (select ${columns} from ${PLANS}.built where ${same}) to ${file} (format parquet, compression zstd, use_tmp_file false, field_ids {${ids.join(', ')}})`,
          );
          const path = `${b.folder}/${crypto.randomUUID()}.parquet`;
          await this.#options.objects.put(path, bytes, signal, b.trace);
          files.push({ path, bytes: bytes.length, rows: Number(count), partition: value as string | null });
          await breathe();
          signal.throwIfAborted();
        }
        return { files };
      } finally {
        this.#duck.execute(`drop table if exists ${PLANS}.built`);
      }
    });
  }

  /** Finds out where the columns of a SELECT come from. Every source has to declare its columns. */
  lineage(q: Request): Promise<Lineage & { stats: Stats }> {
    return this.#turn(q, async () => {
      const names = this.#tablesOf(q.sql);
      for (const [i, name] of names.entries()) {
        const declared = Object.entries(q.sources?.[name]?.columns ?? {});
        if (declared.length === 0) throw new NoSuchTable(`the request does not say which columns ${name} has`);
        const table = `${PLANS}.source_${i}`;
        this.#duck.execute(`create or replace table ${table} (${declared.map(([c, type]) => `${identifier(c)} ${type}`).join(', ')})`);
        this.#show(name, `* from ${table}`);
      }
      // The optimizer leaves out of a scan each column that cannot change the result, so its plan is the answer. A
      // filter that it moves into the scan would hide its column, and the statistics of an empty table hide everything.
      this.#duck.execute("set disabled_optimizers = 'filter_pushdown,statistics_propagation'");
      try {
        const columns = this.#small(`select column_name from (describe ${q.sql}\n)`).map(([name]) => String(name));
        const uses = (what: string): string[] => this.#scanned(`select ${what} from (${q.sql}\n)`, names);
        return { columns: Object.fromEntries(columns.map((c) => [c, uses(identifier(c))])), rows: uses('count(*)') };
      } finally {
        this.#duck.execute('reset disabled_optimizers');
      }
    });
  }

  /** Runs work when everything that arrived before it is done, within its time limit. */
  async #turn<T>(q: Request, work: (signal: AbortSignal) => Promise<T>): Promise<T & { stats: Stats }> {
    const arrived = performance.now();
    const signal = AbortSignal.any([q.signal, AbortSignal.timeout(q.timeoutMs)]);
    if (this.#waiting >= this.#options.maxWaiting) throw new Busy(`${this.#waiting} queries are waiting`);
    this.#waiting++;
    const turn = this.#last;
    const done = Promise.withResolvers<void>();
    // The next one waits for this query and for those before it, even if this one leaves the queue.
    this.#last = turn.then(() => done.promise);
    try {
      await Promise.race([turn, aborted(signal)]);
      this.#waiting--;
    } catch (err) {
      this.#waiting--;
      done.resolve();
      throw reason(signal, err);
    }
    const started = performance.now();
    const before = { ...this.#pages.stats };
    const passes = this.#totals.passes;
    this.#totals.queries++;
    this.#trace = q.trace;
    try {
      const result = await work(signal);
      const now = performance.now();
      return {
        ...result,
        stats: {
          elapsed_ms: Math.round(now - started),
          queued_ms: Math.round(started - arrived),
          passes: this.#totals.passes - passes,
          requests: this.#pages.stats.requests - before.requests,
          bytes_read: this.#pages.stats.bytesRead - before.bytesRead,
        },
      };
    } catch (err) {
      this.#totals.failed++;
      throw reason(signal, err);
    } finally {
      this.#trace = undefined;
      done.resolve();
    }
  }

  /** Points the tables of a statement at what it has to read. */
  async #prepare(q: Request, signal: AbortSignal, asOf?: number): Promise<[string, Version | null][]> {
    this.#pages.begin();
    for (const path of this.#unpaged) this.#duck.drop(path);
    this.#unpaged.clear();
    const names = this.#tablesOf(q.sql);
    for (const name of Object.keys(q.sources ?? {})) {
      if (!names.includes(name)) throw new NoSuchTable(`the request says how to read ${name}, but the query does not use it`);
    }
    const versions = await Promise.all(
      names.map(async (name): Promise<[string, Version | null]> => {
        const source = q.sources?.[name];
        if (source?.files) return [name, null];
        const table = await this.lake.open(name, signal, q.trace);
        const v = table && version(table, { asOf, id: source?.snapshot });
        // Without a snapshot it was created a moment ago, or its first build
        // failed. Answering with no rows would say that there is no data.
        if (!v?.snapshot && !source?.columns) throw new NoSuchTable(`table ${name} does not exist`, name);
        return [name, v];
      }),
    );
    for (const [name, v] of versions) await this.#attach(name, v, q.sources?.[name] ?? {}, signal);
    return versions;
  }

  /** Checks that the text is one SELECT and returns how DuckDB understands it. */
  #check(sql: string): unknown {
    const [[json]] = this.#small(`select json_serialize_sql(${literal(sql)})`) as [[string]];
    const parsed = JSON.parse(json) as { error: boolean; error_message?: string; error_type?: string; position?: string; statements?: unknown[] };
    if (parsed.error) {
      if (parsed.error_type !== 'parser') throw new BadStatement('only a SELECT can run here: the lake is read only');
      throw new BadStatement(parsed.error_message ?? 'syntax error', parsed.position === undefined ? undefined : Number(parsed.position));
    }
    if (parsed.statements?.length !== 1) throw new BadStatement('send exactly one statement');
    return parsed.statements[0];
  }

  /** The tables of the lake in a statement. */
  #tablesOf(sql: string): string[] {
    const statement = this.#check(sql);
    const names = new Set<string>();
    const visit = (node: unknown): void => {
      if (typeof node !== 'object' || node === null) return;
      if (!Array.isArray(node)) {
        const { type, schema_name: schema, table_name: table, function_name: fn, function: called } = node as Record<string, unknown> & { function?: { function_name?: string } };
        if (type === 'BASE_TABLE' && typeof schema === 'string' && NAMESPACES.includes(schema.toLowerCase())) names.add(`${schema}.${String(table)}`.toLowerCase());
        // Called directly they would open files that are not loaded, in a place where the engine cannot fail.
        if (typeof fn === 'string' && /iceberg_/i.test(fn)) throw new BadStatement(`${fn} cannot be called: name the table, and use as_of or snapshots for its history`);
        if (typeof fn === 'string' && REFUSED.has(fn.toLowerCase())) throw new BadStatement(`${fn} cannot be called here`);
        // There it is a macro around query_table, and not the aggregate.
        if (type === 'TABLE_FUNCTION' && called?.function_name?.toLowerCase() === 'histogram') throw new BadStatement('histogram cannot be called in a FROM');
      }
      for (const child of Object.values(node)) visit(child);
    };
    visit(statement);
    return [...names];
  }

  /** Points the view of a table at a version, or at some files, and loads what the engine needs to plan with it. */
  async #attach(name: string, v: Version | null, source: Source, signal: AbortSignal): Promise<void> {
    const snapshot = v?.snapshot;
    const key = JSON.stringify([v?.table.location, snapshot?.['snapshot-id'], source.files, source.columns]);
    let from: string | undefined;
    if (snapshot) {
      const contents = await this.#learn(v.table.location, snapshot['manifest-list'], signal);
      // The engine stops for good when it cannot open one of these, so they are all here before it starts.
      await this.#need(contents.metadata, signal);
      this.#pages.expect(contents.files);
      from = `iceberg_scan(${literal(v.table.location)}, snapshot_from_id = ${snapshot['snapshot-id']})`;
    } else if (source.files?.length) {
      this.#pages.expect(source.files.map((f) => ({ path: f.path, size: f.bytes })));
      from = `read_parquet([${source.files.map((f) => literal(f.path)).join(', ')}], union_by_name = true)`;
    }
    if (this.#views.get(name) === key) return;
    const have = new Map((v ? columns(v.table, snapshot?.['schema-id']) : []).map((c) => [c.name, c.type]));
    if (!v && from) {
      for (const [c, type] of await this.#repeat(signal, () => this.#small(`select column_name, column_type from (describe from ${from})`))) {
        have.set(String(c), String(type));
      }
    }
    // A declared column always exists and has its type, whatever the table has.
    const expression = (c: string, type: string): string => {
      const own = from && have.has(c) ? identifier(c) : 'null';
      return own !== 'null' && have.get(c) === type ? own : `${own}::${type} as ${identifier(c)}`;
    };
    const all = new Map([...have, ...Object.entries(source.columns ?? {})]);
    const list = [...all].map(([c, type]) => expression(c, type)).join(', ');
    await this.#repeat(signal, () => this.#show(name, from ? `${list} from ${from}` : `${list} where false`));
    this.#views.set(name, key);
  }

  /** Replaces what a name of the lake stands for. */
  #show(name: string, select: string): void {
    this.#views.delete(name);
    this.#duck.execute(`create or replace view ${name.split('.').map(identifier).join('.')} as select ${select}`);
  }

  /** The columns that the plan of a statement reads from the tables of a lineage. */
  #scanned(sql: string, names: string[]): string[] {
    interface Node {
      children: Node[];
      extra_info: { Table?: string; Projections?: string | string[] };
    }
    const [[, json]] = this.#small(`explain (format json) ${sql}`) as [[string, string]];
    const found = new Set<string>();
    const visit = ({ children, extra_info: { Table: table, Projections: columns } }: Node): void => {
      const source = names[Number(/source_(\d+)$/.exec(table ?? '')?.[1])];
      // Counting rows reads no column, which the plan writes as an empty name.
      if (source) for (const c of [columns ?? []].flat()) if (c) found.add(`${source}.${c}`);
      children.forEach(visit);
    };
    (JSON.parse(json) as Node[]).forEach(visit);
    return [...found].sort();
  }

  async #learn(location: string, list: string, signal: AbortSignal): Promise<Contents> {
    const known = this.#contents.get(list);
    if (known) return { ...known, metadata: [location, ...known.metadata] };
    await this.#need([location, list], signal);
    const manifests = this.#small(`select manifest_path from read_avro(${literal(list)})`).map(([path]) => String(path));
    await this.#need(manifests, signal);
    const files = manifests.length
      ? this.#small(`select data_file.file_path, data_file.file_size_in_bytes from read_avro([${manifests.map(literal).join(', ')}]) where status <> 2`)
      : [];
    const contents = { metadata: [list, ...manifests], files: files.map(([path, size]) => ({ path: String(path), size: Number(size) })) };
    const [oldest] = this.#contents.keys();
    if (oldest !== undefined && this.#contents.size >= KNOWN_SNAPSHOTS) this.#contents.delete(oldest);
    this.#contents.set(list, contents);
    return { ...contents, metadata: [location, ...contents.metadata] };
  }

  /** Loads metadata files and keeps them until the next query. */
  async #need(paths: string[], signal: AbortSignal): Promise<void> {
    await this.#pages.need(paths, signal);
    for (const path of paths) {
      if (this.#unpaged.has(path)) continue;
      this.#duck.unpaged(path);
      this.#unpaged.add(path);
    }
  }

  /** The rows of a statement that reads only what is loaded. */
  #small(sql: string): unknown[][] {
    const table = tableFromIPC(this.#duck.execute(sql));
    return Array.from({ length: table.numRows }, (_, i) => table.schema.fields.map((_f, k) => table.getChildAt(k)?.get(i) as unknown));
  }

  async #select(sql: string, maxRows: number, signal: AbortSignal): Promise<Omit<Result, 'stats' | 'tables'>> {
    const { maxResultBytes } = this.#options;
    return this.#repeat(signal, async () => {
      let head: Uint8Array | null;
      let ended = false;
      try {
        head = this.#duck.start(sql);
        while (!head) {
          await breathe();
          signal.throwIfAborted();
          head = this.#duck.poll();
        }
        const { schema } = tableFromIPC(head);
        const batches: RecordBatch[] = [];
        let rows = 0;
        let bytes = 0;
        let truncated = false;
        for (let n = 1; !truncated; n++) {
          const part = this.#duck.fetch();
          if (!part) {
            ended = true;
            break;
          }
          for (const batch of tableFromIPC([head, part]).batches) {
            let keep = Math.min(batch.numRows, maxRows - rows);
            // A batch has up to 2,048 rows, and each one can be long.
            if (bytes + part.length > maxResultBytes) keep = Math.min(keep, rowsWithin(batch, maxResultBytes - bytes));
            truncated ||= keep < batch.numRows;
            if (truncated && rows + keep === 0) throw new SqlError(`Out of Memory Error: one row is larger than ${maxResultBytes >> 20} MiB`);
            rows += keep;
            if (keep > 0) batches.push(truncated ? batch.slice(0, keep) : batch);
          }
          bytes += part.length;
          if (n % 16 === 0) {
            await breathe();
            signal.throwIfAborted();
          }
        }
        return { schema, batches, rows, truncated };
      } finally {
        if (!ended) this.#duck.cancel();
      }
    });
  }

  /** Runs f until it does not miss anything. */
  async #repeat<T>(signal: AbortSignal, f: () => T | Promise<T>): Promise<T> {
    for (;;) {
      this.#totals.passes++;
      try {
        const value = await f();
        // A result does not count when the engine hid a failed read.
        if (!this.#pages.faulted) return value;
      } catch (err) {
        signal.throwIfAborted();
        if (this.#pages.exceeded) throw new TooMuchData(this.#pages.limitBytes);
        if (!this.#pages.faulted) {
          if (this.#timeZones || !(err instanceof SqlError) || !/TIME ZONE|icu/i.test(err.message)) throw err;
          await this.#duck.loadTimeZones();
          this.#timeZones = true;
          continue;
        }
      }
      // The engine keeps the page of a read that failed, empty, and would trust it.
      for (const path of this.#pages.faults) this.#duck.drop(path);
      await this.#pages.load(signal);
    }
  }
}

/** The whole result as an Arrow IPC stream. */
export function toArrow({ schema, batches }: Result): Uint8Array {
  // apache-arrow writes 3 of the 4 words of each interval, and nobody could read them.
  const check = (column: string, { type }: Field): void => {
    if (DataType.isInterval(type)) throw new UnsupportedType(column, 'INTERVAL');
    for (const child of (type as DataType).children ?? []) check(column, child);
  };
  for (const field of schema.fields) check(field.name, field);
  return tableToIPC(new ArrowTable(schema, batches), 'stream');
}

function aborted(signal: AbortSignal): Promise<never> {
  return new Promise((_, reject) => {
    if (signal.aborted) reject(signal.reason as Error);
    signal.addEventListener('abort', () => reject(signal.reason as Error), { once: true });
  });
}

/** Tells a time limit and a cancel from the errors they cause. */
function reason(signal: AbortSignal, err: unknown): unknown {
  if (!signal.aborted) return err;
  const why = signal.reason as unknown;
  return why instanceof DOMException && why.name === 'TimeoutError' ? new TimedOut('the query took too long') : new Cancelled('the query was cancelled');
}

/** Lets everything else in the thread run. A timer would add 4 ms to each slice in a browser. */
const breathe: () => Promise<void> =
  typeof setImmediate === 'function'
    ? () => new Promise((resolve) => void setImmediate(resolve))
    : (() => {
        const { port1, port2 } = new MessageChannel();
        let wake: (() => void) | undefined;
        port1.onmessage = () => wake?.();
        return () =>
          new Promise<void>((resolve) => {
            wake = resolve;
            port2.postMessage(null);
          });
      })();

export { ObjectError };
