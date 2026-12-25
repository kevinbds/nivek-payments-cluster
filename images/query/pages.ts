// The objects that a query reads, by range.
//
// DuckDB asks for bytes in the middle of a synchronous call, and the network
// of a pod is asynchronous. So this works like virtual memory: a read either
// finds its blocks here or records them as missing and fails, which aborts the
// query. The caller then loads what is missing and runs the query again. Files
// of the lake never change, so a block is good for as long as it is kept.
//
// A query can only finish when all it reads fits at once: the limit of the
// cache is also the limit of what one query may read.

const BLOCK = 64 << 10;
/** A file up to this size is read whole, in one request. */
const SMALL = 4 * BLOCK;
/** The longest range of one request, and the end of the read-ahead. */
const RUN = 64 * BLOCK;
const PARALLEL = 6;
/** With more sizes than this, a new query forgets the ones of files that are not here. */
const SIZES = 10_000;

export interface Part {
  bytes: Uint8Array;
  /** Size of the whole object. */
  size: number;
}

/** Reads bytes `from` to `to`, exclusive. A negative `from` counts from the end. */
export type ReadRange = (path: string, from: number, to: number | undefined, signal: AbortSignal) => Promise<Part>;

export class TooMuchData extends Error {
  constructor(limit: number) {
    super(`the query reads more than ${limit >> 20} MiB of the lake: filter on _ts or select fewer columns`);
    this.name = 'TooMuchData';
  }
}

export class Pages {
  readonly stats = { requests: 0, bytesRead: 0 };
  readonly #read: ReadRange;
  readonly #limit: number;
  /** In order of use, so the first ones are the first to go. */
  readonly #blocks = new Map<string, Uint8Array>();
  #bytes = 0;
  readonly #sizes = new Map<string, number>();
  /** Blocks that the query in progress has used: they must stay. */
  readonly #used = new Set<string>();
  #usedBytes = 0;
  readonly #missing = new Map<string, Set<number>>();
  /** Files of the tables in the query, in the order in which a scan opens them. */
  #order: string[] = [];
  #ahead = 1;

  constructor(read: ReadRange, limit: number) {
    this.#read = read;
    this.#limit = limit;
  }

  get bytes(): number {
    return this.#bytes;
  }

  /** Starts a query. */
  begin(): void {
    this.#used.clear();
    this.#usedBytes = 0;
    this.#order = [];
    this.#ahead = 1;
    this.#missing.clear();
    if (this.#sizes.size > SIZES) {
      const here = new Set(Array.from(this.#blocks.keys(), (key) => key.slice(0, key.lastIndexOf('#'))));
      for (const path of this.#sizes.keys()) if (!here.has(path)) this.#sizes.delete(path);
    }
  }

  /** Tells the sizes of files that a scan will open, which saves a request for each. */
  expect(files: { path: string; size: number }[]): void {
    for (const { path, size } of files) {
      this.#sizes.set(path, size);
      this.#order.push(path);
    }
  }

  /** Whether a read failed because its bytes were missing. */
  get faulted(): boolean {
    return this.#missing.size > 0;
  }

  /** The files with bytes missing. */
  get faults(): string[] {
    return [...this.#missing.keys()];
  }

  /** Whether the query needs more than the cache can hold. */
  get exceeded(): boolean {
    return this.#usedBytes > this.#limit;
  }

  get limitBytes(): number {
    return this.#limit;
  }

  /** The size of a file, or undefined when it is missing. */
  size(path: string): number | undefined {
    const size = this.#sizes.get(path);
    if (size === undefined) this.#missing.set(path, new Set());
    return size;
  }

  /** Copies bytes from a file and returns how many, or undefined when some are missing. */
  copy(path: string, at: number, into: Uint8Array): number | undefined {
    const size = this.size(path);
    if (size === undefined) return undefined;
    const end = Math.min(at + into.length, size);
    let whole = true;
    for (let i = Math.floor(at / BLOCK); i * BLOCK < end; i++) {
      const block = this.#use(path, i);
      if (!block) whole = false;
      else if (whole) {
        const start = i * BLOCK;
        into.set(block.subarray(Math.max(at - start, 0), end - start), Math.max(start - at, 0));
      }
    }
    return whole ? Math.max(end - at, 0) : undefined;
  }

  /** Loads whole files and keeps them until the query ends. */
  async need(paths: string[], signal: AbortSignal): Promise<void> {
    for (;;) {
      for (const path of paths) {
        const size = this.size(path) ?? 0;
        for (let i = 0; i * BLOCK < size; i++) this.#use(path, i);
      }
      if (!this.faulted) return;
      await this.load(signal);
    }
  }

  /** Reads what is missing, and a little more: twice as much on each turn. */
  async load(signal: AbortSignal): Promise<void> {
    const ranges = new Map<string, [from: number, to: number]>();
    const want = (path: string, from: number, to: number): void => {
      const size = this.#sizes.get(path);
      if (size !== undefined && size <= SMALL) [from, to] = [0, Math.ceil(size / BLOCK)];
      const old = ranges.get(path);
      if (old) [from, to] = [Math.min(old[0], from), Math.max(old[1], to)];
      if (size !== undefined) to = Math.min(to, Math.ceil(size / BLOCK));
      ranges.set(path, [from, to]);
    };
    const wholly = new Set<string>();
    for (const [path, blocks] of this.#missing) {
      // Counted now, so what is read ahead cannot push them out of the cache.
      for (const i of blocks) this.#hold(`${path}#${i}`, Math.min(BLOCK, (this.#sizes.get(path) ?? 0) - i * BLOCK));
      if (blocks.size === 0) wholly.add(path); // Its size is not known yet.
      else want(path, Math.min(...blocks), Math.max(...blocks) + this.#ahead);
      const next = this.#order.indexOf(path) + 1;
      if (next === 0) continue;
      for (const other of this.#order.slice(next, next + this.#ahead)) {
        const last = Math.ceil((this.#sizes.get(other) ?? 0) / BLOCK) - 1;
        if (last >= 0 && !this.#blocks.has(`${other}#${last}`)) want(other, last, last + 1);
      }
    }
    this.#missing.clear();
    this.#ahead = Math.min(this.#ahead * 2, RUN / BLOCK);

    const jobs: (() => Promise<void>)[] = [];
    for (const path of wholly) {
      jobs.push(async () => {
        const { bytes, size } = await this.#fetch(path, -SMALL, undefined, signal);
        this.#sizes.set(path, size);
        this.#keep(path, size - bytes.length, bytes, size);
      });
    }
    for (const [path, [first, end]] of ranges) {
      // Blocks that are here already are not read again.
      for (let from = first; from < end; ) {
        if (this.#blocks.has(`${path}#${from}`)) {
          from++;
          continue;
        }
        let to = from + 1;
        while (to < end && to - from < RUN / BLOCK && !this.#blocks.has(`${path}#${to}`)) to++;
        const start = from * BLOCK;
        const size = this.#sizes.get(path) ?? 0;
        const stop = Math.min(to * BLOCK, size);
        jobs.push(async () => {
          const part = await this.#fetch(path, start, stop, signal);
          if (part.size !== size) throw new Error(`${path} has ${part.size} bytes, not ${size}`);
          this.#keep(path, start, part.bytes, size);
        });
        from = to;
      }
    }
    const next = jobs.values();
    await Promise.all(
      Array.from({ length: PARALLEL }, async () => {
        for (const job of next) await job();
      }),
    );
  }

  async #fetch(path: string, from: number, to: number | undefined, signal: AbortSignal): Promise<Part> {
    signal.throwIfAborted();
    const part = await this.#read(path, from, to, signal);
    this.stats.requests++;
    this.stats.bytesRead += part.bytes.length;
    return part;
  }

  /** Stores the whole blocks of a range. A block at the end of the file may be short. */
  #keep(path: string, start: number, bytes: Uint8Array, size: number): void {
    for (let i = Math.ceil(start / BLOCK); i * BLOCK < start + bytes.length; i++) {
      const from = i * BLOCK - start;
      const length = Math.min(BLOCK, size - i * BLOCK);
      const key = `${path}#${i}`;
      if (from + length > bytes.length || this.#blocks.has(key)) continue;
      // A copy, or one block would keep the whole response alive.
      const block = length === bytes.length ? bytes : bytes.slice(from, from + length);
      this.#blocks.set(key, block);
      this.#bytes += length;
    }
    for (const [key, block] of this.#blocks) {
      if (this.#bytes <= this.#limit) break;
      if (this.#used.has(key)) continue;
      this.#blocks.delete(key);
      this.#bytes -= block.length;
    }
  }

  #use(path: string, i: number): Uint8Array | undefined {
    const key = `${path}#${i}`;
    const block = this.#blocks.get(key);
    if (!block) {
      let blocks = this.#missing.get(path);
      if (!blocks) this.#missing.set(path, (blocks = new Set()));
      blocks.add(i);
      return undefined;
    }
    if (!this.#used.has(key)) {
      this.#hold(key, block.length);
      this.#blocks.delete(key);
      this.#blocks.set(key, block);
    }
    return block;
  }

  /** Marks a block as part of the query, so it stays until the query ends. */
  #hold(key: string, bytes: number): void {
    if (this.#used.has(key)) return;
    this.#used.add(key);
    this.#usedBytes += bytes;
    if (this.#usedBytes > this.#limit) throw new TooMuchData(this.#limit);
  }
}
