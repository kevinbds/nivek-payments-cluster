// A PodConn as a pair of promises: read the next chunk, write and wait for room.

import type { PodConn } from './types.ts';

/** Bytes one side may have in flight. The same value as in internal/platform/net_js.go. */
export const WINDOW = 1 << 20;
/**
 * Room worth sending into. Filling every gap at once would cut the data in the
 * size of the last credit, and the pieces would never grow again.
 */
const WORTH_SENDING = WINDOW / 16;

export class ConnReset extends Error {
  constructor(message = 'connection reset by peer') {
    super(message);
    this.name = 'ConnReset';
  }
}

interface Waiter<T> {
  resolve(value: T): void;
  reject(reason: unknown): void;
}

export class Stream {
  readonly #conn: PodConn;
  readonly #in: Uint8Array[] = [];
  readonly #readers: Waiter<Uint8Array | null>[] = [];
  readonly #writers: Waiter<void>[] = [];
  readonly #ended: (() => void)[] = [];
  #room = WINDOW;
  #eof = false;
  #failure: { reason: unknown } | null = null;
  #closed = false;

  constructor(conn: PodConn) {
    this.#conn = conn;
    conn.bind(
      (b) => this.#receive(b),
      (n) => {
        this.#room += n;
        this.#wakeWriters();
      },
      (reset) => (reset ? this.#fail(new ConnReset()) : this.#end()),
    );
  }

  /** Next chunk, or null when the peer finished writing. Rejects when the connection breaks. */
  read(): Promise<Uint8Array | null> {
    const chunk = this.#in.shift();
    if (chunk) {
      // Credit goes back only now, so a slow reader slows the sender down.
      if (!this.#failure) this.#conn.credit(chunk.byteLength);
      return Promise.resolve(chunk);
    }
    // After the end, a reset only matters to whoever writes. Closing here is different: it dropped data.
    if (this.#eof && !this.#closed) return Promise.resolve(null);
    if (this.#failure) return Promise.reject(this.#failure.reason);
    return new Promise((resolve, reject) => this.#readers.push({ resolve, reject }));
  }

  /** Resolves when every byte was handed to the network. The bytes are copied: the caller keeps the buffer. */
  async write(bytes: Uint8Array): Promise<void> {
    for (let at = 0; at < bytes.byteLength; ) {
      if (this.#failure) throw this.#failure.reason;
      const left = bytes.byteLength - at;
      if (this.#room < Math.min(left, WORTH_SENDING)) {
        await new Promise<void>((resolve, reject) => this.#writers.push({ resolve, reject }));
        continue;
      }
      const n = Math.min(this.#room, left);
      this.#room -= n;
      this.#conn.send(bytes.slice(at, at + n));
      at += n;
    }
    if (this.#failure) throw this.#failure.reason;
  }

  /** Runs once when the peer stops writing or the connection breaks. */
  onEnd(callback: () => void): void {
    if (this.#eof || this.#failure) callback();
    else this.#ended.push(callback);
  }

  closeWrite(): void {
    if (!this.#closed) this.#conn.closeWrite();
  }

  /** Reads and writes fail with the reason from here on, the ones that wait included. */
  close(reason: unknown = new Error('connection closed')): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#in.length = 0;
    this.#conn.close();
    this.#fail(reason);
  }

  #receive(b: Uint8Array): void {
    const reader = this.#readers.shift();
    if (!reader) {
      this.#in.push(b);
      return;
    }
    this.#conn.credit(b.byteLength);
    reader.resolve(b);
  }

  #end(): void {
    this.#eof = true;
    for (const r of this.#readers.splice(0)) r.resolve(null);
    for (const f of this.#ended.splice(0)) f();
  }

  #fail(reason: unknown): void {
    if (this.#failure) return;
    this.#failure = { reason };
    for (const w of [...this.#readers.splice(0), ...this.#writers.splice(0)]) w.reject(reason);
    for (const f of this.#ended.splice(0)) f();
  }

  #wakeWriters(): void {
    for (const w of this.#writers.splice(0)) w.resolve();
  }
}
