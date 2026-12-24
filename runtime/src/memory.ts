// A Device in memory: what a pod has outside its volume.

import type { Device } from './volume.ts';

const CHUNK = 64 << 10;

export class MemoryDevice implements Device {
  readonly #chunks: Uint8Array[] = [];
  #size = 0;

  read(into: Uint8Array, { at }: { at: number }): number {
    const length = Math.max(0, Math.min(into.byteLength, this.#size - at));
    this.#each(at, length, (chunk, from, offset, n) => into.set(chunk.subarray(from, from + n), offset));
    return length;
  }

  write(from: Uint8Array, { at }: { at: number }): number {
    const end = at + from.byteLength;
    while (this.#chunks.length * CHUNK < end) this.#chunks.push(new Uint8Array(CHUNK));
    this.#size = Math.max(this.#size, end);
    this.#each(at, from.byteLength, (chunk, to, offset, n) => chunk.set(from.subarray(offset, offset + n), to));
    return from.byteLength;
  }

  truncate(size: number): void {
    this.#chunks.length = Math.min(this.#chunks.length, Math.ceil(size / CHUNK));
    if (size < this.#size) this.#chunks.at(-1)?.fill(0, size % CHUNK || CHUNK);
    while (this.#chunks.length * CHUNK < size) this.#chunks.push(new Uint8Array(CHUNK));
    this.#size = size;
  }

  getSize(): number {
    return this.#size;
  }

  flush(): void {}
  close(): void {}

  #each(at: number, length: number, f: (chunk: Uint8Array, from: number, offset: number, n: number) => void): void {
    for (let done = 0; done < length; ) {
      const from = (at + done) % CHUNK;
      const n = Math.min(CHUNK - from, length - done);
      const chunk = this.#chunks[Math.floor((at + done) / CHUNK)];
      if (chunk) f(chunk, from, done, n);
      done += n;
    }
  }
}
