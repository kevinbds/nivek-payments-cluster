// Volumes that remember enough to answer "what would be on the disk if the
// worker, or the whole machine, had stopped right now?".

import { MemoryDevice } from '../../../runtime/src/memory.ts';
import type { Device, Files } from '../../../runtime/src/volume.ts';

const SECTOR = 4096;

type Op = { at: number; bytes: Uint8Array } | { truncate: number };
type Before = (call: 'write' | 'truncate' | 'flush') => void;

export class FaultyDevice implements Device {
  /** What the process sees: the page cache of the operating system. */
  readonly #cache = new MemoryDevice();
  /** What survives a power cut for sure. */
  readonly #device = new MemoryDevice();
  #unflushed: Op[] = [];
  readonly #before: Before;

  constructor(before: Before) {
    this.#before = before;
  }

  getSize(): number {
    return this.#cache.getSize();
  }
  read(into: Uint8Array, options: { at: number }): number {
    return this.#cache.read(into, options);
  }
  write(from: Uint8Array, { at }: { at: number }): number {
    this.#before('write');
    this.#unflushed.push({ at, bytes: from.slice() });
    return this.#cache.write(from, { at });
  }
  truncate(size: number): void {
    this.#before('truncate');
    this.#cache.truncate(size);
    this.#unflushed.push({ truncate: size });
  }
  flush(): void {
    this.#before('flush');
    for (const op of this.#unflushed) apply(this.#device, op);
    this.#unflushed = [];
  }
  close(): void {}

  afterKill(): Device {
    return copy(this.#cache);
  }

  /** The device may have written any part of what was not flushed, in any order. */
  afterPowerCut(random: () => number): Device {
    const device = copy(this.#device);
    for (const op of this.#unflushed) {
      if ('truncate' in op) {
        if (random() < 0.5) apply(device, op);
        continue;
      }
      for (let done = 0; done < op.bytes.length; ) {
        const length = Math.min(op.bytes.length - done, SECTOR - ((op.at + done) % SECTOR));
        if (random() < 0.5) device.write(op.bytes.subarray(done, done + length), { at: op.at + done });
        done += length;
      }
    }
    return device;
  }
}

function apply(device: Device, op: Op): void {
  if ('truncate' in op) device.truncate(op.truncate);
  else device.write(op.bytes, op);
}

function copy(device: Device): MemoryDevice {
  const bytes = new Uint8Array(device.getSize());
  device.read(bytes, { at: 0 });
  const out = new MemoryDevice();
  out.write(bytes, { at: 0 });
  return out;
}

export class FaultyFiles implements Files {
  readonly data: FaultyDevice;
  readonly logs: [FaultyDevice, FaultyDevice];

  /** `before` runs ahead of every call that changes the disk, which fails if it throws. */
  constructor(before: Before) {
    this.data = new FaultyDevice(before);
    this.logs = [new FaultyDevice(before), new FaultyDevice(before)];
  }

  afterKill(): Files {
    const [first, second] = this.logs;
    return { data: this.data.afterKill(), logs: [first.afterKill(), second.afterKill()] };
  }

  afterPowerCut(random: () => number): Files {
    const [first, second] = this.logs;
    return { data: this.data.afterPowerCut(random), logs: [first.afterPowerCut(random), second.afterPowerCut(random)] };
  }
}

/** Numbers that look random and repeat with the same seed. */
export function randomFrom(seed: number): () => number {
  return () => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
  };
}
