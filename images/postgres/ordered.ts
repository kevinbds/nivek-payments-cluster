import type { Device, Files } from '../../runtime/src/volume.ts';

/**
 * Makes the journal of a volume wait for the data it describes.
 *
 * A volume writes its journal right away, so a program that never calls fsync
 * keeps its files when the pod is killed. The price shows in a power cut: the
 * device may have stored that a file grew and not what was written there.
 * Postgres checks every page and would refuse such a file. It does call fsync
 * at each commit, so its journal can stay in memory until then, and a flush
 * stores the data before the journal.
 */
export function ordered({ data, logs }: Files): Files {
  return { data, logs: [new LazyDevice(logs[0]), new LazyDevice(logs[1])] };
}

class LazyDevice implements Device {
  readonly #device: Device;
  #waiting: { at: number; bytes: Uint8Array }[] = [];
  #size: number;

  constructor(device: Device) {
    this.#device = device;
    this.#size = device.getSize();
  }

  write(from: Uint8Array, { at }: { at: number }): number {
    this.#waiting.push({ at, bytes: from.slice() });
    this.#size = Math.max(this.#size, at + from.length);
    return from.length;
  }

  flush(): void {
    this.#store();
    this.#device.flush();
  }

  truncate(size: number): void {
    this.#store();
    this.#device.truncate(size);
    this.#size = size;
  }

  read(into: Uint8Array, options: { at: number }): number {
    this.#store();
    return this.#device.read(into, options);
  }

  getSize(): number {
    return this.#size;
  }

  close(): void {
    this.#store();
    this.#device.close();
  }

  #store(): void {
    for (let next = this.#waiting[0]; next; next = this.#waiting[0]) {
      for (let done = 0; done < next.bytes.length; ) {
        const n = this.#device.write(next.bytes.subarray(done), { at: next.at + done });
        if (n <= 0) throw new DOMException('the journal does not fit', 'QuotaExceededError');
        done += n;
      }
      this.#waiting.shift();
    }
  }
}
