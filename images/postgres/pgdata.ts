// PGDATA on a pod volume. The volume keeps what Postgres needs from a disk: a
// write that returned survives the death of the worker, and what was fsynced
// survives a power cut. This file adapts it to PGlite and adds two things:
// the first boot, and one flush shared by several commits.

import { BaseFilesystem, type FsStats } from '@electric-sql/pglite/basefs';
import { BLOCK, FsError, type Inode, S_IFDIR, S_IFREG, type Volume } from '../../runtime/src/volume.ts';

/** Where the data directory lives in the volume. */
const HOME = 'pgdata';

/** Values of errno in Emscripten. */
const errno: Record<string, number> = { EBADF: 8, EBUSY: 10, EEXIST: 20, EINVAL: 28, EIO: 29, EISDIR: 31, ENOENT: 44, ENOSPC: 51, ENOTDIR: 54, ENOTEMPTY: 55, EPERM: 63 };

/** A data directory that already went through initdb. Files point into one blob. */
export interface Seed {
  dirs: [path: string, mode: number][];
  files: [path: string, mode: number, offset: number, size: number][];
}

interface Handle {
  node: Inode;
  wal: boolean;
}

export class PgData extends BaseFilesystem {
  /** With true, an fsync only marks the disk until `settle` or the next write that depends on it. */
  deferred = false;
  readonly stats = { flushes: 0, flushMs: 0, walBytes: 0 };
  readonly #volume: Volume;
  readonly #handles = new Map<number, Handle>();
  #lastHandle = 0;
  #owed = false;
  /** Why a flush failed. What it lost stays lost, although the next one may succeed. */
  #broken: unknown = null;

  constructor(volume: Volume) {
    super();
    this.#volume = volume;
  }

  /** False on a new volume, and on one whose first boot did not finish. */
  get exists(): boolean {
    return this.#volume.root.entries?.has(HOME) ?? false;
  }

  /** Fills a new volume. The rename at the end makes it all or nothing. */
  create(seed: Seed, blob: Uint8Array): void {
    const v = this.#volume;
    const temporary = `${HOME}.new`;
    if (v.root.entries?.has(temporary)) remove(v, [temporary]);
    v.create([temporary], S_IFDIR | 0o700);
    for (const [path, mode] of seed.dirs) v.create([temporary, ...split(path)], S_IFDIR | mode);
    for (const [path, mode, offset, size] of seed.files) {
      v.write(v.create([temporary, ...split(path)], S_IFREG | mode), blob.subarray(offset, offset + size), 0);
    }
    v.sync();
    v.rename([temporary], [HOME]);
    v.sync();
  }

  /** The opposite of `create`. */
  export(): { seed: Seed; blob: Uint8Array } {
    const seed: Seed = { dirs: [], files: [] };
    const contents: Uint8Array[] = [];
    let offset = 0;
    const walk = (dir: Inode, path: string): void => {
      for (const [name, node] of dir.entries ?? []) {
        const at = path ? `${path}/${name}` : name;
        if (node.entries) {
          seed.dirs.push([at, node.mode & 0o777]);
          walk(node, at);
          continue;
        }
        const bytes = new Uint8Array(node.size);
        this.#volume.read(node, bytes, 0);
        contents.push(bytes);
        seed.files.push([at, node.mode & 0o777, offset, node.size]);
        offset += node.size;
      }
    };
    walk(this.#volume.lookup([HOME]), '');
    const blob = new Uint8Array(offset);
    contents.forEach((bytes, i) => blob.set(bytes, seed.files[i]?.[2]));
    return { seed, blob };
  }

  usedBytes(): number {
    return this.#volume.usage().used * BLOCK;
  }

  /** True when a commit was written but is not on the device yet. */
  get owesFlush(): boolean {
    return this.#owed;
  }

  /** Pays a deferred fsync. */
  settle(): void {
    if (this.#owed) this.#flush();
  }

  // PGlite calls the methods below through its Emscripten adapter.

  override async init(...args: Parameters<BaseFilesystem['init']>): ReturnType<BaseFilesystem['init']> {
    if (!this.exists) this.#volume.create([HOME], S_IFDIR | 0o700);
    const { emscriptenOpts } = await super.init(...args);
    const mounted = (mod: { FS: unknown }): void => {
      // The adapter has no fsync, which Emscripten takes as success. All its
      // files share one table of operations: add the missing one.
      const { node } = (mod.FS as EmscriptenLookup).lookupPath('/pglite/data');
      node.stream_ops.fsync = () => {
        try {
          if (this.deferred) this.#owed = true;
          else this.#flush();
          return 0;
        } catch (err) {
          console.error('fsync failed:', err);
          return errno['EIO'] ?? 1;
        }
      };
    };
    return { emscriptenOpts: { ...emscriptenOpts, preRun: [...(emscriptenOpts.preRun ?? []), mounted] } };
  }

  override async closeFs(): Promise<void> {
    this.#volume.close();
  }

  open(path: string): number {
    const node = this.#lookup(path);
    if (node.entries) throw fail('EISDIR');
    this.#volume.retain(node);
    this.#handles.set(++this.#lastHandle, { node, wal: path.startsWith('/pg_wal/') });
    return this.#lastHandle;
  }

  close(fd: number): void {
    const { node } = this.#handle(fd);
    this.#handles.delete(fd);
    attempt(() => this.#volume.release(node));
  }

  read(fd: number, buffer: Uint8Array, offset: number, length: number, position: number): number {
    const into = new Uint8Array(buffer.buffer, buffer.byteOffset + offset, length);
    return attempt(() => this.#volume.read(this.#handle(fd).node, into, position));
  }

  /** The adapter passes the ArrayBuffer here, despite the declared type. */
  write(fd: number, buffer: Uint8Array | ArrayBuffer, offset: number, length: number, position: number): number {
    const { node, wal } = this.#handle(fd);
    const bytes = ArrayBuffer.isView(buffer) ? buffer.subarray(offset, offset + length) : new Uint8Array(buffer, offset, length);
    // Postgres believes the log is on the device after an fsync, and may now
    // write the pages it describes. More log is the only thing that can go
    // ahead of a deferred flush.
    if (wal) this.stats.walBytes += length;
    attempt(() => {
      if (!wal) this.settle();
      this.#volume.write(node, bytes, position);
    });
    return length;
  }

  writeFile(path: string, data: string | Uint8Array, options?: { mode?: number }): void {
    const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : data;
    this.#change((v) => {
      const at = locate(path);
      const node = v.lookup(at.slice(0, -1)).entries?.get(at.at(-1) ?? '') ?? v.create(at, S_IFREG | ((options?.mode ?? 0o600) & 0o777));
      v.write(node, bytes, 0);
    });
  }

  truncate(path: string, size = 0): void {
    this.#change((v) => v.truncate(v.lookup(locate(path)), size));
  }

  unlink(path: string): void {
    this.#change((v) => v.unlink(locate(path)));
  }

  rename(from: string, to: string): void {
    this.#change((v) => v.rename(locate(from), locate(to)));
  }

  mkdir(path: string, options?: { mode?: number }): void {
    this.#change((v) => v.create(locate(path), S_IFDIR | ((options?.mode ?? 0o700) & 0o777)));
  }

  rmdir(path: string): void {
    this.#change((v) => v.rmdir(locate(path)));
  }

  chmod(path: string, mode: number): void {
    this.#change((v) => v.setAttributes(v.lookup(locate(path)), { mode }));
  }

  readdir(path: string): string[] {
    const { entries } = this.#lookup(path);
    if (!entries) throw fail('ENOTDIR');
    return [...entries.keys()];
  }

  /** Postgres does not depend on times. */
  utimes(): void {}

  fstat(fd: number): FsStats {
    return stats(this.#handle(fd).node);
  }

  lstat(path: string): FsStats {
    return stats(this.#lookup(path));
  }

  #lookup(path: string): Inode {
    return attempt(() => this.#volume.lookup(locate(path)));
  }

  #handle(fd: number): Handle {
    const handle = this.#handles.get(fd);
    if (!handle) throw fail('EBADF');
    return handle;
  }

  #change(f: (volume: Volume) => void): void {
    attempt(() => {
      this.settle();
      f(this.#volume);
    });
  }

  #flush(): void {
    if (this.#broken) throw this.#broken;
    const start = performance.now();
    this.#owed = true;
    try {
      this.#volume.sync();
    } catch (err) {
      this.#broken = err;
      throw err;
    }
    this.#owed = false;
    this.stats.flushes++;
    this.stats.flushMs += performance.now() - start;
  }
}

interface EmscriptenLookup {
  lookupPath(path: string): { node: { stream_ops: { fsync?: () => number } } };
}

function split(path: string): string[] {
  return path.split('/').filter(Boolean);
}

function locate(path: string): string[] {
  return [HOME, ...split(path)];
}

function remove(volume: Volume, path: string[]): void {
  const { entries } = volume.lookup(path);
  if (!entries) return volume.unlink(path);
  for (const name of [...entries.keys()]) remove(volume, [...path, name]);
  volume.rmdir(path);
}

function fail(name: string): Error {
  return Object.assign(new Error(name), { code: errno[name] ?? errno['EIO'] });
}

/** Turns the errors of the volume into the numbers Emscripten expects. It would take any text for success. */
function attempt<T>(f: () => T): T {
  try {
    return f();
  } catch (err) {
    throw err instanceof FsError ? fail(err.code) : err;
  }
}

function stats(node: Inode): FsStats {
  const time = node.mtime;
  return { dev: 0, ino: node.ino, mode: node.mode, nlink: node.links, uid: 0, gid: 0, rdev: 0, size: node.size, blksize: BLOCK, blocks: Math.ceil(node.size / 512), atime: time, mtime: time, ctime: time };
}
