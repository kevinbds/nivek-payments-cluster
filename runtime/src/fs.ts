// The Node-like `fs` that Go's js port calls (syscall/fs_js.go), over volumes.
//
// Everything lives in memory except what is below a mount point, which goes to
// a durable volume. volume.ts explains the layout on disk and why it is not one
// OPFS file per file. This file has only what is independent of storage: paths,
// descriptors and flags.

import { MemoryDevice } from './memory.ts';
import { FsError, type Inode, S_IFDIR, S_IFREG, Volume } from './volume.ts';

/** Linux values. Go reads them from fs.constants. */
const O_WRONLY = 0o1;
const O_RDWR = 0o2;
const O_CREAT = 0o100;
const O_EXCL = 0o200;
const O_TRUNC = 0o1000;
const O_APPEND = 0o2000;
const O_DIRECTORY = 0o200000;

type Callback = (err: Error | null, value?: unknown) => void;

interface Descriptor {
  volume: Volume;
  node: Inode;
  flags: number;
  position: number;
}

export interface Stats {
  dev: number;
  ino: number;
  mode: number;
  nlink: number;
  uid: number;
  gid: number;
  rdev: number;
  size: number;
  blksize: number;
  blocks: number;
  atimeMs: number;
  mtimeMs: number;
  ctimeMs: number;
  isDirectory(): boolean;
}

/** Same operations as fs.*Sync in Node. Throws FsError. */
export class FileSystem {
  readonly #root = Volume.memory(new MemoryDevice());
  readonly #mounts: { at: string[]; volume: Volume }[] = [];
  readonly #open = new Map<number, Descriptor>();
  #nextFd = 3;
  #cwd = '/';

  constructor() {
    this.mkdir('/tmp', 0o777);
  }

  /** Puts a volume at a path. The directory is created. */
  mount(path: string, volume: Volume): void {
    const at = this.resolve(path);
    if (at.length === 0) throw new Error('a volume cannot replace the root directory');
    for (let i = 1; i <= at.length; i++) {
      const dir = '/' + at.slice(0, i).join('/');
      if (!this.#exists(dir)) this.mkdir(dir, 0o755);
    }
    this.#mounts.push({ at, volume });
    this.#mounts.sort((a, b) => b.at.length - a.at.length);
  }

  cwd(): string {
    return this.#cwd;
  }

  chdir(path: string): void {
    if (!this.stat(path).isDirectory()) throw new FsError('ENOTDIR');
    this.#cwd = '/' + this.resolve(path).join('/');
  }

  open(path: string, flags: number, mode = 0o666): number {
    const { volume, parts } = this.#find(path);
    let node = tryLookup(volume, parts);
    if (node) {
      if (flags & O_CREAT && flags & O_EXCL) throw new FsError('EEXIST');
      if (node.entries && flags & (O_WRONLY | O_RDWR | O_CREAT | O_TRUNC)) throw new FsError('EISDIR');
      if (!node.entries && flags & O_DIRECTORY) throw new FsError('ENOTDIR');
      if (flags & O_TRUNC && node.size > 0) volume.truncate(node, 0);
    } else {
      if (!(flags & O_CREAT)) throw new FsError('ENOENT');
      node = volume.create(parts, S_IFREG | (mode & 0o777));
    }
    volume.retain(node);
    const fd = this.#nextFd++;
    this.#open.set(fd, { volume, node, flags, position: 0 });
    return fd;
  }

  close(fd: number): void {
    const { volume, node } = this.#descriptor(fd);
    this.#open.delete(fd);
    volume.release(node);
  }

  /** A null position reads from, and moves, the position of the descriptor. */
  read(fd: number, into: Uint8Array, position: number | null): number {
    if (fd === 0) return 0;
    const d = this.#descriptor(fd);
    if (d.flags & O_WRONLY) throw new FsError('EBADF');
    const n = d.volume.read(d.node, into, position ?? d.position);
    if (position === null) d.position += n;
    return n;
  }

  write(fd: number, from: Uint8Array, position: number | null): number {
    const d = this.#descriptor(fd);
    if (!(d.flags & (O_WRONLY | O_RDWR))) throw new FsError('EBADF');
    const at = d.flags & O_APPEND ? d.node.size : (position ?? d.position);
    d.volume.write(d.node, from, at);
    if (position === null) d.position = at + from.byteLength;
    return from.byteLength;
  }

  fsync(fd: number): void {
    this.#descriptor(fd).volume.sync();
  }

  ftruncate(fd: number, size: number): void {
    const d = this.#descriptor(fd);
    if (!(d.flags & (O_WRONLY | O_RDWR))) throw new FsError('EINVAL');
    d.volume.truncate(d.node, size);
  }

  truncate(path: string, size: number): void {
    const { volume, parts } = this.#find(path);
    volume.truncate(volume.lookup(parts), size);
  }

  fstat(fd: number): Stats {
    const d = this.#descriptor(fd);
    return stats(d.node, this.#device(d.volume));
  }

  stat(path: string): Stats {
    const { volume, parts } = this.#find(path);
    return stats(volume.lookup(parts), this.#device(volume));
  }

  mkdir(path: string, mode = 0o777): void {
    const { volume, parts } = this.#find(path);
    if (parts.length === 0) throw new FsError('EEXIST');
    volume.create(parts, S_IFDIR | (mode & 0o777));
  }

  readdir(path: string): string[] {
    const { volume, parts } = this.#find(path);
    const { entries } = volume.lookup(parts);
    if (!entries) throw new FsError('ENOTDIR');
    return [...entries.keys()];
  }

  unlink(path: string): void {
    const { volume, parts } = this.#find(path);
    volume.unlink(parts);
  }

  rmdir(path: string): void {
    const { volume, parts } = this.#find(path);
    volume.rmdir(parts);
  }

  rename(from: string, to: string): void {
    const a = this.#find(from);
    const b = this.#find(to);
    if (a.volume !== b.volume) throw new FsError('EXDEV');
    a.volume.rename(a.parts, b.parts);
  }

  link(path: string, to: string): void {
    const a = this.#find(path);
    const b = this.#find(to);
    if (a.volume !== b.volume) throw new FsError('EXDEV');
    a.volume.link(a.parts, b.parts);
  }

  chmod(path: string, mode: number): void {
    const { volume, parts } = this.#find(path);
    volume.setAttributes(volume.lookup(parts), { mode });
  }

  fchmod(fd: number, mode: number): void {
    const d = this.#descriptor(fd);
    d.volume.setAttributes(d.node, { mode });
  }

  utimes(path: string, mtimeSeconds: number): void {
    const { volume, parts } = this.#find(path);
    volume.setAttributes(volume.lookup(parts), { mtime: mtimeSeconds * 1000 });
  }

  /** Absolute path without dots, as a list of names. */
  resolve(path: string): string[] {
    const parts: string[] = [];
    for (const name of (path.startsWith('/') ? path : `${this.#cwd}/${path}`).split('/')) {
      if (name === '..') parts.pop();
      else if (name !== '' && name !== '.') parts.push(name);
    }
    return parts;
  }

  #find(path: string): { volume: Volume; parts: string[] } {
    const parts = this.resolve(path);
    for (const m of this.#mounts) {
      if (m.at.every((name, i) => parts[i] === name)) return { volume: m.volume, parts: parts.slice(m.at.length) };
    }
    return { volume: this.#root, parts };
  }

  #exists(path: string): boolean {
    const { volume, parts } = this.#find(path);
    return tryLookup(volume, parts) !== null;
  }

  #descriptor(fd: number): Descriptor {
    const d = this.#open.get(fd);
    if (!d) throw new FsError('EBADF');
    return d;
  }

  #device(volume: Volume): number {
    return 1 + this.#mounts.findIndex((m) => m.volume === volume);
  }
}

function tryLookup(volume: Volume, parts: string[]): Inode | null {
  try {
    return volume.lookup(parts);
  } catch (err) {
    if (err instanceof FsError && err.code === 'ENOENT') return null;
    throw err;
  }
}

function stats(node: Inode, dev: number): Stats {
  return {
    dev,
    ino: node.ino,
    mode: node.mode,
    nlink: node.links,
    uid: 0,
    gid: 0,
    rdev: 0,
    size: node.size,
    blksize: 4096,
    blocks: Math.ceil(node.size / 512),
    atimeMs: node.mtime,
    mtimeMs: node.mtime,
    ctimeMs: node.mtime,
    isDirectory: () => node.entries !== null,
  };
}

/** Where descriptors 1 and 2 go. `runtime` is true for what the Go runtime prints itself, such as a panic. */
export type Output = (stream: 'stdout' | 'stderr', bytes: Uint8Array, runtime: boolean) => void;

/** Longest time a pod works on files without looking at its network and timers. */
const TURN = 10;

/**
 * Runs callbacks after the caller returns. Go waits for them on a channel, and
 * calling one inside the call would run other goroutines on top of its stack.
 *
 * A microtask is the fastest way, but a program that goes from file to file
 * would never return to the event loop: no message would arrive, and even
 * terminate() would wait. So from time to time one of them is a real task.
 */
function fairQueue(): (callback: () => void) => void {
  const { port1, port2 } = new MessageChannel();
  const tasks: (() => void)[] = [];
  let turn = performance.now();
  port1.onmessage = () => {
    turn = performance.now();
    tasks.shift()?.();
  };
  return (callback) => {
    if (performance.now() - turn < TURN) return queueMicrotask(callback);
    tasks.push(callback);
    port2.postMessage(null);
  };
}

/** The object Go expects in globalThis.fs. */
export function nodeFs(files: FileSystem, output: Output): object {
  const later = fairQueue();
  const reply =
    <A extends unknown[]>(f: (...args: A) => unknown) =>
    (...args: [...A, Callback]): void => {
      const callback = args.pop() as Callback;
      let err: Error | null = null;
      let value: unknown;
      try {
        value = f(...(args as unknown as A));
      } catch (e) {
        // Go panics on an error without a code it knows.
        err = e instanceof FsError ? e : Object.assign(new Error(String(e)), { code: 'EIO' });
      }
      later(() => callback(err, value));
    };
  const refuse = (code: string) =>
    reply(() => {
      throw new FsError(code);
    });
  const none = reply(() => undefined);

  return {
    constants: { O_WRONLY, O_RDWR, O_CREAT, O_EXCL, O_TRUNC, O_APPEND, O_DIRECTORY },
    writeSync(fd: number, bytes: Uint8Array): number {
      output(fd === 1 ? 'stdout' : 'stderr', bytes, true);
      return bytes.byteLength;
    },
    write: reply((fd: number, bytes: Uint8Array, offset: number, length: number, position: number | null) => {
      const part = bytes.subarray(offset, offset + length);
      if (fd !== 1 && fd !== 2) return files.write(fd, part, position);
      output(fd === 1 ? 'stdout' : 'stderr', part, false);
      return length;
    }),
    read: reply((fd: number, into: Uint8Array, offset: number, length: number, position: number | null) =>
      files.read(fd, into.subarray(offset, offset + length), position),
    ),
    open: reply((path: string, flags: number, mode: number) => files.open(path, flags, mode)),
    close: reply((fd: number) => files.close(fd)),
    fsync: reply((fd: number) => files.fsync(fd)),
    fstat: reply((fd: number) => files.fstat(fd)),
    stat: reply((path: string) => files.stat(path)),
    lstat: reply((path: string) => files.stat(path)),
    mkdir: reply((path: string, mode: number) => files.mkdir(path, mode)),
    readdir: reply((path: string) => files.readdir(path)),
    unlink: reply((path: string) => files.unlink(path)),
    rmdir: reply((path: string) => files.rmdir(path)),
    rename: reply((from: string, to: string) => files.rename(from, to)),
    link: reply((path: string, to: string) => files.link(path, to)),
    truncate: reply((path: string, size: number) => files.truncate(path, size)),
    ftruncate: reply((fd: number, size: number) => files.ftruncate(fd, size)),
    chmod: reply((path: string, mode: number) => files.chmod(path, mode)),
    fchmod: reply((fd: number, mode: number) => files.fchmod(fd, mode)),
    utimes: reply((path: string, _atime: number, mtime: number) => files.utimes(path, mtime)),
    // There is one user, so ownership has nothing to change.
    chown: none,
    fchown: none,
    lchown: none,
    // No symbolic links, so nothing is one.
    readlink: refuse('EINVAL'),
    symlink: refuse('ENOSYS'),
  };
}
