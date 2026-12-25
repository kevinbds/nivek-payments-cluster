// A small journaled file system inside three opaque files.
//
// Why not one OPFS file per file? OPFS gives synchronous reads and writes only
// through access handles, and it has three gaps for a server that was written
// for a POSIX disk (NATS JetStream, an object store):
//
//   - no portable rename over an existing file (`move()` is not in every
//     browser, and is refused while a handle is open), yet "write a temporary
//     file, fsync, rename" is how both programs commit;
//   - opening a handle is asynchronous and Safari allows only a few hundred
//     at a time, while a stream has several files per consumer;
//   - an open file cannot be deleted.
//
// So a volume is `data`, cut in blocks of 4 KiB, and two journals that hold
// everything else: names, sizes and which blocks belong to which file. All
// three handles are opened once, when the pod starts. They are exclusive, which
// also gives the volume a single writer.
//
// Journal. One JSON array per line, preceded by its CRC-32. The first line is a
// snapshot with a generation number; the others are changes. When the journal
// grows too much, a new snapshot goes to the other file and is flushed before
// it is used, so at every instant one of the two is complete. Mounting takes
// the newest complete snapshot and applies changes until the first broken line.
//
// What a crash can do:
//
//   - The pod is killed (`terminate()`, or the page is closed). Every write
//     that returned is in the browser's files, in order, so nothing that
//     returned is lost, with or without fsync: the same as SIGKILL on Linux.
//   - The machine loses power. Whatever fsync covered is there: it flushes the
//     data first and the journal after. Blocks freed since the last flush are
//     not reused, because the journal on disk may still give them to the old
//     file. A file extended without fsync may end in old bytes, as in ext4 with
//     data=writeback.

/** The part of FileSystemSyncAccessHandle that a volume uses. Tests put memory behind it. */
export interface Device {
  read(into: Uint8Array, options: { at: number }): number;
  write(from: Uint8Array, options: { at: number }): number;
  truncate(size: number): void;
  getSize(): number;
  flush(): void;
  close(): void;
}

/** The files of a volume. Each is held by one worker at a time. */
export interface Files {
  data: Device;
  logs: [Device, Device];
}

export const BLOCK = 4096;
/** A file grows by its own size each time, up to this many blocks (1 MiB). */
const MAX_GROWTH = 256;
/** Freed blocks waiting for a flush before the volume asks for one (16 MiB). */
const MAX_FREED = 4096;
const MIN_COMPACTION = 1 << 20;

export const S_IFDIR = 0o040000;
export const S_IFREG = 0o100000;

/** A run of blocks: first block and length. */
type Run = [start: number, length: number];

export interface Inode {
  readonly ino: number;
  mode: number;
  mtime: number;
  size: number;
  links: number;
  /** Open descriptors. A file without names lives until the last one closes. */
  open: number;
  /** Null for a regular file. */
  entries: Map<string, Inode> | null;
  runs: Run[];
}

export class FsError extends Error {
  readonly code: string;

  constructor(code: string, message = code) {
    super(message);
    this.name = 'FsError';
    this.code = code;
  }
}

type Change =
  | ['new', ino: number, dir: number, name: string, mode: number, mtime: number]
  | ['link', ino: number, dir: number, name: string]
  | ['unlink', dir: number, name: string]
  | ['rename', dir: number, name: string, toDir: number, toName: string]
  | ['set', ino: number, size: number, mode: number, mtime: number]
  | ['grow', ino: number, start: number, length: number]
  | ['cut', ino: number, blocks: number];

interface Snapshot {
  generation: number;
  next: number;
  files: [ino: number, mode: number, mtime: number, size: number, runs: Run[]][];
  dirs: [ino: number, mode: number, mtime: number, entries: [string, number][]][];
}

const ROOT = 1;
const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class Volume {
  readonly #data: Device;
  readonly #logs: [Device, Device] | null;
  readonly #inodes = new Map<number, Inode>();
  readonly #free: Run[] = [];
  /** Free, but the journal on disk may not know yet. */
  #freed: Run[] = [];
  #freedBlocks = 0;
  /** Blocks from here on were never used. */
  #end = 0;
  #next = ROOT + 1;

  #compactAt = MIN_COMPACTION;
  #dataDirty = false;
  #logDirty = false;
  #generation = 0;
  #active = 0;
  #logSize = 0;
  #snapshotSize = 0;
  /** Size of the journal that makes it worth trying again, after a new one did not fit on the disk. */
  #retryAt = 0;
  #pending: string[] = [];
  /** The journal missed a change because the disk was full: only a new snapshot can fix it. */
  #behind = false;
  /** Files whose time changed without the journal knowing. */
  readonly #touched = new Set<Inode>();

  private constructor(data: Device, logs: [Device, Device] | null) {
    this.#data = data;
    this.#logs = logs;
    this.#inodes.set(ROOT, inode(ROOT, S_IFDIR | 0o755, Date.now()));
    this.root.links = 1;
  }

  /** A volume that forgets everything with the pod. */
  static memory(data: Device): Volume {
    return new Volume(data, null);
  }

  /** Opens a volume, creating it when the files are empty. `compactAt` is the journal size that starts a new one. */
  static mount({ data, logs }: Files, compactAt = MIN_COMPACTION): Volume {
    const v = new Volume(data, logs);
    v.#compactAt = compactAt;
    const found = logs.map(readLog);
    const newest = (found[1]?.snapshot.generation ?? 0) > (found[0]?.snapshot.generation ?? 0) ? 1 : 0;
    const log = found[newest];
    if (log) {
      v.#restore(log.snapshot);
      for (const c of log.changes) v.#replay(c);
      v.#rebuildFree();
      v.#active = newest;
      v.#generation = log.snapshot.generation;
    } else if (logs.some((l) => l.getSize() > 0) && data.getSize() > 0) {
      // Starting over would erase what may still be recoverable.
      throw new FsError('EIO', 'volume has data but no readable journal');
    }
    // Begins a clean journal, whatever the state of the tail of the old one.
    v.#compact();
    return v;
  }

  get root(): Inode {
    return this.#node(ROOT);
  }

  lookup(path: readonly string[]): Inode {
    let at = this.root;
    for (const name of path) {
      if (!at.entries) throw new FsError('ENOTDIR');
      const next = at.entries.get(name);
      if (!next) throw new FsError('ENOENT');
      at = next;
    }
    return at;
  }

  create(path: readonly string[], mode: number): Inode {
    const [dir, name] = this.#slot(path);
    if (dir.entries.has(name)) throw new FsError('EEXIST');
    const node = inode(this.#next++, mode, Date.now());
    this.#inodes.set(node.ino, node);
    this.#attach(dir, name, node);
    this.#log(['new', node.ino, dir.ino, name, mode, node.mtime]);
    this.#finish();
    return node;
  }

  link(path: readonly string[], to: readonly string[]): void {
    const node = this.lookup(path);
    if (node.entries) throw new FsError('EPERM');
    const [dir, name] = this.#slot(to);
    if (dir.entries.has(name)) throw new FsError('EEXIST');
    this.#attach(dir, name, node);
    this.#log(['link', node.ino, dir.ino, name]);
    this.#finish();
  }

  unlink(path: readonly string[]): void {
    const [dir, name] = this.#slot(path);
    const node = dir.entries.get(name);
    if (!node) throw new FsError('ENOENT');
    if (node.entries) throw new FsError('EISDIR');
    this.#detach(dir, name);
  }

  rmdir(path: readonly string[]): void {
    const [dir, name] = this.#slot(path);
    const node = dir.entries.get(name);
    if (!node) throw new FsError('ENOENT');
    if (!node.entries) throw new FsError('ENOTDIR');
    if (node.entries.size > 0) throw new FsError('ENOTEMPTY');
    this.#detach(dir, name);
  }

  rename(from: readonly string[], to: readonly string[]): void {
    const [dir, name] = this.#slot(from);
    const node = dir.entries.get(name);
    if (!node) throw new FsError('ENOENT');
    const [toDir, toName] = this.#slot(to);
    if (node.entries && to.length > from.length && from.every((part, i) => part === to[i])) throw new FsError('EINVAL');
    const old = toDir.entries.get(toName);
    if (old === node) return;
    if (old?.entries && !node.entries) throw new FsError('EISDIR');
    if (old && !old.entries && node.entries) throw new FsError('ENOTDIR');
    if (old?.entries && old.entries.size > 0) throw new FsError('ENOTEMPTY');
    // One line in the journal: after a crash the name is the old file or the new one.
    this.#log(['rename', dir.ino, name, toDir.ino, toName]);
    this.#move(dir, name, toDir, toName);
    this.#finish();
  }

  read(node: Inode, into: Uint8Array, at: number): number {
    if (node.entries) throw new FsError('EISDIR');
    const length = Math.min(into.byteLength, node.size - at);
    if (length <= 0) return 0;
    this.#eachPart(node, at, length, (device, offset, n) => {
      const part = into.subarray(offset, offset + n);
      const got = this.#data.read(part, { at: device });
      // Blocks at the end of the device that were allocated and never written.
      if (got < n) part.fill(0, got);
    });
    return length;
  }

  write(node: Inode, from: Uint8Array, at: number): void {
    if (node.entries) throw new FsError('EISDIR');
    if (from.byteLength === 0) return;
    const end = at + from.byteLength;
    node.mtime = Date.now();
    if (end <= node.size) {
      this.#touched.add(node);
      this.#put(node, from, at);
      return;
    }
    this.#reserve(node, end);
    if (at > node.size) this.#zero(node, node.size, at);
    this.#put(node, from, at);
    // The journal comes last: a crash before it leaves the old size.
    node.size = end;
    this.#set(node);
    this.#finish();
  }

  truncate(node: Inode, size: number): void {
    if (node.entries) throw new FsError('EISDIR');
    if (size < 0) throw new FsError('EINVAL');
    node.mtime = Date.now();
    if (size > node.size) {
      this.#reserve(node, size);
      this.#zero(node, node.size, size);
    }
    node.size = size;
    this.#set(node);
    this.#trim(node);
    this.#finish();
  }

  setAttributes(node: Inode, change: { mode?: number; mtime?: number }): void {
    if (change.mode !== undefined) node.mode = (node.mode & ~0o7777) | (change.mode & 0o7777);
    if (change.mtime !== undefined) node.mtime = change.mtime;
    this.#set(node);
    this.#finish();
  }

  retain(node: Inode): void {
    node.open++;
  }

  /** A descriptor was closed. */
  release(node: Inode): void {
    node.open--;
    if (node.open > 0) return;
    if (node.links === 0) {
      this.#drop(node);
    } else if (!node.entries) {
      if (this.#touched.has(node)) this.#set(node);
      this.#trim(node); // Gives back what was reserved for growth.
    }
    this.#finish();
  }

  /** Everything written so far survives a power loss, except the time of files written in place. */
  sync(): void {
    if (!this.#logs) return;
    this.#commit();
    guard(() => {
      if (this.#dataDirty) this.#data.flush();
      this.#dataDirty = false;
      if (this.#logDirty) this.#activeLog().flush();
      this.#logDirty = false;
    });
    this.#reuseFreed();
  }

  close(): void {
    this.sync();
    this.#data.close();
    this.#logs?.forEach((l) => l.close());
  }

  /** Blocks in use and blocks the device has, for tests and metrics. */
  usage(): { used: number; total: number } {
    let used = 0;
    for (const n of this.#inodes.values()) for (const [, length] of n.runs) used += length;
    return { used, total: this.#end };
  }

  /** Fails when two files share a block or a block is lost. */
  check(): void {
    const all = [...this.#free, ...this.#freed];
    for (const n of this.#inodes.values()) {
      all.push(...n.runs);
      if (!n.entries && n.size > capacity(n) * BLOCK) throw new Error(`inode ${n.ino} is larger than its blocks`);
    }
    all.sort((a, b) => a[0] - b[0]);
    let at = 0;
    for (const [start, length] of all) {
      if (start !== at) throw new Error(start < at ? `block ${start} has two owners` : `block ${at} has no owner`);
      at = start + length;
    }
    if (at !== this.#end) throw new Error(`blocks end at ${at}, not at ${this.#end}`);
  }

  // ---- names

  #node(ino: number): Inode {
    const n = this.#inodes.get(ino);
    if (!n) throw new FsError('EIO', `journal names unknown inode ${ino}`);
    return n;
  }

  #dir(ino: number): Directory {
    const n = this.#node(ino);
    if (!isDirectory(n)) throw new FsError('EIO', `inode ${ino} is not a directory`);
    return n;
  }

  #slot(path: readonly string[]): [Directory, string] {
    const name = path.at(-1);
    if (name === undefined) throw new FsError('EBUSY'); // The root of the volume.
    const dir = this.lookup(path.slice(0, -1));
    if (!isDirectory(dir)) throw new FsError('ENOTDIR');
    return [dir, name];
  }

  #attach(dir: Directory, name: string, node: Inode): void {
    dir.entries.set(name, node);
    node.links++;
  }

  #detach(dir: Directory, name: string): void {
    this.#log(['unlink', dir.ino, name]);
    this.#remove(dir, name);
    this.#finish();
  }

  #remove(dir: Directory, name: string): void {
    const node = dir.entries.get(name);
    if (!node) throw new FsError('EIO', `journal removes unknown name ${name}`);
    dir.entries.delete(name);
    node.links--;
    if (node.links === 0 && node.open === 0) this.#drop(node);
  }

  #move(dir: Directory, name: string, toDir: Directory, toName: string): void {
    const node = dir.entries.get(name);
    if (!node) throw new FsError('EIO', `journal renames unknown name ${name}`);
    if (toDir.entries.has(toName)) this.#remove(toDir, toName);
    dir.entries.delete(name);
    toDir.entries.set(toName, node);
  }

  #drop(node: Inode): void {
    this.#inodes.delete(node.ino);
    this.#touched.delete(node);
    this.#discard(node.runs.splice(0));
  }

  // ---- blocks

  #reserve(node: Inode, size: number): void {
    const have = capacity(node);
    const need = Math.ceil(size / BLOCK) - have;
    if (need <= 0) return;
    let want = Math.max(need, Math.min(have, MAX_GROWTH));
    let missing = need;
    while (missing > 0) {
      const last = node.runs.at(-1);
      const run = this.#allocate(last ? last[0] + last[1] : -1, want, missing);
      append(node, run);
      if (node.links > 0) this.#log(['grow', node.ino, ...run]);
      want -= run[1];
      missing -= run[1];
    }
  }

  /** At most `want` blocks: right after `near` when possible, else a run that fits, else new ones. */
  #allocate(near: number, want: number, need: number): Run {
    let i = this.#free.findIndex((r) => r[0] === near);
    if (i < 0 && near === this.#end) return this.#extend(want);
    if (i < 0) i = this.#free.findIndex((r) => r[1] >= want);
    if (i < 0) i = this.#free.findIndex((r) => r[1] >= need);
    const run = this.#free[i];
    if (!run) return this.#extend(want);
    const n = Math.min(run[1], want);
    const out: Run = [run[0], n];
    if (n === run[1]) this.#free.splice(i, 1);
    else {
      run[0] += n;
      run[1] -= n;
    }
    return out;
  }

  #extend(n: number): Run {
    const run: Run = [this.#end, n];
    this.#end += n;
    return run;
  }

  /** Frees the blocks past the end of the file. */
  #trim(node: Inode): void {
    const keep = Math.ceil(node.size / BLOCK);
    if (capacity(node) <= keep) return;
    if (node.links > 0) this.#log(['cut', node.ino, keep]);
    this.#discard(cut(node, keep));
  }

  #discard(runs: Run[]): void {
    this.#freed.push(...runs);
    for (const r of runs) this.#freedBlocks += r[1];
  }

  /** Only after a flush: until then the journal on disk may give these blocks to their old file. */
  #reuseFreed(): void {
    for (const r of this.#freed) insert(this.#free, r);
    this.#freed = [];
    this.#freedBlocks = 0;
    const last = this.#free.at(-1);
    if (last && last[0] + last[1] === this.#end) {
      this.#free.pop();
      this.#end = last[0];
    }
  }

  #rebuildFree(): void {
    const used: Run[] = [];
    for (const n of this.#inodes.values()) used.push(...n.runs);
    used.sort((a, b) => a[0] - b[0]);
    this.#free.length = 0;
    this.#freed = [];
    this.#freedBlocks = 0;
    let at = 0;
    for (const [start, length] of used) {
      if (start < at) throw new FsError('EIO', `block ${start} has two owners`);
      if (start > at) this.#free.push([at, start - at]);
      at = start + length;
    }
    this.#end = at;
  }

  // ---- bytes

  #put(node: Inode, from: Uint8Array, at: number): void {
    this.#dataDirty = true;
    this.#eachPart(node, at, from.byteLength, (device, offset, n) => writeAll(this.#data, from.subarray(offset, offset + n), device));
  }

  #zero(node: Inode, from: number, to: number): void {
    const zeros = new Uint8Array(Math.min(to - from, 1 << 20));
    for (let at = from; at < to; at += zeros.byteLength) this.#put(node, zeros.subarray(0, Math.min(zeros.byteLength, to - at)), at);
  }

  /** Splits a range of the file in ranges of the device. */
  #eachPart(node: Inode, at: number, length: number, f: (device: number, offset: number, n: number) => void): void {
    let skip = at;
    let done = 0;
    for (const [start, blocks] of node.runs) {
      const bytes = blocks * BLOCK;
      if (skip >= bytes) {
        skip -= bytes;
        continue;
      }
      const n = Math.min(bytes - skip, length - done);
      f(start * BLOCK + skip, done, n);
      done += n;
      skip = 0;
      if (done === length) return;
    }
    throw new FsError('EIO', `inode ${node.ino} has no block at ${at + done}`);
  }

  // ---- journal

  #set(node: Inode): void {
    this.#touched.delete(node);
    if (node.links > 0) this.#log(['set', node.ino, node.size, node.mode, node.mtime]);
  }

  #log(change: Change): void {
    if (this.#logs) this.#pending.push(line(change));
  }

  #activeLog(): Device {
    const log = this.#logs?.[this.#active];
    if (!log) throw new Error('volume without a journal');
    return log;
  }

  /** Ends every operation, when memory already has the new state. */
  #finish(): void {
    if (!this.#logs) {
      this.#reuseFreed();
      if (this.#data.getSize() > this.#end * BLOCK) this.#data.truncate(this.#end * BLOCK);
      return;
    }
    this.#commit();
    if (this.#logSize > Math.max(this.#compactAt, 3 * this.#snapshotSize, this.#retryAt)) this.#tidy();
    else if (this.#freedBlocks > MAX_FREED) this.sync();
  }

  /** A full disk is no reason to fail here: the operation is recorded, and the long journal is as good as a new one. */
  #tidy(): void {
    try {
      this.#compact();
    } catch (err) {
      if (!(err instanceof FsError) || err.code !== 'ENOSPC') throw err;
      this.#retryAt = this.#logSize + this.#compactAt;
    }
  }

  /** Writes the pending lines at once, so an operation is never half recorded. */
  #commit(): void {
    if (this.#behind) return this.#compact();
    if (this.#pending.length === 0) return;
    const bytes = encoder.encode(this.#pending.join(''));
    this.#pending = [];
    try {
      writeAll(this.#activeLog(), bytes, this.#logSize);
    } catch (err) {
      this.#behind = true;
      this.#activeLog().truncate(this.#logSize);
      throw err;
    }
    this.#logSize += bytes.byteLength;
    this.#logDirty = true;
  }

  /** Starts a journal in the other file. The current one stays valid until the end. */
  #compact(): void {
    if (!this.#logs) return;
    const target = this.#active === 0 ? 1 : 0;
    const log = this.#logs[target];
    const bytes = encoder.encode(line(this.#snapshot(this.#generation + 1)));
    guard(() => {
      this.#data.flush();
      this.#dataDirty = false;
      log.truncate(0);
    });
    try {
      writeAll(log, bytes, 0);
      guard(() => log.flush());
    } catch (err) {
      // Left here it could win at the next mount, over the journal that goes on taking the changes.
      guard(() => log.truncate(0));
      throw err;
    }
    this.#logDirty = false;
    this.#touched.clear();
    this.#generation++;
    this.#active = target;
    this.#logSize = this.#snapshotSize = bytes.byteLength;
    this.#retryAt = 0;
    this.#pending = [];
    this.#behind = false;
    this.#reuseFreed();
    if (this.#data.getSize() > this.#end * BLOCK) guard(() => this.#data.truncate(this.#end * BLOCK));
  }

  #snapshot(generation: number): Snapshot {
    const s: Snapshot = { generation, next: this.#next, files: [], dirs: [] };
    for (const n of this.#inodes.values()) {
      if (n.links === 0) continue; // Open, but without a name: it does not survive this pod.
      if (n.entries) s.dirs.push([n.ino, n.mode, n.mtime, Array.from(n.entries, ([name, e]) => [name, e.ino])]);
      else s.files.push([n.ino, n.mode, n.mtime, n.size, n.runs]);
    }
    return s;
  }

  #restore(s: Snapshot): void {
    this.#inodes.clear();
    this.#next = s.next;
    for (const [ino, mode, mtime, size, runs] of s.files) this.#inodes.set(ino, { ...inode(ino, mode, mtime), size, runs });
    for (const [ino, mode, mtime] of s.dirs) this.#inodes.set(ino, inode(ino, mode, mtime));
    for (const [ino, , , entries] of s.dirs) for (const [name, child] of entries) this.#attach(this.#dir(ino), name, this.#node(child));
    this.root.links = 1;
  }

  #replay(c: Change): void {
    switch (c[0]) {
      case 'new': {
        const [, ino, dir, name, mode, mtime] = c;
        const node = inode(ino, mode, mtime);
        this.#inodes.set(ino, node);
        this.#next = Math.max(this.#next, ino + 1);
        this.#attach(this.#dir(dir), name, node);
        return;
      }
      case 'link':
        return this.#attach(this.#dir(c[2]), c[3], this.#node(c[1]));
      case 'unlink':
        return this.#remove(this.#dir(c[1]), c[2]);
      case 'rename':
        return this.#move(this.#dir(c[1]), c[2], this.#dir(c[3]), c[4]);
      case 'set': {
        const node = this.#node(c[1]);
        [, , node.size, node.mode, node.mtime] = c;
        return;
      }
      case 'grow':
        append(this.#node(c[1]), [c[2], c[3]]);
        return;
      case 'cut':
        cut(this.#node(c[1]), c[2]);
        return;
    }
  }
}

type Directory = Inode & { entries: Map<string, Inode> };

function isDirectory(n: Inode): n is Directory {
  return n.entries !== null;
}

function inode(ino: number, mode: number, mtime: number): Inode {
  const entries = (mode & S_IFDIR) !== 0 ? new Map<string, Inode>() : null;
  return { ino, mode, mtime, size: 0, links: 0, open: 0, entries, runs: [] };
}

function capacity(n: Inode): number {
  let blocks = 0;
  for (const [, length] of n.runs) blocks += length;
  return blocks;
}

/** Adds blocks at the end of the file. */
function append(n: Inode, [start, length]: Run): void {
  const last = n.runs.at(-1);
  if (last && last[0] + last[1] === start) last[1] += length;
  else n.runs.push([start, length]);
}

/** Removes the blocks after the first `keep` ones and returns them. */
function cut(node: Inode, keep: number): Run[] {
  const out: Run[] = [];
  let extra = capacity(node) - keep;
  while (extra > 0) {
    const last = node.runs.at(-1);
    if (!last) break;
    const n = Math.min(extra, last[1]);
    out.push([last[0] + last[1] - n, n]);
    last[1] -= n;
    if (last[1] === 0) node.runs.pop();
    extra -= n;
  }
  return out;
}

/** Adds a run to a sorted list, joining it with its neighbours. */
function insert(list: Run[], run: Run): void {
  let lo = 0;
  let hi = list.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if ((list[mid]?.[0] ?? 0) < run[0]) lo = mid + 1;
    else hi = mid;
  }
  const before = list[lo - 1];
  const after = list[lo];
  const joinsBefore = before !== undefined && before[0] + before[1] === run[0];
  const joinsAfter = after !== undefined && run[0] + run[1] === after[0];
  if (joinsBefore && joinsAfter) {
    before[1] += run[1] + after[1];
    list.splice(lo, 1);
  } else if (joinsBefore) {
    before[1] += run[1];
  } else if (joinsAfter) {
    after[0] = run[0];
    after[1] += run[1];
  } else {
    list.splice(lo, 0, [...run]);
  }
}

function writeAll(device: Device, bytes: Uint8Array, at: number): void {
  for (let done = 0; done < bytes.byteLength; ) {
    const n = guard(() => device.write(bytes.subarray(done), { at: at + done }));
    if (n <= 0) throw new FsError('ENOSPC');
    done += n;
  }
}

/** Browser storage errors in the language of a file system. */
function guard<T>(f: () => T): T {
  try {
    return f();
  } catch (err) {
    if (err instanceof FsError) throw err;
    const name = err instanceof Error ? err.name : '';
    throw new FsError(name === 'QuotaExceededError' ? 'ENOSPC' : 'EIO', String(err));
  }
}

function line(value: Change | Snapshot): string {
  const json = JSON.stringify(value);
  return `${crc32(json).toString(16).padStart(8, '0')} ${json}\n`;
}

function readLog(device: Device): { snapshot: Snapshot; changes: Change[] } | null {
  const bytes = new Uint8Array(device.getSize());
  device.read(bytes, { at: 0 });
  const lines = decoder.decode(bytes).split('\n');
  lines.pop(); // What follows the last newline is empty or was cut by a crash.
  let snapshot: Snapshot | null = null;
  const changes: Change[] = [];
  for (const text of lines) {
    const json = text.slice(9);
    if (parseInt(text.slice(0, 8), 16) !== crc32(json)) break;
    // The checksum says these are the bytes `line` wrote, so the shape is known.
    if (snapshot) changes.push(JSON.parse(json) as Change);
    else snapshot = JSON.parse(json) as Snapshot;
  }
  return snapshot && { snapshot, changes };
}

const CRC_TABLE = Uint32Array.from({ length: 256 }, (_, n) => {
  let c = n;
  for (let i = 0; i < 8; i++) c = c & 1 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  return c;
});

function crc32(text: string): number {
  let c = 0xffffffff;
  for (const b of encoder.encode(text)) c = (CRC_TABLE[(c ^ b) & 0xff] ?? 0) ^ (c >>> 8);
  return (c ^ 0xffffffff) >>> 0;
}
