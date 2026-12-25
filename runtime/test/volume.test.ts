// The volume against a model, and against crashes at every write.

import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { FileSystem } from '../src/fs.ts';
import { MemoryDevice } from '../src/memory.ts';
import { type Device, FsError, Volume } from '../src/volume.ts';

const O_RDWR = 2;
const O_CREAT = 0o100;
const O_EXCL = 0o200;
const O_TRUNC = 0o1000;
const O_APPEND = 0o2000;
const text = (s: string) => new TextEncoder().encode(s);

/** One write to one of the three files of a volume, or a flush of it. */
type Effect = { file: number; at: number; bytes: Uint8Array } | { file: number; size: number } | { file: number; flush: true };

/** Remembers every effect in order, so a test can stop the world after any of them. */
class Tape {
  readonly effects: Effect[] = [];

  device(file: number): Device {
    const inner = new MemoryDevice();
    return {
      read: (into, o) => inner.read(into, o),
      getSize: () => inner.getSize(),
      write: (from, o) => {
        this.effects.push({ file, at: o.at, bytes: from.slice() });
        return inner.write(from, o);
      },
      truncate: (size) => {
        this.effects.push({ file, size });
        inner.truncate(size);
      },
      flush: () => void this.effects.push({ file, flush: true }),
      close: () => {},
    };
  }

  files(): [Device, Device, Device] {
    return [this.device(0), this.device(1), this.device(2)];
  }
}

function mount([data, a, b]: Device[], compactAt?: number): Volume {
  return Volume.mount({ data: data!, logs: [a!, b!] }, compactAt);
}

function mounted(v: Volume): FileSystem {
  const fs = new FileSystem();
  fs.mount('/data', v);
  return fs;
}

/** Everything a program can see: directories and the content of each file. */
function tree(fs: FileSystem, dir = '/data'): Record<string, string> {
  const out: Record<string, string> = {};
  for (const name of fs.readdir(dir).sort()) {
    const path = `${dir}/${name}`;
    if (fs.stat(path).isDirectory()) Object.assign(out, { [path + '/']: '' }, tree(fs, path));
    else out[path] = Buffer.from(contents(fs, path)).toString('latin1');
  }
  return out;
}

function contents(fs: FileSystem, path: string): Uint8Array {
  const fd = fs.open(path, 0);
  const out = new Uint8Array(fs.fstat(fd).size);
  assert.equal(fs.read(fd, out, 0), out.byteLength);
  fs.close(fd);
  return out;
}

function put(fs: FileSystem, path: string, bytes: Uint8Array, sync = false): void {
  const fd = fs.open(path, O_RDWR | O_CREAT | O_TRUNC);
  fs.write(fd, bytes, null);
  if (sync) fs.fsync(fd);
  fs.close(fd);
}

const code = (c: string) => (err: unknown) => err instanceof FsError && err.code === c;

describe('semantics', () => {
  const fresh = () => mounted(mount([new MemoryDevice(), new MemoryDevice(), new MemoryDevice()]));

  test('rename replaces a file that others have open', () => {
    const fs = fresh();
    put(fs, '/data/a', text('old'));
    const reader = fs.open('/data/a', 0);
    put(fs, '/data/a.tmp', text('new'));
    fs.rename('/data/a.tmp', '/data/a');
    assert.deepEqual(tree(fs), { '/data/a': 'new' });
    const got = new Uint8Array(3);
    fs.read(reader, got, 0);
    assert.deepEqual(got, text('old'), 'the open descriptor keeps the replaced file');
  });

  test('an unlinked file works until it is closed, then its space comes back', () => {
    const v = mount([new MemoryDevice(), new MemoryDevice(), new MemoryDevice()]);
    const fs = mounted(v);
    const fd = fs.open('/data/a', O_RDWR | O_CREAT);
    fs.write(fd, new Uint8Array(100_000).fill(1), null);
    fs.unlink('/data/a');
    assert.throws(() => fs.stat('/data/a'), code('ENOENT'));
    fs.write(fd, text('more'), null);
    assert.equal(fs.fstat(fd).size, 100_004);
    put(fs, '/data/b', new Uint8Array(100_000).fill(2));
    const got = new Uint8Array(1);
    fs.read(fd, got, 50_000);
    assert.equal(got[0], 1);
    fs.close(fd);
    v.sync();
    v.check();
    assert.equal(v.usage().used, 25, 'only b is left');
  });

  test('O_EXCL, O_APPEND and positions', () => {
    const fs = fresh();
    const fd = fs.open('/data/log', O_RDWR | O_CREAT | O_EXCL | O_APPEND);
    assert.throws(() => fs.open('/data/log', O_RDWR | O_CREAT | O_EXCL), code('EEXIST'));
    const other = fs.open('/data/log', O_RDWR | O_APPEND);
    fs.write(fd, text('one,'), null);
    fs.write(other, text('two,'), null);
    fs.write(fd, text('three'), null);
    assert.equal(tree(fs)['/data/log'], 'one,two,three');
    assert.throws(() => fs.write(fs.open('/data/log', 0), text('x'), null), code('EBADF'));
  });

  test('truncate and holes read as zeros, never as old bytes', () => {
    const fs = fresh();
    put(fs, '/data/dirt', new Uint8Array(50_000).fill(0xff));
    fs.unlink('/data/dirt');
    const fd = fs.open('/data/a', O_RDWR | O_CREAT);
    fs.fsync(fd); // From here the dirty blocks can be used again.
    fs.write(fd, text('abcdef'), 0);
    fs.ftruncate(fd, 3);
    fs.ftruncate(fd, 5);
    fs.write(fd, text('!'), 20_000);
    const got = contents(fs, '/data/a');
    assert.equal(got.byteLength, 20_001);
    assert.deepEqual(got.subarray(0, 5), Uint8Array.from([97, 98, 99, 0, 0]));
    assert.ok(got.subarray(3, 20_000).every((b) => b === 0));
  });

  test('errors have the codes of Linux', () => {
    const fs = fresh();
    fs.mkdir('/data/d');
    fs.mkdir('/data/d/e');
    put(fs, '/data/f', text('x'));
    assert.throws(() => fs.mkdir('/data/d'), code('EEXIST'));
    assert.throws(() => fs.mkdir('/data/no/d'), code('ENOENT'));
    assert.throws(() => fs.stat('/data/f/x'), code('ENOTDIR'));
    assert.throws(() => fs.rmdir('/data/d'), code('ENOTEMPTY'));
    assert.throws(() => fs.rmdir('/data/f'), code('ENOTDIR'));
    assert.throws(() => fs.rmdir('/data'), code('EBUSY'));
    assert.throws(() => fs.unlink('/data/d'), code('EISDIR'));
    assert.throws(() => fs.open('/data/d', O_RDWR), code('EISDIR'));
    assert.throws(() => fs.rename('/data/f', '/data/d'), code('EISDIR'));
    assert.throws(() => fs.rename('/data/d', '/data/f'), code('ENOTDIR'));
    assert.throws(() => fs.rename('/data/d', '/data/d/e/x'), code('EINVAL'));
    assert.throws(() => fs.rename('/data/f', '/tmp/f'), code('EXDEV'));
    assert.throws(() => fs.link('/data/f', '/data/d'), code('EEXIST'));
    assert.throws(() => fs.close(99), code('EBADF'));
  });

  test('a full disk fails the write and nothing else', () => {
    let room = Infinity;
    const limited = (): Device => {
      const d = new MemoryDevice();
      return {
        read: (b, o) => d.read(b, o),
        getSize: () => d.getSize(),
        truncate: (n) => d.truncate(n),
        flush: () => {},
        close: () => {},
        write: (b, o) => {
          if (o.at + b.byteLength > room) throw new DOMException('full', 'QuotaExceededError');
          return d.write(b, o);
        },
      };
    };
    const files = [limited(), limited(), limited()];
    const fs = mounted(mount(files));
    put(fs, '/data/a', text('kept'), true);
    room = 600; // Not even the journal can grow much.
    assert.throws(() => {
      for (let i = 0; i < 100; i++) put(fs, `/data/${i}`, text('x'));
    }, code('ENOSPC'));
    room = Infinity;
    put(fs, '/data/b', text('after'));
    const before = tree(fs);
    assert.equal(before['/data/a'], 'kept');
    assert.deepEqual(tree(mounted(mount(files))), before);
  });
});

/** A small deterministic generator, so a failure can be repeated. */
function random(seed: number): (n: number) => number {
  let s = seed;
  return (n) => {
    s = (Math.imul(s ^ (s >>> 15), 0x2c1b3c6d) + 0x9e3779b9) | 0;
    return ((s ^ (s >>> 13)) >>> 0) % n;
  };
}

/** Random operations of the kind JetStream and an object store do. */
function churn(fs: FileSystem, next: (n: number) => number, steps: number, after: (synced: boolean) => void): void {
  const names = Array.from({ length: 12 }, (_, i) => `/data/${['', 'x/', 'y/'][i % 3]}f${i}`);
  const open: number[] = [];
  for (const d of ['/data/x', '/data/y']) if (!fs.readdir('/data').includes(d.slice(6))) fs.mkdir(d);
  after(false);
  for (let i = 0; i < steps; i++) {
    const [a, b] = [names[next(names.length)]!, names[next(names.length)]!];
    const bytes = new Uint8Array(next(4) === 0 ? next(300_000) : next(9000)).fill(65 + next(26));
    let synced = false;
    try {
      switch (next(9)) {
        case 0:
          put(fs, a, bytes);
          break;
        case 1: {
          put(fs, a + '.tmp', bytes, true);
          after(true);
          fs.rename(a + '.tmp', a);
          after(false);
          break;
        }
        case 2:
        case 3: {
          const fd = fs.open(a, O_RDWR | O_CREAT | O_APPEND);
          after(false);
          fs.write(fd, bytes, null);
          if (next(3) === 0) open.push(fd);
          else {
            after(false);
            fs.close(fd);
          }
          break;
        }
        case 4:
          fs.unlink(a);
          break;
        case 5:
          fs.rename(a, b);
          break;
        case 6:
          fs.truncate(a, next(20_000));
          break;
        case 7: {
          const fd = open.pop();
          if (fd !== undefined) {
            fs.write(fd, bytes.subarray(0, 100), null);
            after(false);
            fs.fsync(fd);
            after(true);
            fs.close(fd);
            synced = true;
          }
          break;
        }
        case 8:
          fs.link(a, b);
          break;
      }
    } catch (err) {
      if (!(err instanceof FsError) || !['ENOENT', 'EEXIST'].includes(err.code)) throw err;
    }
    after(synced);
  }
}

describe('crashes', () => {
  for (const seed of [1, 2, 3, 4]) {
    test(`killed after any write, the volume holds a state that existed (seed ${seed})`, () => {
      const tape = new Tape();
      const files = tape.files();
      const next = random(seed);
      /** State of the tree when each number of effects had happened. */
      const states: { effects: number; tree: Record<string, string> }[] = [{ effects: 0, tree: {} }];
      // Mounted three times, and with a journal so small that it is replaced in the middle of the work.
      for (let life = 0; life < 3; life++) {
        const v = mount(files, 500);
        const fs = mounted(v);
        churn(fs, next, 40, () => {
          v.check();
          states.push({ effects: tape.effects.length, tree: tree(fs) });
        });
      }

      const disk = [new MemoryDevice(), new MemoryDevice(), new MemoryDevice()];
      for (let done = 0, at = 0; done <= tape.effects.length; done++) {
        while (states[at + 1] && states[at + 1]!.effects <= done) at++;
        const before = states[at]!;
        const later = before.effects === done ? before : (states[at + 1] ?? before);
        const again = mount(disk.map(clone));
        again.check();
        const got = tree(mounted(again));
        for (const name of new Set([...Object.keys(got), ...Object.keys(before.tree), ...Object.keys(later.tree)])) {
          // In the middle of an operation each name is as it was or as it will be. Empty is what O_TRUNC leaves.
          const allowed = [before.tree[name], later.tree[name]];
          const truncating = before !== later && got[name] === '';
          assert.ok(allowed.includes(got[name]) || truncating, `${name} is wrong after effect ${done} of ${tape.effects.length}`);
        }
        const e = tape.effects[done];
        if (e) apply(disk[e.file]!, e);
      }
    });

    test(`after a power loss, what fsync covered is there (seed ${seed})`, () => {
      const tape = new Tape();
      const v = mount(tape.files());
      const fs = mounted(v);
      const synced: { effects: number; tree: Record<string, string> }[] = [];
      let current: Record<string, string> = {};
      churn(fs, random(seed), 60, (now) => {
        current = tree(fs);
        if (now) synced.push({ effects: tape.effects.length, tree: current });
      });
      const next = random(seed + 100);
      assert.ok(synced.length > 3);
      for (const point of synced) {
        // Right after the flush, then with some of the later writes, in any order and torn.
        const disk = [new MemoryDevice(), new MemoryDevice(), new MemoryDevice()];
        for (const e of tape.effects.slice(0, point.effects)) apply(disk[e.file]!, e);
        assert.deepEqual(tree(mounted(mount(disk.map(clone)))), point.tree);
        for (let attempt = 0; attempt < 5; attempt++) {
          const lost = disk.map(clone);
          for (const e of tape.effects.slice(point.effects)) {
            if ('flush' in e) break; // Later flushes have their own point.
            if (!('bytes' in e) || next(2) === 0) continue;
            apply(lost[e.file]!, { ...e, bytes: e.bytes.subarray(0, next(e.bytes.byteLength + 1)) });
          }
          mount(lost).check();
        }
      }
    });
  }

  test('a file that was synced survives a power loss that lost everything later', () => {
    const tape = new Tape();
    const fs = mounted(mount(tape.files()));
    put(fs, '/data/keep', new Uint8Array(200_000).fill(7), true);
    const at = tape.effects.length;
    // Deleting it and writing others must not touch its blocks before a flush.
    fs.unlink('/data/keep');
    for (let i = 0; i < 20; i++) put(fs, `/data/${i}`, new Uint8Array(50_000).fill(9));
    const disk = [new MemoryDevice(), new MemoryDevice(), new MemoryDevice()];
    tape.effects.forEach((e, i) => {
      // The journal of the later operations did not reach the disk; their data did.
      if (i < at || e.file === 0) apply(disk[e.file]!, e);
    });
    const got = contents(mounted(mount(disk)), '/data/keep');
    assert.ok(got.byteLength === 200_000 && got.every((b) => b === 7));
  });
});

test('the journal is compacted and the file shrinks', () => {
  const files = [new MemoryDevice(), new MemoryDevice(), new MemoryDevice()];
  const v = mount(files);
  const fs = mounted(v);
  const fd = fs.open('/data/log', O_RDWR | O_CREAT | O_APPEND);
  for (let i = 0; i < 60_000; i++) fs.write(fd, text('0123456789'), null);
  assert.ok(files[1]!.getSize() < 2 << 20 && files[2]!.getSize() < 2 << 20, 'journals stay small');
  const size = files[0]!.getSize();
  fs.unlink('/data/log');
  fs.close(fd);
  const again = mount(files);
  assert.ok(files[0]!.getSize() < size);
  assert.deepEqual(again.usage(), { used: 0, total: 0 });
});

for (const step of ['written', 'flushed'] as const) {
  test(`a write that is recorded succeeds even when a new journal cannot be ${step}`, () => {
    let full = false;
    let refused = 0;
    const refuse = (when: boolean): void => {
      if (!full || !when) return;
      refused++;
      throw new DOMException('full', 'QuotaExceededError');
    };
    const files = [new MemoryDevice(), new MemoryDevice(), new MemoryDevice()];
    const devices = files.map((d, i): Device => ({
      read: (b, o) => d.read(b, o),
      getSize: () => d.getSize(),
      truncate: (n) => d.truncate(n),
      flush: () => refuse(step === 'flushed' && i > 0),
      close: () => {},
      write: (b, o) => {
        refuse(step === 'written' && i > 0 && o.at === 0);
        return d.write(b, o);
      },
    }));
    const longest = () => Math.max(files[1]!.getSize(), files[2]!.getSize());
    const fs = mounted(mount(devices, 1000));
    const fd = fs.open('/data/log', O_RDWR | O_CREAT | O_APPEND);
    const write = (times: number) => {
      for (let i = 0; i < times; i++) fs.write(fd, text('0123456789'), null);
    };
    full = true;
    write(200);
    assert.equal(fs.fstat(fd).size, 2000);
    assert.deepEqual(tree(mounted(mount(files.map(clone)))), tree(fs), 'as after a kill');
    const long = longest();
    assert.ok(refused > 1 && refused <= long / 1000, `${refused} attempts for ${long} bytes`);
    full = false;
    write(40);
    assert.ok(longest() < long, 'a new journal starts when there is room again');
  });
}

test('a journal nobody can read is an error, not an empty volume', () => {
  const files = [new MemoryDevice(), new MemoryDevice(), new MemoryDevice()];
  put(mounted(mount(files)), '/data/a', text('precious'));
  for (const log of [files[1]!, files[2]!]) if (log.getSize() > 0) log.write(text('garbage!'), { at: 0 });
  assert.throws(() => mount(files), code('EIO'));
});

function clone(d: MemoryDevice): MemoryDevice {
  const bytes = new Uint8Array(d.getSize());
  d.read(bytes, { at: 0 });
  const out = new MemoryDevice();
  out.write(bytes, { at: 0 });
  return out;
}

function apply(d: MemoryDevice, e: Effect): void {
  if ('bytes' in e) d.write(e.bytes, { at: e.at });
  else if ('size' in e) d.truncate(e.size);
}
