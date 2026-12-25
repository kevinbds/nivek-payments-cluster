import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Pages, TooMuchData, type ReadRange } from '../pages.ts';

const KIB = 1 << 10;
const MIB = 1 << 20;
const never = new AbortController().signal;

/** Files whose bytes say where they are, so a wrong offset cannot go unnoticed. */
function store(sizes: Record<string, number>) {
  const files = new Map(Object.entries(sizes).map(([path, size]) => [path, new Uint8Array(new Uint32Array(Math.ceil(size / 4)).map((_, i) => i * 2654435761).buffer).subarray(0, size)]));
  const requests: { path: string; bytes: number }[] = [];
  const read: ReadRange = async (path, from, to) => {
    const file = files.get(path);
    if (!file) throw new Error('404');
    const start = from < 0 ? Math.max(file.length + from, 0) : from;
    const bytes = file.slice(start, to);
    requests.push({ path, bytes: bytes.length });
    return { bytes, size: file.length };
  };
  return { files, requests, read };
}

/** What the engine does: runs from the start until nothing is missing. */
async function scan(pages: Pages, reads: { path: string; at: number; length: number }[]): Promise<{ out: Uint8Array[]; passes: number }> {
  for (let passes = 1; ; passes++) {
    if (passes > 100) throw new Error('no progress');
    const out: Uint8Array[] = [];
    for (const { path, at, length } of reads) {
      const into = new Uint8Array(length);
      const n = pages.copy(path, at, into);
      if (n === undefined) break;
      out.push(into.subarray(0, n));
    }
    if (!pages.faulted) return { out, passes };
    await pages.load(never);
  }
}

function random(seed: number): (n: number) => number {
  return (n) => {
    seed = Math.imul(seed ^ (seed >>> 15), 0x2c1b3c6d) + 0x6d2b79f5;
    return (seed >>> 0) % n;
  };
}

test('any read of any file returns its bytes, whatever is in the cache', async () => {
  const sizes = { empty: 0, one: 1, block: 64 * KIB, small: 200 * KIB, exact: 256 * KIB, big: 3 * MIB + 17 };
  const { files, read } = store(sizes);
  const pages = new Pages(read, 2 * MIB);
  const next = random(7);
  const names = Object.keys(sizes);
  for (let query = 0; query < 200; query++) {
    pages.begin();
    if (query % 2) pages.expect(Object.entries(sizes).map(([path, size]) => ({ path, size })));
    const reads = Array.from({ length: 1 + next(6) }, () => {
      const path = names[next(names.length)] ?? '';
      const size = files.get(path)?.length ?? 0;
      return { path, at: next(size + 1), length: next(200 * KIB) };
    });
    const { out } = await scan(pages, reads);
    reads.forEach(({ path, at, length }, i) => assert.deepEqual(out[i], files.get(path)?.slice(at, at + length), `${path} at ${at}, ${length} bytes`));
    assert.ok(pages.bytes <= 2 * MIB, `${pages.bytes} bytes in the cache`);
  }
});

test('a query that needs more than the cache stops, and the next one works', async () => {
  const { files, read } = store({ big: 8 * MIB, small: 10 });
  const pages = new Pages(read, 1 * MIB);
  const reads = Array.from({ length: 128 }, (_, i) => ({ path: 'big', at: i * 64 * KIB, length: 64 * KIB }));
  pages.begin();
  await assert.rejects(scan(pages, reads), TooMuchData);
  assert.ok(pages.exceeded);
  pages.begin();
  const { out } = await scan(pages, reads.slice(100, 110));
  assert.deepEqual(out[0], files.get('big')?.slice(100 * 64 * KIB, 101 * 64 * KIB));
});

test('many files take a few passes, and little more than what was read', async () => {
  const names = Array.from({ length: 200 }, (_, i) => `f${i}`);
  const { requests, read } = store(Object.fromEntries(names.map((n) => [n, 20 * KIB])));
  const pages = new Pages(read, 64 * MIB);
  pages.begin();
  pages.expect(names.map((path) => ({ path, size: 20 * KIB })));
  const { passes } = await scan(pages, names.map((path) => ({ path, at: 0, length: 20 * KIB })));
  assert.ok(passes <= 12, `${passes} passes`);
  assert.equal(requests.length, 200);

  pages.begin();
  const again = await scan(pages, names.map((path) => ({ path, at: 0, length: 20 * KIB })));
  assert.equal(again.passes, 1);
  assert.equal(requests.length, 200);
});

test('a small part of a large file does not bring the rest', async () => {
  const { requests, read } = store({ big: 64 * MIB });
  const pages = new Pages(read, 32 * MIB);
  pages.begin();
  pages.expect([{ path: 'big', size: 64 * MIB }]);
  await scan(pages, [
    { path: 'big', at: 64 * MIB - 8, length: 8 },
    { path: 'big', at: 10 * MIB, length: 100 * KIB },
    { path: 'big', at: 30 * MIB, length: 100 * KIB },
  ]);
  const bytes = requests.reduce((n, r) => n + r.bytes, 0);
  assert.ok(bytes < 1 * MIB, `${bytes} bytes read`);
});

test('the sizes of files that are not in the cache are forgotten one day', async () => {
  const { requests, read } = store({ here: 100 });
  const pages = new Pages(read, MIB);
  pages.begin();
  await scan(pages, [{ path: 'here', at: 0, length: 100 }]);
  for (let query = 0; query < 2; query++) {
    pages.begin();
    pages.expect(Array.from({ length: 5000 }, (_, i) => ({ path: `f${query}/${i}`, size: 100 })));
  }
  assert.equal(pages.size('f0/0'), 100);
  pages.begin();
  assert.equal(pages.size('f0/0'), undefined);
  assert.equal(pages.size('here'), 100);
  assert.equal(requests.length, 1);
});

test('a failed request fails the load, and the next load asks again', async () => {
  const { files, read } = store({ f: 100 });
  let broken = true;
  const pages = new Pages((...args) => (broken ? Promise.reject(new Error('503')) : read(...args)), MIB);
  pages.begin();
  await assert.rejects(scan(pages, [{ path: 'f', at: 0, length: 100 }]), /503/);
  broken = false;
  pages.begin();
  assert.deepEqual((await scan(pages, [{ path: 'f', at: 0, length: 100 }])).out, [files.get('f')]);
});
