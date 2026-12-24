import assert from 'node:assert/strict';
import { test } from 'node:test';
import { importMemory, limitMemory, MEMORY, PAGES_PER_MIB } from '../src/wasm.ts';

/** A module with a type section, a memory of 2 pages exported as "m", and a custom section at the end. */
const memory = (...limits: number[]) =>
  Uint8Array.from([
    0, 97, 115, 109, 1, 0, 0, 0, // magic
    1, 4, 1, 0x60, 0, 0, // type
    5, limits.length + 1, 1, ...limits, // memory
    7, 5, 1, 1, 109, 2, 0, // export
    0, 3, 1, 120, 7, // custom
  ]);

function through(bytes: Uint8Array, change: TransformStream<Uint8Array, Uint8Array>, chunk = bytes.length): Promise<ArrayBuffer> {
  const source = new ReadableStream<Uint8Array>({
    start(out) {
      for (let i = 0; i < bytes.length; i += chunk) out.enqueue(bytes.slice(i, i + chunk));
      out.close();
    },
  });
  return new Response(source.pipeThrough(change)).arrayBuffer();
}

async function limit(bytes: Uint8Array, mebibytes: number, chunk?: number): Promise<WebAssembly.Memory> {
  const limited = await through(bytes, limitMemory(mebibytes), chunk);
  const { instance } = await WebAssembly.instantiate(limited, {});
  return instance.exports['m'] as WebAssembly.Memory;
}

function pages(m: WebAssembly.Memory): number {
  let n = m.buffer.byteLength / 65536;
  for (;;) {
    try {
      m.grow(1);
      n++;
    } catch {
      return n;
    }
  }
}

test('a memory without a maximum gets one, wherever the download is cut', async () => {
  const module = memory(0, 2);
  for (let chunk = 1; chunk <= module.length; chunk++) assert.equal(pages(await limit(module, 3, chunk)), 48);
  assert.equal(pages(await limit(module, 200)), 3200, 'a maximum that needs more than one byte');
});

test('the smaller maximum wins', async () => {
  assert.equal(pages(await limit(memory(1, 2, 20), 1)), 16);
  assert.equal(pages(await limit(memory(1, 2, 5), 1)), 5);
});

test('an image that starts above the limit says so', async () => {
  await assert.rejects(limit(memory(0, 40), 2), /needs 3 MiB to start and the limit is 2 MiB/);
});

test('a module without memory goes through unchanged', async () => {
  const bytes = Uint8Array.from([0, 97, 115, 109, 1, 0, 0, 0, 1, 4, 1, 0x60, 0, 0]);
  const out = await new Response(new Response(bytes).body!.pipeThrough(limitMemory(1))).arrayBuffer();
  assert.deepEqual(new Uint8Array(out), bytes);
});

/**
 * What the linker of Go writes, in small: it imports a function, declares a
 * memory of 2 pages, exports it as "mem", and has a function "run" that stores
 * the answer of the import at address 8.
 */
const program = Uint8Array.from([
  0, 97, 115, 109, 1, 0, 0, 0, // magic
  1, 8, 2, 0x60, 0, 1, 0x7f, 0x60, 0, 0, // types: () -> i32 and () -> ()
  2, 7, 1, 1, 101, 1, 102, 0, 0, // import "e" "f", type 0
  3, 2, 1, 1, // function 1 has type 1
  5, 3, 1, 0, 2, // memory
  7, 13, 2, 3, 109, 101, 109, 2, 0, 3, 114, 117, 110, 0, 1, // exports "mem" and "run"
  10, 11, 1, 9, 0, 0x41, 8, 0x10, 0, 0x36, 2, 0, 0x0b, // code: i32.const 8, call 0, i32.store
]);

test('one module runs with a different memory in each instance', async () => {
  for (let chunk = 1; chunk <= program.length; chunk++) {
    const needed: number[] = [];
    const module = await WebAssembly.compile(await through(program, importMemory((pages) => needed.push(pages)), chunk));
    assert.deepEqual(needed, [2]);
    const pods = [3, 5].map((mebibytes) => {
      const memory = new WebAssembly.Memory({ initial: 2, maximum: mebibytes * PAGES_PER_MIB });
      const { exports } = new WebAssembly.Instance(module, { e: { f: () => mebibytes }, [MEMORY.module]: { [MEMORY.name]: memory } });
      assert.equal(exports['mem'], memory, 'wasm_exec.js looks for the export');
      (exports['run'] as () => void)();
      return memory;
    });
    assert.deepEqual(pods.map((m) => new DataView(m.buffer).getInt32(8, true)), [3, 5], 'the imported function kept its number');
    assert.deepEqual(pods.map(pages), [48, 80]);
  }
});

test('only the memory that Go declares can be imported', async () => {
  const load = (bytes: Uint8Array) => through(bytes, importMemory(() => {}));
  await assert.rejects(load(memory(0, 2)), /not a Go program/, 'nothing is imported');
  const limited = Uint8Array.from([...program.slice(0, 31), 5, 4, 1, 1, 2, 9, ...program.slice(36)]);
  await WebAssembly.compile(limited);
  await assert.rejects(load(limited), /not a Go program/, 'the memory has a maximum');
});
