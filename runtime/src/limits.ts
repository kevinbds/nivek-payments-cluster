// The memory limit of a JavaScript image (PGlite, Pyodide, DuckDB).
//
// These bring their own wasm and compile it themselves, so the limit goes into
// the WebAssembly functions of the worker before the image loads. The engine
// enforces it, as in Go images, on each memory: an image normally has one. Two
// things are out of reach: the JavaScript heap, which browsers do not let us
// limit, and workers that the image starts by itself.

import { limitHead, limitMemory, PAGES_PER_MIB } from './wasm.ts';

export interface Limiter {
  /** Size of the memories in use. */
  readonly bytes: number;
  /** True when the last attempt to create or grow a memory hit the limit. */
  readonly refused: boolean;
}

export function limitGlobals(mebibytes: number): Limiter {
  const maximum = mebibytes * PAGES_PER_MIB;
  // Weak, because a library may finish with a memory: PGlite runs initdb in one of its own.
  const memories = new Set<WeakRef<WebAssembly.Memory>>();
  let refused = false;
  const native = { ...pick(WebAssembly) };

  const watch = <T extends WebAssembly.Instance>(instance: T): T => {
    for (const e of Object.values(instance.exports)) if (e instanceof native.Memory) memories.add(new WeakRef(e));
    return instance;
  };
  const bytesOf = (source: BufferSource): Uint8Array =>
    source instanceof ArrayBuffer ? new Uint8Array(source) : ArrayBuffer.isView(source) ? new Uint8Array(source.buffer, source.byteOffset, source.byteLength) : new Uint8Array(source);
  const limited = (source: BufferSource): Uint8Array<ArrayBuffer> => {
    const parts = limitHead(bytesOf(source), maximum) ?? [bytesOf(source)];
    const out = new Uint8Array(parts.reduce((n, p) => n + p.byteLength, 0));
    let at = 0;
    for (const p of parts) {
      out.set(p, at);
      at += p.byteLength;
    }
    return out;
  };
  const streamed = async (source: Response | PromiseLike<Response>): Promise<Response> => {
    const res = await source;
    return new Response(res.body?.pipeThrough(limitMemory(mebibytes)) ?? null, { status: res.status, headers: res.headers });
  };
  const compileStreaming = async (source: Response | PromiseLike<Response>): Promise<WebAssembly.Module> => native.compileStreaming(await streamed(source));

  const grow = native.Memory.prototype.grow;
  native.Memory.prototype.grow = function (this: WebAssembly.Memory, delta: number): number {
    try {
      const before = grow.call(this, delta);
      refused = false;
      return before;
    } catch (err) {
      refused = true;
      throw err;
    }
  };

  Object.assign(WebAssembly, {
    Memory: new Proxy(native.Memory, {
      construct(target, [descriptor]: [WebAssembly.MemoryDescriptor]) {
        refused = descriptor.initial > maximum;
        if (refused) throw new RangeError(`out of memory: ${descriptor.initial / PAGES_PER_MIB} MiB to start and the limit is ${mebibytes} MiB`);
        const memory = new target({ ...descriptor, maximum: Math.min(maximum, descriptor.maximum ?? maximum) });
        memories.add(new WeakRef(memory));
        return memory;
      },
    }),
    Module: new Proxy(native.Module, {
      construct: (target, [source]: [BufferSource]) => new target(limited(source)),
    }),
    Instance: new Proxy(native.Instance, {
      construct: (target, args: [WebAssembly.Module, WebAssembly.Imports?]) => watch(new target(...args)),
    }),
    compile: async (source: BufferSource) => native.compile(limited(source)),
    compileStreaming,
    instantiate: async (source: BufferSource | WebAssembly.Module, imports?: WebAssembly.Imports) => {
      if (source instanceof native.Module) return watch(await native.instantiate(source, imports));
      const module = await native.compile(limited(source));
      return { module, instance: watch(await native.instantiate(module, imports)) };
    },
    instantiateStreaming: async (source: Response | PromiseLike<Response>, imports?: WebAssembly.Imports) => {
      const module = await compileStreaming(source);
      return { module, instance: watch(await native.instantiate(module, imports)) };
    },
  });

  return {
    get bytes() {
      let total = 0;
      for (const ref of memories) {
        const memory = ref.deref();
        if (memory) total += memory.buffer.byteLength;
        else memories.delete(ref);
      }
      return total;
    },
    get refused() {
      return refused;
    },
  };
}

function pick({ Memory, Module, Instance, compile, compileStreaming, instantiate }: typeof WebAssembly) {
  return { Memory, Module, Instance, compile, compileStreaming, instantiate };
}
