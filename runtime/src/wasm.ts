// The memory limit of a pod, written into the binary itself.
//
// The maximum of a wasm memory is enforced by the engine: memory.grow fails
// past it, which the Go runtime reports as out of memory. The program cannot
// get around it, the same as a cgroup. It gets there in two ways:
//
// - A Go image is changed to import its memory instead of declaring it. It is
//   compiled once, and every pod brings a memory with its own maximum.
// - JavaScript images load their wasm themselves and only for one pod, so the
//   maximum is written into the declaration.

export const PAGES_PER_MIB = 16;

/** The name under which a Go image imports its memory. */
export const MEMORY = { module: 'pod', name: 'memory' };

const IMPORT_SECTION = 2;
const MEMORY_SECTION = 5;

/** Copies a wasm binary changing only the maximum of its memory. Works while the binary arrives. */
export function limitMemory(mebibytes: number): TransformStream<Uint8Array, Uint8Array> {
  return rewriteHead((head) => limitHead(head, mebibytes * PAGES_PER_MIB));
}

/** Copies a wasm binary making it import its memory. `found` receives the pages it needs to start. */
export function importMemory(found: (pages: number) => void): TransformStream<Uint8Array, Uint8Array> {
  return rewriteHead((head) => {
    const { complete, imports, memory } = declarations(head);
    if (!complete) return null;
    if (!memory) return [head];
    // Neither happens in what the Go linker writes.
    if (!imports || memory.maximum !== undefined) throw new Error('unsupported image: not a Go program');
    found(memory.minimum);
    const { module, name } = MEMORY;
    const entry = [module.length, ...ascii(module), name.length, ...ascii(name), MEMORY_IMPORT, 0, ...leb(memory.minimum)];
    // Only the memory moves to another section, so every index in the code stays right.
    const count = leb(imports.count + 1);
    const length = count.length + (imports.end - imports.entries) + entry.length;
    return [
      head.slice(0, imports.start),
      Uint8Array.from([IMPORT_SECTION, ...leb(length), ...count]),
      head.slice(imports.entries, imports.end),
      Uint8Array.from(entry),
      head.slice(imports.end, memory.start),
      head.slice(memory.end),
    ];
  });
}

/** The same bytes with a smaller maximum, or null while the memory section is incomplete. */
export function limitHead(bytes: Uint8Array, maximum: number): Uint8Array[] | null {
  const { complete, memory } = declarations(bytes);
  if (!complete) return null;
  if (!memory) return [bytes];
  if (memory.minimum > maximum) {
    throw new RangeError(`out of memory: the module needs ${Math.ceil(memory.minimum / PAGES_PER_MIB)} MiB to start and the limit is ${maximum / PAGES_PER_MIB} MiB`);
  }
  const section = [1, 1, ...leb(memory.minimum), ...leb(Math.min(maximum, memory.maximum ?? maximum))];
  return [bytes.slice(0, memory.start), Uint8Array.from([MEMORY_SECTION, ...leb(section.length), ...section]), bytes.slice(memory.end)];
}

/** Buffers the start of a binary until `rewrite` has seen enough of it, and lets the rest through. */
function rewriteHead(rewrite: (head: Uint8Array) => Uint8Array[] | null): TransformStream<Uint8Array, Uint8Array> {
  let head: Uint8Array | null = new Uint8Array(0);
  return new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, out) {
      if (!head) return out.enqueue(chunk);
      const joined = new Uint8Array(head.byteLength + chunk.byteLength);
      joined.set(head);
      joined.set(chunk, head.byteLength);
      head = joined;
      const parts = rewrite(head);
      if (!parts) return;
      head = null;
      for (const part of parts) out.enqueue(part);
    },
    flush(out) {
      if (head?.byteLength) out.enqueue(head); // Truncated or not wasm: the compiler explains it better.
    },
  });
}

const MEMORY_IMPORT = 2;

interface Declarations {
  /** False while the memory section may still come. */
  complete: boolean;
  imports?: { start: number; count: number; entries: number; end: number };
  memory?: { start: number; end: number; minimum: number; maximum: number | undefined };
}

/** Finds the two sections that say something about memory. */
function declarations(bytes: Uint8Array): Declarations {
  const found: Declarations = { complete: false };
  let at = 8; // Magic and version.
  while (at < bytes.byteLength) {
    const start = at;
    const id = bytes[at++] ?? 0;
    const length = readLeb(bytes, at);
    if (!length) return found;
    const body = length.next;
    const end = body + length.value;
    // Sections come in order: past this point the module only imports memory, or has none.
    if (id > MEMORY_SECTION) return { ...found, complete: true };
    if (id === IMPORT_SECTION || id === MEMORY_SECTION) {
      if (end > bytes.byteLength) return found;
      const count = readLeb(bytes, body);
      if (!count) throw new Error('bad section');
      if (id === IMPORT_SECTION) {
        found.imports = { start, count: count.value, entries: count.next, end };
      } else {
        if (count.value === 0) return { ...found, complete: true };
        const flags = readLeb(bytes, count.next);
        const minimum = flags && readLeb(bytes, flags.next);
        // Flags above 1 are shared or 64-bit memories.
        if (count.value !== 1 || !minimum || flags.value > 1) throw new Error('unsupported memory section');
        const maximum = flags.value === 1 ? readLeb(bytes, minimum.next)?.value : undefined;
        return { ...found, complete: true, memory: { start, end, minimum: minimum.value, maximum } };
      }
    }
    at = end;
  }
  return found;
}

function ascii(text: string): number[] {
  return Array.from(text, (c) => c.charCodeAt(0));
}

function readLeb(bytes: Uint8Array, at: number): { value: number; next: number } | null {
  let value = 0;
  for (let shift = 0; ; shift += 7) {
    const b = bytes[at++];
    if (b === undefined) return null;
    value += (b & 0x7f) * 2 ** shift;
    if (b < 0x80) return { value, next: at };
  }
}

function leb(value: number): number[] {
  const out: number[] = [];
  do {
    const more = value > 0x7f;
    out.push((value & 0x7f) | (more ? 0x80 : 0));
    value >>>= 7;
  } while (value > 0);
  return out;
}
