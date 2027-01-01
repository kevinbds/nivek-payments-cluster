// What a Go program finds around it in a worker.

import { type FileSystem, nodeFs, type Output } from './fs.ts';
import type { Program } from './protocol.ts';
import { MEMORY, PAGES_PER_MIB } from './wasm.ts';

/** wasm_exec.js of the Go toolchain defines this class. */
export interface GoProgram {
  argv: string[];
  env: Record<string, string>;
  exit: (code: number) => void;
  importObject: WebAssembly.Imports;
  run(instance: WebAssembly.Instance): Promise<void>;
}

declare global {
  var Go: new () => GoProgram;
}

/** Gives the worker what Go looks for in globalThis. One program per worker. */
export async function newGo(files: FileSystem, output: Output): Promise<GoProgram> {
  // Set before wasm_exec.js loads, which otherwise installs versions that always fail.
  Object.assign(globalThis, {
    fs: nodeFs(files, output),
    path: { resolve: (...parts: string[]) => '/' + files.resolve(parts.join('/')).join('/') },
    process: {
      pid: 1,
      ppid: 0,
      getuid: () => 0,
      getgid: () => 0,
      geteuid: () => 0,
      getegid: () => 0,
      getgroups: () => [],
      umask: () => 0o022,
      cwd: () => files.cwd(),
      chdir: (dir: string) => files.chdir(dir),
    },
  });
  await import(new URL(`wasm_exec.js?v=${BUILD}`, import.meta.url).href);
  return new Go();
}

/** Throws a RangeError when the program does not fit in the memory it may have. */
export async function instantiate(go: GoProgram, { module, pages }: Program & { kind: 'go' }, memoryMiB: number) {
  const memory = new WebAssembly.Memory({ initial: pages, maximum: memoryMiB * PAGES_PER_MIB });
  const instance = await WebAssembly.instantiate(module, { ...go.importObject, [MEMORY.module]: { [MEMORY.name]: memory } });
  return { memory, instance };
}
