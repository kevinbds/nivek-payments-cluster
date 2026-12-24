// Downloads images and compiles each one once, however many pods run it.

import type { Program } from './protocol.ts';
import type { ImageIndex, PodSpec, SplitFile } from './types.ts';
import { importMemory, PAGES_PER_MIB } from './wasm.ts';

type GoProgram = Program & { kind: 'go' };

export class Images {
  readonly #base: string;
  readonly #index: ImageIndex;
  readonly #programs = new Map<string, Promise<GoProgram>>();

  private constructor(base: string, index: ImageIndex) {
    this.#base = base;
    this.#index = index;
  }

  static async open(base: string): Promise<Images> {
    const url = new URL('images/index.json', base);
    // The index names every other file by content, so only it must be fresh.
    const res = await fetch(url, { cache: 'no-cache' });
    if (!res.ok) throw new Error(`${url.pathname}: ${res.status}`);
    return new Images(new URL('images/', base).href, (await res.json()) as ImageIndex);
  }

  /** Rejects when the image does not exist or does not fit in the memory of the pod. */
  async program(spec: PodSpec): Promise<Program> {
    const image = this.#index[spec.image];
    if (!image) throw new Error(`image ${JSON.stringify(spec.image)} does not exist`);
    if (image.kind === 'js') {
      const assets = Object.entries(image.assets).map(([path, file]) => [path, this.#urls(file)] as const);
      return { kind: 'js', entry: this.#url(image.entry, image.sha256), assets: Object.fromEntries(assets) };
    }
    let compiling = this.#programs.get(spec.image);
    if (!compiling) {
      compiling = compile(this.#urls(image));
      this.#programs.set(spec.image, compiling);
      // The next pod tries again after a network failure.
      compiling.catch(() => this.#programs.delete(spec.image));
    }
    const program = await compiling;
    if (program.pages > spec.memoryMiB * PAGES_PER_MIB) {
      throw new RangeError(`out of memory: the image needs ${Math.ceil(program.pages / PAGES_PER_MIB)} MiB to start and the limit is ${spec.memoryMiB} MiB`);
    }
    return program;
  }

  #urls(file: SplitFile): string[] {
    return file.parts.map((p) => this.#url(p, file.sha256));
  }

  /** The hash in the address keeps an old copy in a cache from being mixed with a new one. */
  #url(path: string, sha256: string): string {
    return new URL(`${path}?v=${sha256.slice(0, 16)}`, this.#base).href;
  }
}

async function compile(urls: string[]): Promise<GoProgram> {
  let pages: number | undefined;
  const { readable, writable } = importMemory((minimum) => (pages = minimum));
  const reading = joined(urls).pipeTo(writable);
  reading.catch(() => {});
  try {
    const module = await WebAssembly.compileStreaming(new Response(readable, { headers: { 'content-type': 'application/wasm' } }));
    if (pages === undefined) throw new Error('the image has no memory of its own');
    return { kind: 'go', module, pages };
  } catch (err) {
    // The compiler only says that the stream broke. This says why, when that was the reason.
    await reading;
    throw err;
  }
}

/** Files one after the other as a single stream. */
export function joined(urls: string[]): ReadableStream<Uint8Array> {
  const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>();
  void (async () => {
    try {
      for (const url of urls) {
        const res = await fetch(url);
        if (!res.ok || !res.body) throw new Error(`${new URL(url).pathname}: ${res.status}`);
        await res.body.pipeTo(writable, { preventClose: true });
      }
      await writable.close();
    } catch (err) {
      await writable.abort(err).catch(() => {});
    }
  })();
  return readable;
}
