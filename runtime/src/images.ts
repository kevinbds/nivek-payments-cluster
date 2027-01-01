// Downloads images and compiles each one once, however many pods run it.

import type { Download, Program } from './protocol.ts';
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
      const assets = Object.entries(image.assets).map(([path, file]) => [path, this.#download(file)] as const);
      return { kind: 'js', entry: this.#url(image.entry, image.sha256), assets: Object.fromEntries(assets) };
    }
    let compiling = this.#programs.get(spec.image);
    if (!compiling) {
      compiling = compile(this.#download(image));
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

  /** Says what the image is made of. Two copies with the same answer are the same image. */
  identity(name: string): string {
    const image = this.#index[name];
    if (!image) throw new Error(`image ${JSON.stringify(name)} does not exist`);
    if (image.kind === 'go') return image.sha256;
    return [image.sha256, ...Object.values(image.assets).map((a) => a.sha256)].join();
  }

  #download({ parts, size, sha256 }: SplitFile): Download {
    return { urls: parts.map((p) => this.#url(p, sha256)), size, sha256 };
  }

  /** The hash in the address keeps an old copy in a cache from being mixed with a new one. */
  #url(path: string, sha256: string): string {
    return new URL(`${path}?v=${sha256.slice(0, 16)}`, this.#base).href;
  }
}

async function compile(image: Download): Promise<GoProgram> {
  let pages: number | undefined;
  const { readable, writable } = importMemory((minimum) => (pages = minimum));
  const reading = joined(image).pipeTo(writable);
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

/**
 * The parts of a file as a single stream. It breaks instead of ending when they
 * are not what the build wrote: a site that was updated while the page is open
 * gives new files under old names, and some hosts answer a wrong path with a page.
 */
export function joined({ urls, size, sha256 }: Download): ReadableStream<Uint8Array> {
  // The reader gets views of this copy, so nothing is held twice while the hash waits for the end.
  const bytes = new Uint8Array(size);
  let at = 0;
  const refuse = async (what: string): Promise<never> => {
    // The browser may keep a wrong copy for as long as a right one. It asks the site again now, so that the next try can succeed.
    await Promise.allSettled(urls.map(async (url) => (await fetch(url, { cache: 'no-cache' })).arrayBuffer()));
    throw new Error(`${new URL(urls[0] ?? '').pathname}: ${what}. If the site was updated, reload the page`);
  };
  const { readable, writable } = new TransformStream<Uint8Array, Uint8Array>({
    transform(chunk, out) {
      if (at + chunk.byteLength > size) return refuse(`more than the ${size} bytes of the build`);
      bytes.set(chunk, at);
      out.enqueue(bytes.subarray(at, (at += chunk.byteLength)));
    },
    async flush() {
      if (at < size) await refuse(`${at} bytes instead of ${size}`);
      if (hex(await crypto.subtle.digest('SHA-256', bytes)) !== sha256) await refuse('not the bytes of the build');
    },
  });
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

/** An asset of a JavaScript image, as if it were a single file. */
export function opened(path: string, file: Download): Response {
  const type = path.endsWith('.wasm') ? 'application/wasm' : 'application/octet-stream';
  return new Response(joined(file), { headers: { 'content-type': type } });
}

function hex(bytes: ArrayBuffer): string {
  return Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, '0')).join('');
}
