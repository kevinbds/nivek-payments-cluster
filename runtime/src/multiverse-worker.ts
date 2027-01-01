// The worker of multiverse.ts: runs cmd/multiverse, and Postgres in the same
// thread when somebody asks for it.

import type { alone } from '../../images/postgres/index.ts';
import { FileSystem } from './fs.ts';
import { instantiate, newGo } from './go.ts';
import { opened } from './images.ts';
import type { MultiverseToPage, PageToMultiverse, Program } from './protocol.ts';

type Serve = (method: string, input: string, answer: (error: string | null, output: string) => void) => void;

declare global {
  /** What cmd/multiverse finds here. */
  var universehost: {
    ready(serve: Serve): void;
    /** Answers before it returns, because Go cannot wait for a promise in the middle of a universe. */
    postgres(messages: Uint8Array): Uint8Array;
  };
}

const post = (m: MultiverseToPage): void => self.postMessage(m);
let serve: Serve;
let postgres: Program & { kind: 'js' };
let starting: Promise<void> | undefined;

self.addEventListener('message', async ({ data: m }: MessageEvent<PageToMultiverse>) => {
  if (m.t === 'boot') {
    postgres = m.postgres;
    // Otherwise the page would not hear of it.
    return run(m.program, m.memoryMiB).catch(reportError);
  }
  try {
    if (m.method === 'check') await (starting ??= start());
  } catch (err) {
    starting = undefined; // The next one tries again.
    return post({ t: 'answer', error: String(err), output: '' });
  }
  serve(m.method, m.input, (error, output) => post({ t: 'answer', error, output }));
});

async function start(): Promise<void> {
  const image = (await import(postgres.entry)) as { alone: typeof alone };
  globalThis.universehost.postgres = await image.alone(async (path) => {
    const file = postgres.assets[path];
    if (!file) throw new Error(`the image postgres has no asset ${JSON.stringify(path)}`);
    return opened(path, file);
  });
}

async function run(program: Program & { kind: 'go' }, memoryMiB: number): Promise<void> {
  let printed = '';
  const decoder = new TextDecoder();
  const go = await newGo(new FileSystem(), (_, bytes) => {
    printed = (printed + decoder.decode(bytes, { stream: true })).slice(0, 10_000);
  });
  globalThis.universehost = {
    ready(f) {
      serve = f;
      post({ t: 'ready' });
    },
    postgres() {
      throw new Error('Postgres did not start');
    },
  };
  go.argv = ['multiverse.test', '-test.run=^TestPage$', '-test.timeout=0'];
  // A universe leaves little behind, and collecting it all the time takes half of the speed.
  go.env = { HOME: '/', GOGC: 'off', GOMEMLIMIT: '96MiB' };
  const { instance } = await instantiate(go, program, memoryMiB);
  await go.run(instance);
  throw new Error(`the program ended\n${printed}`);
}
