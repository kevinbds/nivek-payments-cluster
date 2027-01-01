// The postgres pod: Postgres (PGlite) on port 5432 behind a pooler, and its
// state over HTTP on port 8080. README.md says what clients can expect.

import { MemoryDevice } from '../../runtime/src/memory.ts';
import { serve } from '../../runtime/src/http.ts';
import { openFiles } from '../../runtime/src/opfs.ts';
import type { JsPodContext, JsPodMain } from '../../runtime/src/types.ts';
import { Volume } from '../../runtime/src/volume.ts';
import { Engine } from './engine.ts';
import { DEFAULTS as MAINTENANCE, Maintenance } from './maintenance.ts';
import { ordered } from './ordered.ts';
import { PgData, type Seed } from './pgdata.ts';
import { Pooler, DEFAULTS as POOL } from './pooler.ts';

export const run: JsPodMain = async (ctx) => {
  const { pod, net, log, stopping } = ctx;
  const number = (name: string, standard: number): number => {
    const text = pod.env[name];
    if (text === undefined) return standard;
    if (!/^[1-9]\d*$/.test(text)) throw new Error(`${name} must be a positive integer, not ${JSON.stringify(text)}`);
    return Number(text);
  };
  const limits = {
    maxClients: number('MAX_CLIENTS', POOL.maxClients),
    maxWaiting: number('MAX_WAITING', POOL.maxWaiting),
    idleInTransactionMs: number('IDLE_IN_TRANSACTION_MS', POOL.idleInTransactionMs),
    transactionMs: number('TRANSACTION_MS', POOL.transactionMs),
    maxMessageBytes: number('MAX_MESSAGE_BYTES', POOL.maxMessageBytes),
  };
  const maintenance = {
    walBytes: number('CHECKPOINT_WAL_BYTES', MAINTENANCE.walBytes),
    vacuumMs: number('VACUUM_INTERVAL_MS', MAINTENANCE.vacuumMs),
  };

  let metrics: (() => Record<string, unknown>) | null = null;
  serve(net, 8080, ({ method, url }) => {
    if (method !== 'GET' && method !== 'HEAD') return new Response('method not allowed\n', { status: 405, headers: { allow: 'GET, HEAD' } });
    switch (url.pathname) {
      case '/healthz':
        return new Response('ok\n');
      case '/readyz':
        if (stopping.aborted) return new Response('stopping\n', { status: 503 });
        return metrics ? new Response('ok\n') : new Response('starting\n', { status: 503 });
      case '/metrics.json':
        return metrics ? Response.json(metrics()) : new Response('starting\n', { status: 503 });
      default:
        return new Response('not found\n', { status: 404 });
    }
  });

  const start = performance.now();
  const image = load(ctx);
  // If the volume fails first, nobody waits for the image.
  image.catch(() => {});
  const volume = pod.volume ? Volume.mount(ordered(await openFiles(pod.volume.name, log))) : Volume.memory(new MemoryDevice());
  const data = new PgData(volume);
  const { wasm, bundle, seed } = await image;
  const fresh = !data.exists;
  if (fresh) data.create(...(await seed()));
  const engine = await Engine.start(data, { wasm, bundle });
  const pooler = new Pooler(engine, data, limits);
  const keeper = new Maintenance(engine, data, pooler, maintenance);
  keeper.start(log);

  const bootMs = Math.round(performance.now() - start);
  metrics = () => ({
    ...pooler.metrics(),
    boot: { ms: bootMs, fresh, durable: pod.volume !== undefined },
    disk: { ...data.stats, usedBytes: data.usedBytes() },
    maintenance: keeper.stats,
    memoryBytes: engine.memoryBytes(),
  });
  const problem = net.listen(5432, (conn, from) => void pooler.accept(conn, from));
  if (problem !== undefined) throw new Error(problem);
  log(`ready in ${bootMs} ms, ${fresh ? 'new' : 'existing'} data directory ${pod.volume ? `on volume ${pod.volume.name}` : 'in memory, lost when the pod ends'}`);
  // When Postgres dies the pod ends too. The next one recovers from the log.
  await Promise.race([pooler.crashed, new Promise<void>((resolve) => (stopping.aborted ? resolve() : stopping.addEventListener('abort', () => resolve(), { once: true })))]);
  net.unlisten(5432);
  keeper.stop();
  await pooler.close();
  // Not needed for safety: it spares the next start the recovery.
  await engine.command('checkpoint');
  await engine.close();
  log('stopped after a checkpoint');
};

/**
 * A Postgres with an empty database in memory, without a pod. Each call blocks
 * the thread, which is what a program that cannot wait for a promise needs.
 */
export async function alone(fetchAsset: Load['fetchAsset']): Promise<(messages: Uint8Array) => Uint8Array> {
  const { wasm, bundle, seed } = await load({ fetchAsset });
  const data = new PgData(Volume.memory(new MemoryDevice()));
  data.create(...(await seed()));
  const engine = await Engine.start(data, { wasm, bundle });
  return (messages) => engine.runNow(messages);
}

type Load = Pick<JsPodContext, 'fetchAsset'>;

async function load({ fetchAsset }: Load) {
  const [wasm, bundle] = await Promise.all([WebAssembly.compileStreaming(fetchAsset('pglite.wasm')), fetchAsset('pglite.data').then((r) => r.blob())]);
  const seed = async (): Promise<[Seed, Uint8Array]> => {
    const [index, packed] = await Promise.all([fetchAsset('seed.json'), fetchAsset('seed.bin')]);
    const blob = new Response(packed.body?.pipeThrough(new DecompressionStream('gzip'))).arrayBuffer();
    return [(await index.json()) as Seed, new Uint8Array(await blob)];
  };
  return { wasm, bundle, seed };
}
