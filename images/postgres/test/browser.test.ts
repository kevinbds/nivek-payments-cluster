// The image in Chromium, on the real runtime, used by a Go program with pgx.

import assert from 'node:assert/strict';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from '../../../test/browser/harness.ts';

const root = path.resolve(import.meta.dirname, '../../..');

async function buildMine(): Promise<void> {
  const { build } = (await import(path.join(root, 'scripts/build.mjs'))) as { build(o: object): Promise<unknown> };
  await buildImages(['control']);
  await build({
    out: path.join(root, 'build/test-dist'),
    go: { pgclient: './images/postgres/test/pgclient' },
    js: { postgres: path.join(root, 'images/postgres') },
    keep: true,
    notices: false,
  });
}

interface Metrics {
  clients: number;
  transactions: number;
  rollbacksForced: number;
  boot: { ms: number; fresh: boolean };
}

describe('postgres image', () => {
  let b: Browser;
  let started = 0;

  before(async () => {
    await buildMine();
    b = await Browser.open();
    await b.start();
  });
  after(() => b?.close());

  /** Starts a new postgres pod as the only endpoint of its service. */
  async function postgres(volume?: string, env: Record<string, string> = {}): Promise<string> {
    const name = `postgres-${++started}`;
    await b.create({ name, image: 'postgres', memoryMiB: 256, env, ...(volume && { volume: { name: volume, path: '/data' } }) });
    await b.ready(`${name}.pod`, '/readyz');
    await b.endpoints('postgres', [name]);
    return name;
  }
  const ENV = { OTEL_SDK_DISABLED: 'true' };
  async function client(...args: string[]): Promise<string> {
    const { code, log } = await b.run({ name: 'client', image: 'pgclient', args, env: ENV });
    assert.equal(code, 0, log);
    return log;
  }
  /** Starts a client that commits numbered rows. Returns how many it found. */
  async function writer(): Promise<number> {
    await b.forget('writer');
    await b.create({ name: 'writer', image: 'pgclient', args: ['write'], env: ENV });
    return Number((await b.line('writer', 'found')).split(' ')[1]);
  }
  async function metrics(pod: string): Promise<Metrics> {
    return JSON.parse((await b.fetch(`${pod}.pod`, '/metrics.json')).text) as Metrics;
  }

  test('pgx works through the pooler', async () => {
    const pod = await postgres();
    await client('check');
    const m = await metrics(pod);
    assert.equal(m.rollbacksForced, 1, 'the transaction that check abandons');
    assert.equal(m.clients, 0);
    assert.ok(m.boot.fresh);
    await b.kill(pod);
  });

  test('concurrent debits: naive loses some, the others do not', async () => {
    const pod = await postgres();
    for (const mode of ['locked', 'atomic', 'versioned']) assert.match(await client('race', mode, '4', '50'), /lost 0 of 200/);
    assert.match(await client('race', 'naive', '4', '50'), /lost [1-9]/);
    await b.kill(pod);
  });

  test('every acknowledged commit survives a kill in the middle of writes', async () => {
    let wrote = 0;
    for (let life = 1; life <= 5; life++) {
      const pod = await postgres('kills', { CHECKPOINT_WAL_BYTES: '200000', VACUUM_INTERVAL_MS: '300' });
      const found = await writer();
      assert.ok(found >= wrote && found <= wrote + 1, `${wrote} commits were acknowledged and ${found} are there`);
      await b.line('writer', `wrote ${found + 100 + life * 37}`);
      await b.kill(pod);
      const { log } = await b.exit('writer');
      wrote = Number([...log.matchAll(/^wrote (\d+)$/gm)].at(-1)?.[1]);
    }
  });

  test('a pod that is asked to stop finishes, writes a checkpoint and ends with 0', async () => {
    const pod = await postgres('stop');
    await writer();
    await b.line('writer', 'wrote 50');
    await b.stopPod(pod, '10s');
    const end = await b.exit(pod);
    assert.deepEqual([end.code, /stopped after a checkpoint/.test(end.log)], [0, true], end.log);
    const wrote = Number([...(await b.exit('writer')).log.matchAll(/^wrote (\d+)$/gm)].at(-1)?.[1]);
    const next = await postgres('stop');
    const found = await writer();
    assert.ok(found === wrote || found === wrote + 1, `${wrote} acknowledged, ${found} found`);
    await b.kill('writer');
    await b.kill(next);
  });

  test('a page reload keeps the data', async () => {
    await postgres('reload');
    await writer();
    await b.line('writer', 'wrote 100');
    await b.page.reload();
    await b.start();
    const pod = await postgres('reload');
    assert.equal((await metrics(pod)).boot.fresh, false);
    assert.ok((await writer()) >= 100);
    await b.kill('writer');
    await b.kill(pod);
  });
});
