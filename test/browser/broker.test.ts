// The official NATS server with its file store on a volume, killed while 2000
// messages are being published.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

const MESSAGES = 2000;

describe('broker', () => {
  let b: Browser;
  const broker = { name: 'nats', image: 'broker', memoryMiB: 128, volume: { name: 'nats', path: '/data' } };

  before(async () => {
    await buildImages(['control', 'broker', 'queue']);
    b = await Browser.open();
    await b.start();
  });
  after(() => b?.close());

  const numbers = (pod: string, word: string) =>
    b.page.evaluate(
      ({ pod, word }) => events.flatMap((e) => (e.pod === pod && e.line?.startsWith(word + ' ') ? [Number(e.line.slice(word.length + 1))] : [])),
      { pod, word },
    );

  const count = async () => (await b.run({ name: 'count', image: 'queue', args: ['count'] })).log;

  test('two crashes in the middle lose no message', async (t) => {
    await b.create(broker);
    await b.endpoints('nats', ['nats']);
    // Chromium cannot lose its power, so this only checks how much such a loss could take.
    await b.line('nats', 'broker ready');
    const { config } = JSON.parse((await b.fetch('nats', '/jsz')).text) as { config: { sync_interval: number } };
    assert.ok(config.sync_interval <= 250e6, `messages reach the disk every ${config.sync_interval} ns`);
    await b.create({ name: 'consumer-0', image: 'queue', args: ['consume'] });
    await b.create({ name: 'consumer-1', image: 'queue', args: ['consume'] });
    await b.create({ name: 'publisher', image: 'queue', args: ['publish', '1', String(MESSAGES)] });

    for (const crash of [600, 1300]) {
      await b.page.evaluate(
        (n) => until(() => events.filter((e) => e.pod === 'publisher' && e.line?.startsWith('stored ')).length >= n),
        crash,
      );
      const killed = Date.now();
      await b.kill('nats');
      await b.forget('nats');
      await b.create(broker);
      await b.line('nats', 'broker ready');
      t.diagnostic(`broker back in ${Date.now() - killed} ms`);
    }

    const { code, log } = await b.exit('publisher', 90_000);
    assert.equal(code, 0, log.slice(-2000));
    assert.equal((await numbers('publisher', 'stored')).length, MESSAGES);
    await b.page.evaluate((n) => {
      const handled = () => new Set(events.flatMap((e) => (e.line?.startsWith('handled ') ? [e.line] : [])));
      return until(() => handled().size >= n);
    }, MESSAGES);

    // Ids are remembered across the crash, so the retries of the publisher were not stored twice.
    assert.match(await count(), new RegExp(`^stored ${MESSAGES}, waiting`, 'm'));
    const work = [(await numbers('consumer-0', 'handled')).length, (await numbers('consumer-1', 'handled')).length];
    assert.ok(work.every((n) => n > 0), `both replicas worked: ${work}`);
    t.diagnostic(`handled by replica: ${work}`);
  });

  test('messages wait through a clean stop and through a reload', async () => {
    for (const consumer of ['consumer-0', 'consumer-1']) await b.kill(consumer);
    const { code, log } = await b.run({ name: 'publisher', image: 'queue', args: ['publish', String(MESSAGES + 1), String(MESSAGES + 50)] });
    assert.equal(code, 0, log);
    const all = new RegExp(`^stored ${MESSAGES + 50}, waiting 50$`, 'm');
    // The last acks of the consumers may still be on their way.
    for (const deadline = Date.now() + 20_000; Date.now() < deadline && !all.test(await count()); );
    assert.match(await count(), all);

    await b.stop();
    const ends = await b.page.evaluate(() => events.filter((e) => e.type === 'exited').map((e) => `${e.pod} ${e.code}`));
    assert.equal(ends.at(-1), 'nats 0', 'the broker ends by itself, after everyone else');
    for (const come of ['back', 'back after a reload']) {
      if (come !== 'back') await b.page.reload();
      await b.start();
      await b.create(broker);
      await b.endpoints('nats', ['nats']);
      assert.match(await count(), all, come);
    }
  });
});
