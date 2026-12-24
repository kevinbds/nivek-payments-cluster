// Files of a Go pod: the same answers as Linux, and nothing lost in a kill.

import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { promisify } from 'node:util';
import { Browser, buildImages } from './harness.ts';

describe('volumes', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['control', 'files']);
    b = await Browser.open();
    await b.start();
  });
  after(() => b?.close());

  test('the same program sees the same file system as on Linux', async () => {
    const dir = await mkdtemp(path.join(tmpdir(), 'files-'));
    const linux = await promisify(execFile)('go', ['run', './test/browser/fixtures/files', 'semantics', dir], {
      cwd: path.resolve(import.meta.dirname, '../..'),
    });
    await rm(dir, { recursive: true });
    assert.ok(linux.stdout.includes('remove all'));

    const volume = { name: 'semantics', path: '/data' };
    const durable = await b.run({ name: 'files', image: 'files', args: ['semantics', '/data'], volume });
    assert.equal(durable.log, linux.stdout.trimEnd());
    const inMemory = await b.run({ name: 'files', image: 'files', args: ['semantics', '/tmp'] });
    assert.equal(inMemory.log, linux.stdout.trimEnd());
  });

  test('a pod killed while it writes leaves everything it said it wrote', async () => {
    const spec = { image: 'files', args: ['write', '/data'], volume: { name: 'killed', path: '/data' } };
    let wrote = 0;
    let checkpoint = 0;
    // The kill comes between two operations of the volume. The ones in the middle
    // of an operation are in runtime/test/volume.test.ts, at every single write.
    for (let life = 0; life < 6; life++) {
      const name = `writer-${life}`;
      await b.create({ name, ...spec });
      const recovered = Number((await b.line(name, 'recovered')).split(' ')[1]);
      assert.ok(recovered > wrote, `${wrote} records were written and the next pod starts at ${recovered}`);
      await b.line(name, `wrote ${recovered + life * 200}`);
      await b.kill(name);
      const { log, reason } = await b.exit(name);
      assert.equal(reason, 'Killed', log.slice(-1000));
      assert.ok(Number(/^found checkpoint (\d+)$/m.exec(log)?.[1] ?? 0) >= checkpoint);
      wrote = Number([...log.matchAll(/^wrote (\d+)$/gm)].at(-1)![1]);
      checkpoint = Number([...log.matchAll(/^checkpoint (\d+)$/gm)].at(-1)?.[1] ?? checkpoint);
    }
  });

  test('a volume has one owner, and the next one waits for it', async () => {
    const spec = { image: 'files', args: ['write', '/data'], volume: { name: 'shared', path: '/data' } };
    await b.create({ name: 'owner', ...spec });
    await b.line('owner', 'wrote 5');
    await b.create({ name: 'next', ...spec });
    await b.line('next', 'waiting for volume shared');
    const killed = Date.now();
    await b.kill('owner');
    await b.line('next', 'recovered');
    // Chromium gives two seconds to a worker that never returns to its event loop.
    assert.ok(Date.now() - killed < 1500, 'a pod busy with files still dies at once');
    await b.kill('next');
  });

  test('a reload of the page keeps the volumes', async () => {
    const spec = { image: 'files', args: ['write', '/data'], volume: { name: 'reload', path: '/data' } };
    await b.create({ name: 'before', ...spec });
    await b.line('before', 'wrote 50');
    // The page goes away with the pod in the middle of its work.
    await b.page.reload();
    await b.start();
    await b.create({ name: 'after', ...spec });
    const line = await b.line('after', 'recovered');
    assert.ok(Number(line.split(' ')[1]) > 50, line);
    await b.kill('after');
  });
});
