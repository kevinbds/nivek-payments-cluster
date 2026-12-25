// How pods end, and what the kernel does about it.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

describe('pod lifecycle', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['control', 'hog', 'network', 'script']);
    b = await Browser.open();
    await b.start();
  });
  after(() => b?.close());

  test('a pod over its memory limit is OOMKilled, however many goroutines it has', async () => {
    for (const how of ['parked', 'memory']) {
      const { reason, code, log } = await b.run({ name: 'hog', image: 'hog', args: [how], memoryMiB: 48 });
      assert.deepEqual([reason, code], ['OOMKilled', 137], log.slice(0, 500));
      assert.match(log, /fatal error: .*out of memory/);
    }
    const peak = await b.page.evaluate(() => Math.max(...events.flatMap((e) => (e.pod === 'hog' && e.type === 'usage' ? [e.memoryBytes!] : []))));
    assert.ok(peak > 40 << 20 && peak <= 48 << 20, `peak of ${peak >> 20} MiB with a limit of 48`);
  });

  test('garbage is collected instead of reaching the limit', async () => {
    const { reason, log } = await b.run({ name: 'hog', image: 'hog', args: ['garbage'], memoryMiB: 48 });
    assert.equal(reason, 'Completed', log.slice(0, 500));
  });

  test('a panic is an Error, even when it talks about memory', async () => {
    const { reason, code, log } = await b.run({ name: 'hog', image: 'hog', args: ['panic'] });
    assert.deepEqual([reason, code], ['Error', 2]);
    assert.match(log, /panic: on purpose[\s\S]*main\.main\(\)/);
  });

  test('exit codes and the last line without a newline', async () => {
    const three = await b.run({ name: 'hog', image: 'hog', args: ['exit', '3'] });
    assert.deepEqual(three, { code: 3, reason: 'Error', log: 'last words without a newline' });
    assert.equal((await b.run({ name: 'hog', image: 'hog', args: ['exit', '0'] })).reason, 'Completed');
  });

  test('a limit below what the image needs to start is refused', async () => {
    await assert.rejects(b.create({ name: 'tiny', image: 'hog', memoryMiB: 1 }), /needs \d+ MiB to start and the limit is 1 MiB/);
    await assert.rejects(b.create({ name: 'ghost', image: 'nothing' }), /image "nothing" does not exist/);
    // The names are free again.
    await b.run({ name: 'tiny', image: 'hog', args: ['exit', '0'] });
  });

  test('a name is taken until its pod ends', async () => {
    await b.create({ name: 'web', image: 'network', args: ['serve'] });
    await assert.rejects(b.create({ name: 'web', image: 'network', args: ['serve'] }), /already exists/);
    await b.kill('web');
    await b.exit('web');
    await b.create({ name: 'web', image: 'network', args: ['serve'] });
    await b.kill('web');
  });

  test('pods with different limits share one compiled image', async () => {
    const limits = [48, 56, 64];
    for (const memoryMiB of limits) await b.create({ name: `hog-${memoryMiB}`, image: 'hog', args: ['memory'], memoryMiB });
    for (const memoryMiB of limits) {
      const { reason } = await b.exit(`hog-${memoryMiB}`);
      assert.equal(reason, 'OOMKilled');
      const peak = await b.page.evaluate((pod) => Math.max(...events.flatMap((e) => (e.pod === pod && e.type === 'usage' ? [e.memoryBytes!] : []))), `hog-${memoryMiB}`);
      assert.ok(peak > (memoryMiB - 8) << 20 && peak <= memoryMiB << 20, `peak of ${peak >> 20} MiB with a limit of ${memoryMiB}`);
    }
  });

  describe('a pod that is asked to stop', () => {
    const start = async (name: string, spec: { image: string; args: string[] }) => {
      await b.forget(name);
      await b.create({ name, ...spec });
      await b.line(name, 'waiting');
    };
    const timed = async (stop: Promise<void>, pod: string) => {
      const since = Date.now();
      await stop;
      return { ...(await b.exit(pod)), ms: Date.now() - since };
    };

    test('finishes its work and reports its own code', async () => {
      await start('go', { image: 'network', args: ['stop', 'willing'] });
      const { code, reason, log } = await b.stopPod('go', '30s').then(() => b.exit('go'));
      assert.deepEqual([code, reason, log], [7, 'Error', 'waiting\nasked to stop\ndone']);
      await start('script', { image: 'script', args: ['stop'] });
      const js = await b.stopPod('script', '30s').then(() => b.exit('script'));
      assert.deepEqual([js.code, js.reason], [0, 'Completed']);
      assert.match(js.log, /finishing: Error: the pod is stopping/);
    });

    test('ends at once when it does not know how to stop', async () => {
      await start('go', { image: 'network', args: ['stop', 'unaware'] });
      const go = await timed(b.stopPod('go', '30s'), 'go');
      assert.deepEqual([go.code, go.reason], [143, 'Error']);
      await b.forget('script');
      await b.create({ name: 'script', image: 'script', args: ['serve'] });
      await b.line('script', 'listening');
      const js = await timed(b.stopPod('script', '30s'), 'script');
      assert.equal(js.code, 143);
      assert.ok(go.ms < 10_000 && js.ms < 10_000, `${go.ms} and ${js.ms} ms`);
    });

    test('is killed after the grace period, also when it is frozen', async () => {
      for (const how of ['stubborn', 'frozen']) {
        await start('go', { image: 'network', args: ['stop', how] });
        const { code, reason, ms } = await timed(b.stopPod('go', '400ms'), 'go');
        assert.deepEqual([code, reason], [137, 'Killed'], how);
        assert.ok(ms >= 400, `${how}: killed after ${ms} ms`);
      }
    });

    test('gets less time when it is asked again, never more', async () => {
      await start('go', { image: 'network', args: ['stop', 'stubborn'] });
      await b.stopPod('go', '300ms');
      const longer = await timed(b.stopPod('go', '30s'), 'go');
      assert.equal(longer.reason, 'Killed');
      await start('go', { image: 'network', args: ['stop', 'stubborn'] });
      await b.stopPod('go', '720h'); // More than a timer can count.
      const shorter = await timed(b.stopPod('go', '300ms'), 'go');
      assert.deepEqual([shorter.reason, shorter.log], ['Killed', 'waiting\nasked to stop']);
      assert.ok(longer.ms < 20_000 && shorter.ms >= 300 && shorter.ms < 20_000, `${longer.ms} and ${shorter.ms} ms`);
    });
  });

  test('connections left open are closed when the process exits', async () => {
    await b.create({ name: 'web', image: 'network', args: ['serve'] });
    await b.endpoints('peer', ['web']);
    await b.ready('web.pod');
    assert.equal((await b.run({ name: 'client', image: 'network', args: ['exit'] })).code, 0);
    assert.equal((await b.fetch('web.pod', '/name')).text, 'web', 'the server is fine');
    await b.kill('web');
  });

  test('the control plane comes back and finds the pods that kept running', async () => {
    await b.create({ name: 'survivor', image: 'network', args: ['serve'] });
    await b.forget('control-plane');
    await b.kill('control-plane');
    await b.ready('control-plane', '/readyz');
    const history = await b.page.evaluate(async () => {
      const res = await cluster.fetch('control-plane', '/events');
      const { value } = await res.body!.getReader().read();
      return new TextDecoder().decode(value);
    });
    assert.match(history, /"pod":"survivor","type":"started"/);
    assert.equal((await b.fetch('survivor.pod', '/name')).text, 'survivor');
  });

  describe('JavaScript images', () => {
    test('serve HTTP, read their assets and log', async () => {
      await b.forget('script');
      await b.create({ name: 'script', image: 'script', args: ['serve'], env: { GREETING: 'hello' } });
      await b.line('script', 'listening');
      const res = await b.fetch('script.pod', '/greet?name=pod', { method: 'POST', body: 'a body' });
      assert.deepEqual(JSON.parse(res.text), { method: 'POST', query: 'pod', body: 'a body', from: 'page', greeting: 'hello' });
      assert.equal(res.headers['x-served-by'], 'script');
      assert.equal((await b.fetch('script.pod', '/asset')).text, 'from a file next to the image\n');
      assert.equal((await b.fetch('script.pod', '/echo', { method: 'POST', body: 'x'.repeat(300_000) })).text.length, 300_000);
      assert.equal((await b.fetch('script.pod', '/throw')).status, 500);
      await b.line('script', 'on purpose');
      await b.kill('script');
    });

    test('read an asset that the build generated and had to split', async () => {
      const { code, log } = await b.run({ name: 'script', image: 'script', args: ['big-asset'] });
      assert.equal(code, 0, log);
      assert.match(log, /^asset big\.bin is split: use fetchAsset$/m);
      assert.match(log, /^22020096 bytes, intact$/m);
    });

    test('have their long lines cut', async () => {
      await b.run({ name: 'script', image: 'script', args: ['long-line'] });
      const lines = await b.page.evaluate(() => events.flatMap((e) => (e.pod === 'script' && e.type === 'log' ? [e.line!] : [])));
      assert.deepEqual(lines.map((l) => l.length), [16384, 16384, 8192]);
      assert.equal(lines.join(''), '0123456789'.repeat(4096));
    });

    test('exit when run ends, and fail when it throws', async () => {
      assert.equal((await b.run({ name: 'script', image: 'script', args: ['end'] })).reason, 'Completed');
      const failed = await b.run({ name: 'script', image: 'script', args: ['fail'] });
      assert.deepEqual([failed.reason, failed.code], ['Error', 1]);
      assert.match(failed.log, /Error: failed on purpose/);
      const later = await b.run({ name: 'script', image: 'script', args: ['fail-later'] });
      assert.equal(later.reason, 'Error', 'an exception in a callback ends the pod');
    });

    test('the limit covers the wasm memories they create', async () => {
      const { reason, log } = await b.run({ name: 'script', image: 'script', args: ['hog'], memoryMiB: 32 });
      assert.equal(reason, 'OOMKilled', log);
      assert.match(log, /^grew to (1\d|2\d|3[0-2]) MiB$/m);
      const usage = await b.page.evaluate(() => Math.max(...events.flatMap((e) => (e.pod === 'script' ? [e.memoryBytes ?? 0] : []))));
      assert.ok(usage > 16 << 20 && usage <= 32 << 20, `${usage}`);
    });
  });
});

test('a second tab cannot run the same cluster', async () => {
  await buildImages(['control']);
  const b = await Browser.open();
  try {
    await b.start();
    const other = await b.page.context().newPage();
    await other.goto(b.page.url());
    const message = other.evaluate(() => start({ controlPlane: { image: 'control', args: [] } }).then(() => 'started', (e: Error) => e.message));
    assert.equal(await message, 'the cluster is already running in another tab');
    await b.stop();
    await other.evaluate(() => start({ controlPlane: { image: 'control', args: [] } }));
  } finally {
    await b.close();
  }
});

test('a start that is given up leaves room for the next one', async () => {
  await buildImages(['control']);
  const b = await Browser.open();
  try {
    const { refused, ms, status } = await b.page.evaluate(async () => {
      const controlPlane = { image: 'control', args: [] };
      const given = new AbortController();
      const first = start({ controlPlane, signal: given.signal }).then(() => 'started', (e: Error) => e.name);
      // From here on it holds the lock and its control plane runs.
      await until((e) => e.pod === 'control-plane' && e.type === 'started');
      given.abort();
      const refused = await first;
      const since = performance.now();
      const later = new AbortController();
      await start({ controlPlane, signal: later.signal });
      const ms = performance.now() - since;
      later.abort(); // Too late to mean anything.
      return { refused, ms, status: (await cluster.fetch('control-plane', '/readyz')).status };
    });
    assert.equal(refused, 'AbortError');
    assert.ok(ms < 8_000, `the next start waited ${ms} ms`);
    assert.equal(status, 200);
  } finally {
    await b.close();
  }
});
