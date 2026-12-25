// Pods talking to pods and to the page, in Chromium.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

describe('pod network', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['control', 'network']);
    b = await Browser.open();
    await b.start();
    await b.create({ name: 'peer', image: 'network', args: ['serve'] });
    await b.endpoints('peer', ['peer']);
  });
  after(() => b?.close());

  for (const check of ['echo', 'half-close', 'read-deadline', 'write-deadline', 'refused', 'peer-closed', 'listener-closed']) {
    test(`Go to Go: ${check}`, async () => {
      const { code, log } = await b.run({ name: 'client', image: 'network', args: [check] });
      assert.equal(code, 0, log);
    });
  }

  test('killing a pod resets its connections', async () => {
    await b.create({ name: 'victim', image: 'network', args: ['serve'] });
    await b.endpoints('peer', ['victim']);
    await b.forget('client');
    await b.create({ name: 'client', image: 'network', args: ['peer-killed'] });
    await b.line('client', 'blocked');
    await b.kill('victim');
    const { code, log } = await b.exit('client');
    assert.equal(code, 0, log);
    assert.equal((await b.exit('victim')).reason, 'Killed');
    await b.endpoints('peer', ['peer']);
  });

  test('what a pod sent before it died is read before the reset', async () => {
    await b.create({ name: 'victim', image: 'network', args: ['serve'] });
    await b.endpoints('peer', ['victim']);
    await b.ready('victim.pod');
    await b.forget('client');
    await b.create({ name: 'client', image: 'network', args: ['last-words'] });
    // The client is in a loop when its peer dies, so data and reset wait together.
    await Promise.all([b.line('client', 'busy'), b.line('victim', 'sent my last words')]);
    await b.kill('victim');
    const { code, log } = await b.exit('client');
    assert.equal(code, 0, log);
    await b.endpoints('peer', ['peer']);
  });

  test('a dial to a frozen pod ends, and the pod finds it closed later', async () => {
    await b.create({ name: 'statue', image: 'network', args: ['freeze'] });
    await b.endpoints('peer', ['statue']);
    await b.line('statue', 'frozen');
    const { code, log } = await b.run({ name: 'client', image: 'network', args: ['dial-frozen'] });
    assert.equal(code, 0, log);
    const statue = await b.exit('statue');
    assert.equal(statue.code, 0, statue.log);
    await b.endpoints('peer', ['peer']);
  });

  test('dialing a service goes around its pods and skips the dead ones', async () => {
    await b.create({ name: 'second', image: 'network', args: ['serve'] });
    await b.endpoints('pair', ['peer', 'second', 'never-existed']);
    const ask = async (service: string) => (await b.fetch(service, '/name')).text;
    await b.ready('second.pod');
    const answers = await Promise.all(Array.from({ length: 6 }, () => ask('pair')));
    assert.deepEqual(answers.sort(), ['peer', 'peer', 'peer', 'second', 'second', 'second']);
    await b.kill('second');
    assert.deepEqual(await Promise.all([ask('pair'), ask('pair')]), ['peer', 'peer']);
    await assert.rejects(ask('second.pod'), /no ready pod for second\.pod/);
  });
});

describe('HTTP from the page to Go', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['control', 'network']);
    b = await Browser.open();
    await b.start();
    await b.create({ name: 'web', image: 'network', args: ['serve'] });
    await b.endpoints('web', ['web']);
    await b.ready('web');
  });
  after(() => b?.close());

  test('status, headers and a small body', async () => {
    const ok = await b.fetch('web', '/name');
    assert.deepEqual([ok.status, ok.text], [200, 'web']);
    assert.equal((await b.fetch('web', '/nothing')).status, 404);
    const typed = await b.fetch('web', '/echo', { method: 'POST', body: 'olá', headers: { 'content-type': 'text/x-test' } });
    assert.deepEqual([typed.text, typed.headers['x-content-type']], ['olá', 'text/x-test']);
  });

  test('bodies larger than the window stream both ways at once', async () => {
    const result = await b.page.evaluate(async () => {
      const chunk = 100_003;
      const total = 50 * chunk;
      let made = 0;
      const body = new ReadableStream<Uint8Array>(
        {
          pull(out) {
            if (made === total) return out.close();
            out.enqueue(Uint8Array.from({ length: chunk }, (_, i) => (made + i) % 251));
            made += chunk;
          },
        },
        { highWaterMark: 0 },
      );
      const res = await cluster.fetch('web', '/echo', { method: 'POST', body });
      const reader = res.body!.getReader();
      // Nobody reads the answer yet, so the server stops reading and the upload must stop too.
      await new Promise((resolve) => setTimeout(resolve, 300));
      const stalled = made;
      let got = 0;
      let intact = true;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        for (let i = 0; i < value.length; i += 997) intact &&= value[i] === (got + i) % 251;
        got += value.length;
      }
      return { stalled, got, total, intact };
    });
    assert.equal(result.got, result.total);
    assert.ok(result.intact);
    assert.ok(result.stalled < result.total, `backpressure stopped the upload at ${result.stalled} of ${result.total}`);
  });

  test('an answer that nobody reads for a while is not taken for a dropped one', async () => {
    const size = 3 << 20;
    const got = await b.page.evaluate(async (size) => {
      const ask = () => cluster.fetch('web', '/echo', { method: 'POST', body: new Uint8Array(size) });
      const reader = (await ask()).body!.getReader();
      const response = await ask();
      // Garbage, so that the browser collects many times what is young.
      for (let i = 0; i < 100; i++) {
        Array.from({ length: 20_000 }, () => ({}));
        await new Promise((resolve) => setTimeout(resolve));
      }
      let read = 0;
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        read += value.length;
      }
      return [read, (await response.arrayBuffer()).byteLength];
    }, size);
    assert.deepEqual(got, [size, size]);
  });

  test('an answer before the end of the upload is not lost', async () => {
    const res = await b.page.evaluate(async () => {
      const r = await cluster.fetch('web', '/refuse', { method: 'POST', body: new Uint8Array(8 << 20) });
      return { status: r.status, text: await r.text() };
    });
    assert.deepEqual(res, { status: 413, text: 'too much\n' });
  });

  test('a body cut in the middle is an error', async () => {
    await assert.rejects(b.fetch('web', '/cut'), /connection (closed|reset)/);
  });

  test('aborting tells the server that the client left', async () => {
    const name = await b.page.evaluate(async () => {
      const abort = new AbortController();
      const waiting = cluster.fetch('web', '/wait', { signal: abort.signal }).catch((e: Error) => e.name);
      setTimeout(() => abort.abort(), 50);
      return waiting;
    });
    assert.equal(name, 'AbortError');
    assert.equal((await b.fetch('web', '/gone')).text, 'client left');
  });

  test('killing the server ends the request', async () => {
    await b.create({ name: 'doomed', image: 'network', args: ['serve'] });
    await b.ready('doomed.pod');
    const waiting = b.fetch('doomed.pod', '/wait');
    waiting.catch(() => {});
    await b.page.waitForTimeout(50);
    await b.kill('doomed');
    await assert.rejects(waiting, /connection reset/);
  });
});
