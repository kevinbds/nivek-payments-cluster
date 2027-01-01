// Pods on another device: a second Chromium, with its own processes, joined
// through WebRTC.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

describe('a pod on another device', () => {
  let b: Browser;
  let device: Browser;

  before(async () => {
    await buildImages(['control', 'network']);
    [b, device] = await Promise.all([Browser.open(), Browser.open()]);
    await b.start();
    await b.join(device, 'phone', 256, ['network']);
    await b.create({ name: 'far', image: 'network', args: ['serve'], node: 'phone' });
    await b.create({ name: 'near', image: 'network', args: ['serve'] });
  });
  after(async () => {
    await b?.close();
    await device?.close();
  });

  const PORTS = [7, 8, 9, 10, 11, 12, 8080].map((p) => `peer:${p}`);

  for (const check of ['echo', 'half-close', 'read-deadline', 'write-deadline', 'refused', 'peer-closed']) {
    test(`from here to there: ${check}`, async () => {
      await b.endpoints('peer', ['far']);
      const { code, log } = await b.run({ name: 'client', image: 'network', args: [check] });
      assert.equal(code, 0, log);
    });

    test(`from there to here: ${check}`, async () => {
      await b.endpoints('peer', ['near']);
      const { code, log } = await b.run({ name: 'client', image: 'network', args: [check], node: 'phone', egress: PORTS });
      assert.equal(code, 0, log);
    });
  }

  test('the page talks to it like to any other', async () => {
    assert.equal((await b.fetch('far.pod', '/name')).text, 'far');
    assert.deepEqual(await device.page.evaluate(() => kubelet.pods), ['far']);
  });

  test('it cannot reach what its manifest does not name', async () => {
    await b.endpoints('peer', ['near']);
    const { code, log } = await b.run({ name: 'client', image: 'network', args: ['echo'], node: 'phone', egress: ['other:7'] });
    assert.equal(code, 1);
    assert.match(log, /connection refused|not in the egress/);
  });

  test('the device refuses what it did not agree to', async () => {
    await assert.rejects(b.create({ name: 'x', image: 'control', node: 'phone' }), /did not agree to run "control"/);
    await assert.rejects(b.create({ name: 'x', image: 'network', node: 'phone', memoryMiB: 200 }), /192 of 256 MiB left/);
    await assert.rejects(b.create({ name: 'x', image: 'network', node: 'phone', volume: { name: 'data', path: '/data' } }), /its disk is here/);
    await assert.rejects(b.create({ name: 'x', image: 'network', node: 'tablet' }), /node tablet is not in the cluster/);
  });

  test('when it leaves, its pods are over and their connections end', async () => {
    await b.endpoints('peer', ['far']);
    await b.forget('client');
    await b.create({ name: 'client', image: 'network', args: ['peer-killed'] });
    await b.line('client', 'blocked');
    await device.page.evaluate(() => kubelet.stop());
    const { code, log } = await b.exit('client');
    assert.equal(code, 0, log);
    assert.equal((await b.exit('far')).reason, 'NodeLost');
    await assert.rejects(b.create({ name: 'x', image: 'network', node: 'phone' }), /node phone is not in the cluster/);
  });

  test('a device that talks nonsense is cut off', async () => {
    await device.page.reload();
    await b.page.reload();
    await b.start();
    const left = b.page.evaluate(() => new Promise<string>((resolve) => cluster.addEventListener('node', ({ detail: e }) => e.type === 'left' && resolve(e.reason!))));
    await b.join(device, 'phone', 64, ['network']);
    await device.page.evaluate(async () => (await wire.port).postMessage(new Uint8Array([1, 0, 0, 0, 9, 0])));
    assert.match(await left, /a frame for connection 9, which nobody opened/);
  });
});
