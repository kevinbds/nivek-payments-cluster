// The promise of the whole project with a device that dies in the middle:
// payments go on, and no money is lost or moved twice.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { ANCHORED, Bank, manifests, STATELESS } from './bank.ts';
import { Browser, buildImages } from './harness.ts';

/** The pod would rather be on the phone, and waits two seconds for one that went silent. */
const PLACEMENT = `
      affinity:
        nodeAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              preference: {matchExpressions: [{key: kubernetes.io/hostname, operator: In, values: [phone]}]}
      tolerations:
        - {key: cluster.browser/guest, operator: Exists, effect: NoSchedule}
        - {key: node.kubernetes.io/unreachable, operator: Exists, effect: NoExecute, tolerationSeconds: 2}
      containers:`;

describe('a device that dies while it works', () => {
  let b: Browser;
  let device: Browser;
  let bank: Bank;

  before(async () => {
    await buildImages(['payments-cluster', 'broker', 'postgres', 'antifraud']);
    [b, device] = await Promise.all([Browser.open(), Browser.open()]);
    bank = new Bank(b);
  });
  after(async () => {
    await b?.close();
    await device?.close();
  });

  const antifraud = (node: string) => bank.poll(`antifraud on ${node}`, async () => (await bank.pods()).find((p) => p.deployment === 'antifraud' && p.node === node && p.ready));

  test('no payment is lost or settled twice', async (t) => {
    await b.start({ manifests: [...(await manifests(ANCHORED)), ...(await manifests(STATELESS))].join('\n---\n'), controlPlane: { env: { NODE_MONITOR_GRACE_PERIOD: '3s' } } });
    await b.join(device, 'phone', 64, ['antifraud']);
    await antifraud('local');

    // Somebody moves the service there. The old pod goes on until the new one is ready.
    const moved = (await manifests(['antifraud'])).join().replace('\n      containers:', PLACEMENT);
    const answer = await b.fetch('control-plane', '/api/manifests', { method: 'PUT', body: moved });
    assert.equal(answer.status, 200, answer.text);
    const there = await antifraud('phone');

    // One payment after the other, from before the death until after the recovery.
    const sent: string[] = [];
    let going = true;
    const sending = (async () => {
      for (let i = 0; going; i++) sent.push(await bank.pay(`cus_${i}`));
    })();
    sending.catch(() => {});
    await bank.poll('payments that went through the phone', async () => sent.length > 20 && bank.done(sent[10]!));
    assert.ok(await device.page.evaluate(() => events.some((e) => e.type === 'log' && e.line?.includes('payment scored'))), 'the phone did the work');

    const died = Date.now();
    await device.crash();
    const here = await antifraud('local');
    t.diagnostic(`ready again after ${Date.now() - died} ms`);
    assert.notEqual(here.name, there.name, 'a new pod, which no back-off holds');
    assert.equal(here.restarts, 0);
    const reasons = (await b.fetch('control-plane', '/api/events')).text.split('\n').filter(Boolean).map((l) => (JSON.parse(l) as { reason: string }).reason);
    for (const reason of ['RegisteredNode', 'NodeNotReady', 'TaintManagerEviction']) assert.ok(reasons.includes(reason), `no event ${reason}`);

    await new Promise((resolve) => setTimeout(resolve, 1_000));
    going = false;
    await sending;
    for (const id of sent) await bank.poll(`payment ${id}`, () => bank.done(id));
    t.diagnostic(`${sent.length} payments, the last one finished ${Date.now() - died} ms after the death`);
    assert.equal(new Set(sent).size, sent.length);
    assert.deepEqual((await bank.invariants()).violations, []);
  });
});
