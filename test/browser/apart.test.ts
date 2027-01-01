// A small device keeps the broker, the database and the control plane. All the
// other services of a payment wait for a device to join, and run there.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { ANCHORED, Bank, manifests, STATELESS } from './bank.ts';
import { Browser, buildImages } from './harness.ts';

/** They talk to each other there: every one sends its traces to `telemetry`. */
const MOVED = [...STATELESS, 'telemetry'];

/** Nowhere but on a computer that joined. */
const ELSEWHERE = `
      nodeSelector: {kind: computer}
      tolerations:
        - {key: cluster.browser/guest, operator: Exists, effect: NoSchedule}
      containers:`;

describe('a cluster that is too large for one device', () => {
  let b: Browser;
  let other: Browser;

  before(async () => {
    await buildImages(['payments-cluster', 'broker', 'postgres', 'antifraud', 'telemetry']);
    [b, other] = await Promise.all([Browser.open(), Browser.open()]);
  });
  after(async () => {
    await b?.close();
    await other?.close();
  });

  test('every service without a disk runs on the other one', async () => {
    const bank = new Bank(b);
    const moved = async () => (await bank.pods()).filter((p) => MOVED.includes(p.deployment));
    await b.start({ manifests: [...(await manifests(ANCHORED)), ...(await manifests(MOVED)).map((m) => m.replace('\n      containers:', ELSEWHERE))].join('\n---\n'), controlPlane: {} });
    await bank.poll('pods that wait for a device', async () => {
      const pods = await moved();
      return MOVED.every((s) => pods.some((p) => p.deployment === s)) && pods.every((p) => p.reason === 'Unschedulable');
    });

    await b.join(other, 'computer', 640, ['payments-cluster', 'antifraud', 'telemetry'], { kind: 'computer' });
    await bank.poll('all of them there', async () => {
      const pods = await moved();
      return pods.every((p) => p.ready && p.node === 'computer');
    }, 90_000);
    for (let i = 0; i < 20; i++) {
      const id = await bank.pay(`cus_${i}`);
      await bank.poll(`payment ${id}`, () => bank.done(id));
    }
    assert.deepEqual((await bank.invariants()).violations, []);
    await b.stop();
  });
});
