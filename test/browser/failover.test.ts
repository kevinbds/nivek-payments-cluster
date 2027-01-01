// The promise of the whole project with a device that dies in the middle:
// payments go on, and no money is lost or moved twice.

import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

const base = path.resolve(import.meta.dirname, '../../deploy/base');
const SERVICES = ['platform', 'nats', 'postgres', 'migrate', 'payments-api', 'outbox-relay', 'processor', 'ledger', 'antifraud'];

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

interface Pod {
  name: string;
  deployment: string;
  node?: string;
  ready: boolean;
  restarts: number;
}

describe('a device that dies while it works', () => {
  let b: Browser;
  let device: Browser;

  before(async () => {
    await buildImages(['payments-cluster', 'broker', 'postgres', 'antifraud']);
    [b, device] = await Promise.all([Browser.open(), Browser.open()]);
  });
  after(async () => {
    await b?.close();
    await device?.close();
  });

  async function get<T>(service: string, target: string): Promise<T> {
    const { status, text } = await b.fetch(service, target);
    if (status !== 200) throw new Error(`${service} ${target}: ${status} ${text}`);
    return JSON.parse(text) as T;
  }

  async function poll<T>(what: string, ask: () => Promise<T | false | undefined>, ms = 60_000): Promise<T> {
    let last: unknown;
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 100))) {
      try {
        const answer = await ask();
        if (answer) return answer;
      } catch (err) {
        last = err;
      }
    }
    throw new Error(`waited too long for ${what}, last error: ${last}`);
  }

  const antifraud = (node: string) =>
    poll(`antifraud on ${node}`, async () => {
      const { items } = await get<{ items: Pod[] }>('control-plane', '/api/pods');
      return items.find((p) => p.deployment === 'antifraud' && p.node === node && p.ready);
    });

  const invariants = () => get<{ ok: boolean; violations: string[] }>('payments-api', '/v1/invariants');

  test('no payment is lost or settled twice', async (t) => {
    const files = await Promise.all(SERVICES.map((s) => readFile(path.join(base, `${s}.yaml`), 'utf8')));
    await b.start({ manifests: files.join('\n---\n'), controlPlane: { env: { NODE_MONITOR_GRACE_PERIOD: '3s' } } });
    await b.join(device, 'phone', 64, ['antifraud']);
    await antifraud('local');

    // Somebody moves the service there. The old pod goes on until the new one is ready.
    const moved = (files.at(-1) ?? '').replace('\n      containers:', PLACEMENT);
    const answer = await b.fetch('control-plane', '/api/manifests', { method: 'PUT', body: moved });
    assert.equal(answer.status, 200, answer.text);
    const there = await antifraud('phone');

    // One payment after the other, from before the death until after the recovery.
    const sent: string[] = [];
    let going = true;
    const sending = (async () => {
      for (let i = 0; going; i++) {
        const { status, text } = await b.fetch('payments-api', '/v1/payments', {
          method: 'POST',
          headers: { 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID() },
          body: JSON.stringify({ customer_id: `cus_${i}`, merchant_id: 'mer_1', amount: 1250, currency: 'BRL', method: 'pix', country: 'BR', device_id: `dev_${i}` }),
        });
        assert.equal(status, 202, text);
        sent.push((JSON.parse(text) as { id: string }).id);
      }
    })();
    sending.catch(() => {});
    const done = async (id: string) => ['settled', 'declined'].includes((await get<{ status: string }>('payments-api', `/v1/payments/${id}`)).status);
    await poll('payments that went through the phone', async () => sent.length > 20 && done(sent[10]!));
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
    for (const id of sent) await poll(`payment ${id}`, () => done(id));
    t.diagnostic(`${sent.length} payments, the last one finished ${Date.now() - died} ms after the death`);
    assert.equal(new Set(sent).size, sent.length);
    assert.deepEqual((await invariants()).violations, []);
    await b.stop();
  });
});
