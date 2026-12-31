// One cold cluster. A wrong, missing or late answer must not change the money.
import assert from 'node:assert/strict';
import path from 'node:path';
import { test } from 'node:test';
import type { ScoreEvent, ScoreTask } from '../../runtime/src/client.ts';
import { Browser } from './harness.ts';

declare global {
  var attempts: ScoreTask[];
  var outcomes: ScoreEvent[];
}

test('optional scoring, local verification and per-payment proof', { timeout: 150_000 }, async (t) => {
  const b = await Browser.open(path.resolve(import.meta.dirname, '../../dist'));
  t.after(() => b.close());
  await b.page.evaluate(async () => {
    window.attempts = [];
    window.outcomes = [];
    await start({
      manifests: await (await fetch('/cluster/manifests.yaml')).text(),
      scoreDevicePrefix: 'trial-',
      scoreTimeoutMs: 300,
      score: async (task, signal) => {
        attempts.push(task);
        if (task.deviceId === 'trial-wrong') return { score: 1, decision: 'decline', reasons: [] };
        if (task.deviceId === 'trial-null') return null;
        if (task.deviceId === 'trial-late') await new Promise<void>((done) => signal.addEventListener('abort', () => done()));
        // First Pix at this amount and with this customer and device.
        return { score: 0, decision: 'approve', reasons: [] };
      },
      onscore: (event) => outcomes.push(event),
    });
  });
  async function waitFor(path: string, ready: (text: string) => boolean = () => true): Promise<string> {
    for (const end = Date.now() + 60_000; Date.now() < end;) {
      const res = await b.fetch('payments-api', path).catch(() => null);
      if (res?.status === 200 && ready(res.text)) return res.text;
      await new Promise((done) => setTimeout(done, 200));
    }
    const logs = await b.page.evaluate(() => events.filter((e) => e.type === 'log' || e.type === 'exited').slice(-20));
    throw new Error(path + ' timed out ' + JSON.stringify(logs));
  }
  await waitFor('/readyz');
  const unknown = await b.fetch('payments-api', '/v1/payments/' + crypto.randomUUID() + '/proof');
  assert.equal(unknown.status, 404, unknown.text);
  for (const [device, expected] of [
    ['other', []],
    ['trial-ok', ['accepted']],
    ['trial-wrong', ['invalid']],
    ['trial-null', ['local']],
    ['trial-late', ['timeout', 'late']],
  ] as const) {
    const post = {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID() },
      body: JSON.stringify({ customer_id: device, merchant_id: 'store', amount: 1250, currency: 'BRL', method: 'pix', country: 'BR', device_id: device }),
    };
    const sent = await b.fetch('payments-api', '/v1/payments', post);
    assert.equal(sent.status, 202, sent.text);
    const { id } = JSON.parse(sent.text);
    const target = '/v1/payments/' + id;
    const answer = JSON.parse(await waitFor(target, (text) => ['settled', 'failed', 'declined'].includes(JSON.parse(text).status)));
    assert.equal(answer.status, 'settled', JSON.stringify(answer));
    assert.equal(answer.score, 0);
    const again = await b.fetch('payments-api', '/v1/payments', post);
    assert.equal(JSON.parse(again.text).id, id);
    const proof = await b.fetch('payments-api', target + '/proof');
    assert.equal(proof.status, 200, proof.text);
    assert.deepEqual(JSON.parse(proof.text), { payment_id: id, transfers: 1, entries: 3, debits: 1250, credits: 1250, accounts_match: true });
    const trace = await b.page.evaluate((key) => ({
      events: outcomes.filter((e) => e.paymentId === key),
      calls: attempts.filter((e) => e.paymentId === key),
    }), id);
    assert.deepEqual(trace.events.map((e) => e.outcome), expected, device);
    assert.equal(trace.calls.length, expected.length ? 1 : 0);
    for (const e of trace.events) assert.equal(e.attemptId, trace.calls[0]?.attemptId);
    for (const call of trace.calls) {
      assert.equal(call.deviceId, device);
      assert.equal(call.signals.length, 9);
      assert.ok(call.signals.every(Number.isFinite));
    }
  }
  await b.stop();
});
