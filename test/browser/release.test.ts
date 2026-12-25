// The folder that `npm run build` leaves behind, used as a page would: nothing
// comes from the repository.

import assert from 'node:assert/strict';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { Browser } from './harness.ts';

const root = path.resolve(import.meta.dirname, '../..');
const out = path.join(root, 'build/test-release');

interface Span {
  /** Left out when it is empty. */
  attributes?: Record<string, unknown>;
}

describe('a release', () => {
  let b: Browser;

  before(async () => {
    const { build } = (await import(path.join(root, 'scripts/build.mjs'))) as { build(o: object): Promise<unknown> };
    await build({ out, release: true });
    b = await Browser.open(out);
  });
  after(() => b?.close());

  /** Asks until the answer is not false, and says what was wrong when it never is. */
  async function poll<T>(what: string, ask: () => Promise<T | false>, ms = 60_000): Promise<T> {
    let last: unknown;
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 200))) {
      const answer = await ask().catch((err: unknown) => {
        last = err;
        return false as const;
      });
      if (answer !== false) return answer;
    }
    throw new Error(`waited too long for ${what}, last error: ${last}`);
  }

  async function get<T>(service: string, target: string): Promise<T> {
    const { status, text } = await b.fetch(service, target);
    if (status !== 200) throw new Error(`${service} ${target}: ${status} ${text}`);
    return JSON.parse(text) as T;
  }

  const allReady = () =>
    poll('the pods', async () => {
      const { items } = await get<{ items: { ready: boolean }[] }>('control-plane', '/api/pods');
      return items.length > 10 && items.every((p) => p.ready);
    });

  const pay = (key: string) =>
    b.fetch('payments-api', '/v1/payments', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': key },
      body: JSON.stringify({ customer_id: 'cus_1', merchant_id: 'mer_1', amount: 1250, currency: 'BRL', method: 'pix', country: 'BR', device_id: 'dev_1' }),
    });

  const finished = (id: string) =>
    poll('the payment to settle', async () => {
      const p = await get<{ status: string; history: { trace_id: string }[] }>('payments-api', `/v1/payments/${id}`);
      return ['settled', 'declined'].includes(p.status) && p;
    });

  test('runs a payment from its own manifests, and has the code of every span', async () => {
    await b.page.evaluate(async () => start({ manifests: await (await fetch('/cluster/manifests.yaml')).text() }));
    await allReady();
    const sent = await pay(crypto.randomUUID());
    assert.equal(sent.status, 202, sent.text);
    const payment = await finished((JSON.parse(sent.text) as { id: string }).id);
    // Pods send their spans in batches.
    const spans = await poll('spans of Go and Python', async () => {
      const traces = await Promise.all([...new Set(payment.history.map((h) => h.trace_id))].map((t) => get<{ spans: Span[] }>('telemetry', `/api/traces/${t}`)));
      const found = traces
        .flatMap((t) => t.spans)
        .flatMap(({ attributes: a }) => (a?.['code.file.path'] ? [{ file: String(a['code.file.path']), line: Number(a['code.line.number'] ?? 1) }] : []));
      return ['.go', '.py'].every((language) => found.some((s) => s.file.endsWith(language))) && found;
    });
    assert.equal(await b.page.evaluate(() => crossOriginIsolated), false, 'as on a host that sends no special headers');
    const listed = await b.page.evaluate(async () => (await (await fetch('/cluster/source/index.json')).json()) as string[]);
    for (const { file, line } of spans) {
      assert.ok(listed.includes(file), `${file} is not in source/`);
      const text = await b.page.evaluate(async (f) => (await fetch(`/cluster/source/${f}`)).text(), file);
      assert.ok(line <= text.split('\n').length, `${file} has no line ${line}`);
    }
  });

  test('payments go on by themselves after the disk was full', async () => {
    const devtools = await b.page.context().newCDPSession(b.page);
    const origin = await b.page.evaluate(() => location.origin);
    const { usage } = await devtools.send('Storage.getUsageAndQuota', { origin });
    await devtools.send('Storage.overrideQuotaForOrigin', { origin, quotaSize: usage });
    // The queue keeps the first error of a stream until it starts again.
    await poll('the queue to notice', async () => {
      await pay(crypto.randomUUID()).catch(() => {});
      return (await b.fetch('nats', '/healthz')).status === 503;
    });
    await devtools.send('Storage.overrideQuotaForOrigin', { origin });

    const key = crypto.randomUUID();
    const sent = await poll('an accepted payment', async () => {
      const answer = await pay(key);
      return answer.status === 202 && answer;
    });
    await finished((JSON.parse(sent.text) as { id: string }).id);
    await allReady();
    await b.stop();
  });
});
