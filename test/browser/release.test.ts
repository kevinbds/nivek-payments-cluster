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

  test('runs a payment from its own manifests, and has the code of every span', async () => {
    const spans = await b.page.evaluate(async () => {
      const manifests = await (await fetch('/cluster/manifests.yaml')).text();
      await start({ manifests });
      const get = async (service: string, path: string) => (await cluster.fetch(service, path)).json();
      const poll = async <T>(what: string, ask: () => Promise<T | false>): Promise<T> => {
        let last: unknown;
        for (const end = Date.now() + 60_000; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 200))) {
          const answer = await ask().catch((err: unknown) => {
            last = err;
            return false as const;
          });
          if (answer !== false) return answer;
        }
        throw new Error(`waited too long for ${what}, last error: ${last}`);
      };
      await poll('the pods', async () => {
        const { items } = (await get('control-plane', '/api/pods')) as { items: { ready: boolean }[] };
        return items.length > 10 && items.every((p) => p.ready);
      });
      const sent = await cluster.fetch('payments-api', '/v1/payments', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID() },
        body: JSON.stringify({ customer_id: 'cus_1', merchant_id: 'mer_1', amount: 1250, currency: 'BRL', method: 'pix', country: 'BR', device_id: 'dev_1' }),
      });
      if (sent.status !== 202) throw new Error(`refused: ${sent.status} ${await sent.text()}`);
      const { id } = (await sent.json()) as { id: string };
      const payment = await poll('the payment to settle', async () => {
        const p = (await get('payments-api', `/v1/payments/${id}`)) as { status: string; history: { trace_id: string }[] };
        return ['settled', 'declined'].includes(p.status) && p;
      });
      // Pods send their spans in batches.
      return poll('spans of Go and Python', async () => {
        const traces = await Promise.all([...new Set(payment.history.map((h) => h.trace_id))].map((t) => get('telemetry', `/api/traces/${t}`)));
        const found = (traces as { spans: Span[] }[])
          .flatMap((t) => t.spans)
          .flatMap(({ attributes: a }) => (a?.['code.file.path'] ? [{ file: String(a['code.file.path']), line: Number(a['code.line.number'] ?? 1) }] : []));
        return ['.go', '.py'].every((language) => found.some((s) => s.file.endsWith(language))) && found;
      });
    });
    assert.equal(await b.page.evaluate(() => crossOriginIsolated), false, 'as on a host that sends no special headers');
    const listed = await b.page.evaluate(async () => (await (await fetch('/cluster/source/index.json')).json()) as string[]);
    for (const { file, line } of spans) {
      assert.ok(listed.includes(file), `${file} is not in source/`);
      const text = await b.page.evaluate(async (f) => (await fetch(`/cluster/source/${f}`)).text(), file);
      assert.ok(line <= text.split('\n').length, `${file} has no line ${line}`);
    }
    await b.stop();
  });
});
