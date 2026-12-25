// The antifraud image in Chromium, between the real broker, the real
// telemetry service and a Go program that uses internal/natsx.

import assert from 'node:assert/strict';
import path from 'node:path';
import { after, afterEach, before, describe, test } from 'node:test';
import { Browser, buildImages } from '../../../test/browser/harness.ts';

const root = path.resolve(import.meta.dirname, '../../..');
const quiet = { OTEL_SDK_DISABLED: 'true' };

describe('antifraud image', () => {
  let b: Browser;
  let pods: string[] = [];

  before(async () => {
    await buildImages(['control', 'broker', 'telemetry']);
    const { build } = (await import(path.join(root, 'scripts/build.mjs'))) as { build(o: object): Promise<unknown> };
    await build({
      out: path.join(root, 'build/test-dist'),
      go: { peer: './services/antifraud/tests/peer' },
      js: { antifraud: path.join(root, 'images/antifraud') },
      keep: true,
      notices: false,
    });
    b = await Browser.open();
    await b.start();
    await b.create({ name: 'nats', image: 'broker', memoryMiB: 128, volume: { name: 'nats', path: '/data' } });
    await b.create({ name: 'telemetry', image: 'telemetry', memoryMiB: 128, env: { TELEMETRY_TRACES_PER_SECOND: '100000' } });
    for (const name of ['nats', 'telemetry']) {
      await b.ready(`${name}.pod`, '/readyz');
      await b.endpoints(name, [name]);
    }
  });
  after(() => b?.close());
  afterEach(async () => {
    for (const p of pods) await b.kill(p);
    pods = [];
  });

  async function antifraud(name: string): Promise<void> {
    await b.create({ name, image: 'antifraud', memoryMiB: 64 });
    pods.push(name);
  }

  const said = (pod: string): Promise<string> =>
    b.page.evaluate((p) => events.filter((e) => e.pod === p && e.type === 'log').map((e) => e.line).join('\n').slice(-3000), pod);

  /** Asks telemetry until the answer is good. */
  async function telemetry<T>(target: string, good: (answer: T) => boolean): Promise<T> {
    for (const end = Date.now() + 15_000; ; ) {
      const answer = JSON.parse((await b.fetch('telemetry', target)).text) as T;
      if (good(answer)) return answer;
      if (Date.now() > end) assert.fail(`${target}: ${JSON.stringify(answer).slice(0, 1000)}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  }

  test('scores payments and buries broken messages', async () => {
    await antifraud('antifraud-1');
    // The peer declares the streams, which antifraud waits for.
    const { code, log } = await b.run({ name: 'peer', image: 'peer', args: ['flow', '100'], env: quiet });
    assert.equal(code, 0, `${log}\n${await said('antifraud-1')}`);
    console.log(log);

    // Spans leave in batches: a trace may be there before its last span.
    await telemetry<{ traces: { span_count: number }[] }>(
      '/api/traces?service=antifraud&limit=200',
      (a) => a.traces.length === 109 && a.traces.filter((t) => t.span_count === 3).length === 108,
    );
    const metric = 'sum(messaging_client_consumed_messages_total{messaging_consumer_group_name="antifraud"}) by (outcome)';
    const outcomes = await telemetry<{ data: { result: { metric: { outcome: string }; value: [number, string] }[] } }>(
      `/api/v1/query?query=${encodeURIComponent(metric)}`,
      (a) => a.data.result.reduce((n, r) => n + Number(r.value[1]), 0) >= 109,
    );
    assert.deepEqual(Object.fromEntries(outcomes.data.result.map((r) => [r.metric.outcome, r.value[1]])), { ack: '108', dead: '1' });
  });

  test('pods killed under load lose nothing and score each payment once', async () => {
    const decided = async (pod: string): Promise<number> => {
      const { decisions } = JSON.parse((await b.fetch(`${pod}.pod`, '/metrics.json')).text) as { decisions: Record<string, number> };
      return Object.values(decisions).reduce((n, d) => n + d, 0);
    };
    const replicas = ['antifraud-2', 'antifraud-3', 'antifraud-4'];
    for (const name of replicas) await antifraud(name);
    for (const name of replicas) await b.ready(`${name}.pod`, '/readyz');
    // The peer checks that each payment has one score, with the right id and trace.
    const flow = b.run({ name: 'peer', image: 'peer', args: ['flow', '600'], env: quiet });
    for (const victim of ['antifraud-2', 'antifraud-3']) {
      for (const end = Date.now() + 20_000; (await decided(victim)) < 20; ) assert.ok(Date.now() < end, `${victim} got no payments`);
      await b.kill(victim);
    }
    const { code, log } = await flow;
    assert.equal(code, 0, `${log}\n${await said('antifraud-4')}`);
  });

  test('a new pod has the model and the history of the one before', async () => {
    await antifraud('antifraud-5');
    await b.ready('antifraud-5.pod', '/readyz');
    const { source } = JSON.parse((await b.fetch('antifraud-5.pod', '/v1/model')).text) as { source: string };
    const put = await b.fetch('antifraud-5.pod', '/v1/model', { method: 'PUT', body: source.replace('logistic-1', 'edited') });
    assert.equal(put.status, 200, put.text);
    const broken = await b.fetch('antifraud-5.pod', '/v1/model', { method: 'PUT', body: 'def score(payment, velocity):\n    return payment.nothing, []\n' });
    assert.equal(broken.status, 422);
    assert.match(broken.text, /line 2: AttributeError/);

    // The same customer pays the same amount six times. Only the history makes the last one suspicious.
    const first = await b.run({ name: 'peer', image: 'peer', args: ['repeat', '5', 'approve'], env: quiet });
    assert.equal(first.code, 0, first.log);
    await b.page.evaluate(() => cluster.kill('antifraud-5'));
    await antifraud('antifraud-6');
    const second = await b.run({ name: 'peer', image: 'peer', args: ['repeat', '1', 'decline'], env: quiet });
    assert.equal(second.code, 0, `${second.log}\n${await said('antifraud-6')}`);
    assert.match(second.log, /^decline .*repeated_payment.* by edited@/m);
  });

  test('a host that does not know .mjs files is named as the cause', async () => {
    const wrong = '**/pyodide.asm.mjs*';
    await b.page.context().route(wrong, async (route) => {
      const response = await route.fetch();
      await route.fulfill({ response, headers: { ...response.headers(), 'content-type': 'application/octet-stream' } });
    });
    const { code, log } = await b.run({ name: 'antifraud-7', image: 'antifraud', memoryMiB: 64 });
    await b.page.context().unroute(wrong);
    assert.equal(code, 1);
    assert.match(log, /served as application\/octet-stream: the host must serve \.mjs files as text\/javascript/);
  });
});
