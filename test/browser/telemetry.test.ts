// The telemetry image in a real browser, with the real control plane as the
// service that sends: OTLP and queries go over the pod network.

import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

const manifest = (name: string) => readFile(path.resolve(import.meta.dirname, '../../deploy/base', name), 'utf8');

type Summary = { trace_id: string; name: string };

describe('telemetry', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['payments-cluster', 'telemetry', 'broker']);
    b = await Browser.open();
    await b.start({ controlPlane: {}, manifests: [await manifest('telemetry.yaml'), await manifest('nats.yaml')].join('\n---\n') });
    await b.ready('telemetry', '/readyz');
  });
  after(() => b?.close());

  /** Asks until the answer has what the test needs. Spans take a moment to travel and to be judged. */
  async function ask<T>(target: string, enough: (answer: T) => boolean): Promise<T> {
    let last = '';
    for (const deadline = Date.now() + 45_000; Date.now() < deadline; ) {
      const res = await b.fetch('telemetry', target).catch((err: unknown) => ({ status: 0, text: String(err) }));
      last = res.text;
      if (res.status === 200) {
        const answer = JSON.parse(res.text) as T;
        if (enough(answer)) return answer;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
    throw new Error(`${target} never had the answer, the last one was ${last.slice(0, 1000)}`);
  }

  const value = async (expr: string) => {
    type Answer = { data: { result: { value: [number, string] }[] } };
    const a = await ask<Answer>(`/api/v1/query?query=${encodeURIComponent(expr)}`, (r) => r.data.result.length > 0);
    return Number(a.data.result[0]!.value[1]);
  };

  test('a call to a service becomes a trace, metrics and an edge of the map', async () => {
    assert.equal((await b.fetch('control-plane', '/api/deployments/telemetry')).status, 200);
    const { traces } = await ask<{ traces: Summary[] }>('/api/traces?service=control-plane', (r) =>
      r.traces.some((t) => t.name === 'GET /api/deployments/{name}'),
    );
    const { trace_id } = traces.find((t) => t.name === 'GET /api/deployments/{name}')!;
    type Trace = { spans: { service: string; kind: string; attributes: Record<string, unknown> }[] };
    const trace = await ask<Trace>(`/api/traces/${trace_id}`, () => true);
    assert.equal(trace.spans[0]!.kind, 'server');
    assert.equal(trace.spans[0]!.attributes['http.response.status_code'], 200);

    assert.ok((await value('sum(rate(http_server_request_duration_seconds_count{job="control-plane"}[1m]))')) > 0);
    assert.ok((await value('sum(go_memory_used_bytes{job="control-plane"})')) > 1e6);
    type Graph = { edges: { caller: string; callee: string }[] };
    await ask<Graph>('/api/graph', (g) => g.edges.some((e) => e.caller === 'user' && e.callee === 'control-plane'));
  });

  test('the state of the queue becomes metrics', async () => {
    await ask<{ data: { result: unknown[] } }>(`/api/v1/query?query=${encodeURIComponent('up{job="nats"} == 1')}`, (r) => r.data.result.length === 1);
  });

  test('the stream shows a span while the call is still warm', async () => {
    const line = await b.page.evaluate(async () => {
      const res = await cluster.fetch('telemetry', '/api/stream?service=control-plane');
      const reader = res.body!.pipeThrough(new TextDecoderStream()).getReader();
      await cluster.fetch('control-plane', '/api/pods');
      let text = '';
      while (!/"name":"GET \/api\/pods".*\n/.test(text)) {
        const { value, done } = await reader.read();
        if (done) throw new Error('the stream ended: ' + text);
        text += value;
      }
      await reader.cancel();
      return text.split('\n').find((l) => l.includes('GET /api/pods'))!;
    });
    assert.equal(JSON.parse(line).span.service, 'control-plane');
  });

  test('spans wait for a telemetry pod that restarts', async (t) => {
    await b.page.evaluate(async () => {
      await cluster.kill(events.findLast((e) => e.type === 'started' && e.pod.startsWith('telemetry'))!.pod);
      await cluster.fetch('control-plane', '/api/deployments'); // nobody is there to hear about it
    });
    const killed = Date.now();
    await ask<{ traces: Summary[] }>('/api/traces?service=control-plane', (r) => r.traces.some((s) => s.name === 'GET /api/deployments'));
    t.diagnostic(`the span of the outage was there after ${Date.now() - killed} ms`);
    const said = await b.page.evaluate(() => {
      const lines = events.flatMap((e) => (e.pod === 'control-plane' && e.line ? [e.line] : []));
      return { gone: lines.filter((l) => l.includes('cannot send telemetry')).length, back: lines.filter((l) => l.includes('sending telemetry again')).length };
    });
    // Once while the cluster started, and maybe once now.
    assert.ok(said.gone > 0 && said.gone <= 2 && said.back <= said.gone, JSON.stringify(said));
  });
});
