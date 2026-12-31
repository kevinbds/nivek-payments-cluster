import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { submit } from '../../images/antifraud/scoring.ts';
import type { ClusterOptions, RiskResult, ScoreEvent } from '../src/client.ts';
import { listenForScores } from '../src/scoring.ts';

const valid: RiskResult = { score: 0.032, reasons: ['new_device'], decision: 'approve' };

function connect(t: TestContext, score: ClusterOptions['score']) {
  const { port1, port2 } = new MessageChannel();
  const events: ScoreEvent[] = [];
  const controller = new AbortController();
  t.after(() => {
    controller.abort();
    port1.close();
    port2.close();
  });
  listenForScores(port1, { score, onscore: (e) => events.push(e) }, controller.signal);
  return {
    events,
    controller,
    request: () => submit(port2)('payment', 'device', '[0,1,0,1,0,0,0,0,0]'),
  };
}

test('redeliveries can finish out of order without accepting the wrong answer', async (t) => {
  const first = Promise.withResolvers<RiskResult>();
  const ids: string[] = [];
  const { request, events } = connect(t, ({ attemptId }) => {
    ids.push(attemptId);
    return ids.length === 1 ? first.promise : valid;
  });
  const pending = request();
  const second = await request();
  assert.ok(second);
  assert.equal(ids.length, 2);
  assert.notEqual(ids[0], ids[1]);
  assert.deepEqual(JSON.parse(second.text), valid);
  assert.equal(events.length, 0);
  second.checked(true);
  await t.waitFor(() => assert.equal(events.length, 1));
  first.resolve({ ...valid, reasons: [] });
  const previous = await pending;
  assert.ok(previous);
  previous.checked(false);
  await t.waitFor(() => assert.equal(events.length, 2));
  assert.deepEqual(events.map((e) => [e.attemptId, e.outcome]), [[ids[1], 'accepted'], [ids[0], 'invalid']]);
});

test('malformed answers never reach the image', async (t) => {
  const answers = [{ ...valid, score: NaN }, { ...valid, reasons: ['x'.repeat(61)] }, { ...valid, score: -1 }];
  const { request, events } = connect(t, () => answers.pop()!);
  for (let i = 0; i < 3; i++) assert.equal(await request(), undefined);
  assert.deepEqual(events.map((e) => e.outcome), ['invalid', 'invalid', 'invalid']);
});

test('stopping aborts an outstanding request and the answer cannot win later', async (t) => {
  const ready = Promise.withResolvers<AbortSignal>();
  const pending = Promise.withResolvers<RiskResult>();
  const { request, controller, events } = connect(t, (_task, signal) => {
    ready.resolve(signal);
    return pending.promise;
  });
  const waiting = request();
  const signal = await ready.promise;
  controller.abort();
  assert.equal(signal.aborted, true);
  assert.equal(await waiting, undefined);
  pending.resolve(valid);
  await t.waitFor(() => assert.equal(events.length, 2));
  assert.deepEqual(events.map((e) => e.outcome), ['local', 'late']);
});

test('a request queued while the page was suspended never calls the scorer', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  let calls = 0;
  const { request, events } = connect(t, () => {
    calls++;
    return valid;
  });
  const pending = request();
  // The port delivers the request to the page only after this turn.
  now = 3500;
  assert.equal(await pending, undefined);
  assert.equal(calls, 0);
  assert.deepEqual(events.map((e) => e.outcome), ['timeout']);
});

test('queue time reduces the remaining deadline even if the timer has not fired', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const { request, events } = connect(t, () => {
    now = 3500;
    return valid;
  });
  const pending = request();
  now = 3000;
  assert.equal(await pending, undefined);
  assert.deepEqual(events.map((e) => e.outcome), ['timeout', 'late']);
});

test('the pod checks its own deadline when a queued answer beats the timer', async (t) => {
  let now = 0;
  t.mock.method(performance, 'now', () => now);
  const { port1, port2 } = new MessageChannel();
  t.after(() => {
    port1.close();
    port2.close();
  });
  port1.onmessage = ({ ports }: MessageEvent) => {
    now = 7000;
    ports[0]!.postMessage(JSON.stringify(valid));
    ports[0]!.close();
  };
  assert.equal(await submit(port2)('payment', 'device', '[0,1,0,1,0,0,0,0,0]'), undefined);
});
