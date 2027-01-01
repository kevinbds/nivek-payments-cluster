// What the kernel accepts from another device. The other end here is written by
// hand, because a correct one would never say most of this.

import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { Mux } from '../src/mux.ts';
import { PROTOCOL, RemoteNode } from '../src/node.ts';
import type { PodToKernel } from '../src/protocol.ts';
import { parseSpec } from '../src/spec.ts';
import type { PodSpec } from '../src/types.ts';

// scripts/build.mjs writes it into the bundles.
Object.assign(globalThis, { BUILD: 'b1' });

const HELLO = { t: 'hello', protocol: PROTOCOL, build: 'b1', memoryMiB: 128 };
const SPEC: PodSpec = { name: 'web', image: 'web', args: [], env: {}, memoryMiB: 64, labels: {}, node: 'phone' };
const pause = (ms = 20): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

function join(t: TestContext) {
  const { port1, port2 } = new MessageChannel();
  const said: Record<string, unknown>[] = [];
  const lost: string[] = [];
  const heard: PodToKernel[] = [];
  let alive = 0;
  const device = new Mux({ side: 'node', send: (f) => port2.postMessage(f, [f.buffer]), control: (m) => said.push(m) });
  port2.onmessage = ({ data }) => device.receive(data);
  const node = new RemoteNode(port1, { alive: () => alive++, lost: (reason) => lost.push(reason) });
  t.after(() => {
    node.close('the test is over');
    device.close();
    port2.close();
  });
  const start = () => node.start('web#1', SPEC, 'sha', (m) => heard.push(m));
  return { node, device, port: port2, said, lost, heard, start, alive: () => alive };
}

/** A node with one pod that runs. */
async function running(t: TestContext) {
  const d = join(t);
  d.device.tell(HELLO);
  assert.equal(await d.node.ready, 128);
  const started = d.start();
  await pause();
  d.device.tell({ t: 'created', pod: 'web#1' });
  const process = await started;
  d.device.tell({ t: 'started', pod: 'web#1' });
  await pause();
  assert.deepEqual(d.heard, [{ t: 'started' }]);
  return { ...d, process };
}

test('a pod starts on the device, talks and ends', async (t) => {
  const { said, heard, device, lost, process, alive } = await running(t);
  assert.deepEqual(said.at(-1), { t: 'boot', pod: 'web#1', spec: { ...SPEC }, image: 'sha' });
  device.tell({ t: 'log', pod: 'web#1', ...{ stream: 'other', line: 'hello' } });
  device.tell({ t: 'usage', pod: 'web#1', ...{ bytes: 5 } });
  process.post({ t: 'stop' }, []);
  await pause();
  assert.deepEqual(said.at(-1), { t: 'stop', pod: 'web#1' });
  device.tell({ t: 'exited', pod: 'web#1', ...{ code: 3, oom: 'yes' } });
  await pause();
  assert.deepEqual(heard.slice(1), [{ t: 'log', stream: 'stdout', line: 'hello' }, { t: 'usage', bytes: 5 }, { t: 'exited', code: 3, oom: false }]);
  process.end();
  device.tell({ t: 'log', pod: 'web#1', ...{ stream: 'stdout', line: 'too late' } });
  await pause();
  assert.equal(heard.length, 4);
  assert.deepEqual(lost, []);
  assert.equal(alive(), 1, 'many messages in a moment are one sign of life');
});

test('a device of another build, or of none, does not join', async (t) => {
  for (const [hello, why] of [
    [{ ...HELLO, build: 'b2' }, /another build/],
    [{ ...HELLO, protocol: 99 }, /another build/],
    [{ ...HELLO, memoryMiB: 1e9 }, /amount of memory/],
    [{ ...HELLO, memoryMiB: '64' }, /amount of memory/],
    [{ t: 'alive' }, /before its introduction/],
  ] as const) {
    const { node, device, lost } = join(t);
    device.tell(hello);
    await assert.rejects(node.ready, why);
    assert.equal(lost.length, 1);
  }
});

test('a message that makes no sense ends the channel', async (t) => {
  for (const wrong of [
    { t: 'endpoints', pod: 'web#1', service: 'postgres', pods: '["web"]' },
    { t: 'create', pod: 'web#1', spec: '{}' },
    { t: 'created', pod: 'web#1' },
    { t: 'usage', pod: 'web#1', bytes: -1 },
    { t: 'usage', pod: 'web#1', bytes: 'many' },
    { t: 'exited', pod: 'web#1', code: 1e9 },
    { t: 'log', pod: 'web#1', line: 7 },
    { t: 'closed', pod: 'web#1' },
    { t: 'dial', pod: 'web#1', id: 'web#1/1', service: 'nats', port: 4222 },
    { t: 'log' },
  ]) {
    const { device, lost, heard } = await running(t);
    device.tell(wrong);
    await pause();
    assert.equal(lost.length, 1, `${JSON.stringify(wrong)} was accepted`);
    assert.equal(heard.length, 1);
  }
});

test('a connection must have a service, a port and the next name of its own pod', async (t) => {
  const dial = (m: object) => ({ t: 'dial', pod: 'web#1', id: 'web#1/1', service: 'nats', port: 4222, ...m });
  for (const [m, ok] of [
    [dial({}), true],
    [dial({ service: 'web.pod' }), true],
    [dial({ id: 'postgres#2/1' }), false],
    [dial({ id: 'web#1/7' }), false],
    [dial({ port: 70_000 }), false],
    [dial({ service: '../x' }), false],
    [dial({ service: 'x'.repeat(64) }), false],
  ] as const) {
    const { device, lost, heard } = await running(t);
    const { port1, port2 } = new MessageChannel();
    device.tell(m, port2);
    await pause();
    assert.equal(lost.length, ok ? 0 : 1, JSON.stringify(m));
    const last = heard.at(-1);
    if (ok) assert.ok(last?.t === 'dial' && last.via instanceof MessagePort);
    if (last?.t === 'dial') last.via.close();
    port1.close();
  }
});

test('a pod that cannot start says why, and one that is given up says so', async (t) => {
  const { node, device, start } = join(t);
  device.tell(HELLO);
  await node.ready;
  const refused = assert.rejects(start(), /no memory here/);
  device.tell({ t: 'created', pod: 'web#1', ...{ error: 'no memory here' } });
  // The kernel may have forgotten the pod by the time that the second one arrives.
  device.tell({ t: 'created', pod: 'web#1', ...{ error: 'no memory here' } });
  await refused;
  const gone = start();
  node.end('web#1');
  await assert.rejects(gone, /ended while it was starting/);
  const late = start();
  node.close('it was removed');
  await assert.rejects(late, /the node is gone/);
  await assert.rejects(start(), /the node is gone/);
});

test('what a manifest asks for is checked on both devices', () => {
  const ok = { name: 'web-1', image: 'web', memoryMiB: 64, args: null, env: null, labels: null };
  assert.deepEqual(parseSpec({ ...ok, node: '', egress: [] }), { name: 'web-1', image: 'web', memoryMiB: 64, args: [], env: {}, labels: {}, egress: [] });
  for (const [change, why] of [
    [{ name: 'page' }, /reserved/],
    [{ name: 'a/b' }, /invalid pod name/],
    [{ memoryMiB: 1.5 }, /invalid memoryMiB/],
    [{ memoryMiB: 5000 }, /invalid memoryMiB/],
    [{ env: { A: 1 } }, /invalid env/],
    [{ args: 'x' }, /invalid args/],
    [{ node: 'Phone' }, /invalid node/],
    [{ node: 'phone', volume: { name: 'data', path: '/data' } }, /its disk is here/],
    [{ egress: ['nats'] }, /invalid egress/],
  ] as const) {
    assert.throws(() => parseSpec({ ...ok, ...change }), why);
  }
  assert.throws(() => parseSpec('web'), /without a spec/);
});
