// What a device accepts from the cluster that invited it. The other end here is
// written by hand, because a correct one would never say most of this.

import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { Kubelet, MAX_PODS } from '../src/kubelet.ts';
import { Mux } from '../src/mux.ts';
import type { PodSpec } from '../src/types.ts';

const ended = new Set<FakeWorker>();
let workers: FakeWorker[] = [];

/** Only what the kubelet uses of a worker. It never answers. */
class FakeWorker {
  constructor() {
    workers.push(this);
  }
  postMessage(): void {}
  terminate(): void {
    ended.add(this);
  }
}

// BUILD is written into the bundles by scripts/build.mjs. The rest is the page.
Object.assign(globalThis, { BUILD: 'b1', document: { baseURI: 'http://host/' }, Worker: FakeWorker });

const SPEC: PodSpec = { name: 'web', image: 'web', args: [], env: {}, memoryMiB: 64, labels: {} };
const pause = (ms = 20): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
const alive = () => workers.filter((w) => !ended.has(w)).length;

/** A device with room for two pods, and the cluster that it joined. */
async function joined(t: TestContext) {
  workers = [];
  t.mock.method(globalThis, 'fetch', async () => Response.json({ web: { kind: 'js', entry: 'web.js', sha256: 'sha', assets: {} } }));
  const { port1, port2 } = new MessageChannel();
  const said: Record<string, unknown>[] = [];
  const over: string[] = [];
  const cluster = new Mux({ side: 'kernel', send: (f) => port1.postMessage(f, [f.buffer]), control: (m) => said.push(m) });
  port1.onmessage = ({ data }) => cluster.receive(data);
  const starting = Kubelet.start({ baseUrl: '/cluster/', channel: port2, memoryMiB: 128, images: ['web'] });
  await pause();
  cluster.tell({ t: 'welcome' });
  const kubelet = await starting;
  kubelet.addEventListener('end', (e) => over.push((e as CustomEvent<string>).detail));
  t.after(() => {
    kubelet.unplug();
    cluster.close();
    port1.close();
  });
  const boot = (pod: string, memoryMiB = SPEC.memoryMiB) => cluster.tell({ t: 'boot', pod, spec: { ...SPEC, memoryMiB }, image: 'sha' });
  return { kubelet, cluster, said, over, boot };
}

test('the pods of a device fit in the memory that it lends, and end with it', async (t) => {
  const { kubelet, said, over, boot } = await joined(t);
  for (const pod of ['web#1', 'web#2', 'web#3']) boot(pod);
  await pause();
  assert.deepEqual(
    said.filter((m) => m.t === 'created').sort((a, b) => String(a.pod).localeCompare(String(b.pod))),
    [
      { t: 'created', pod: 'web#1' },
      { t: 'created', pod: 'web#2' },
      { t: 'created', pod: 'web#3', error: 'this device has 0 of 128 MiB left' },
    ],
  );
  assert.equal(alive(), 2);
  assert.deepEqual(over, []);
  kubelet.stop();
  assert.equal(alive(), 0);
});

test('small pods do not get around the limit: one too many is refused until another ends', async (t) => {
  const { cluster, said, over, boot } = await joined(t);
  for (let i = 1; i <= MAX_PODS; i++) boot(`web#${i}`, 1);
  await pause();
  assert.equal(alive(), MAX_PODS);
  boot('web#late', 1);
  await pause();
  assert.deepEqual(said.at(-1), { t: 'created', pod: 'web#late', error: `this device already has ${MAX_PODS} pods, which is the most it runs` });
  assert.equal(workers.length, MAX_PODS);
  cluster.tell({ t: 'kill', pod: 'web#1' });
  boot('web#next', 1);
  await pause();
  assert.deepEqual(said.at(-1), { t: 'created', pod: 'web#next' });
  assert.equal(alive(), MAX_PODS);
  assert.deepEqual(over, []);
});

test('a second boot of a pod ends the visit, and no worker stays behind', async (t) => {
  for (const wait of [0, 20]) {
    const { kubelet, over, boot } = await joined(t);
    boot('web#1');
    // With and without a worker for the first one.
    if (wait) await pause(wait);
    for (let i = 0; i < 5; i++) boot('web#1');
    await pause();
    assert.deepEqual(over, ['the cluster sent a second boot of the pod "web#1"']);
    assert.ok(workers.length <= 1, `${workers.length} workers`);
    assert.equal(alive(), 0);
    assert.deepEqual(kubelet.pods, []);
  }
});

test('a pod that ended can be followed by another', async (t) => {
  const { cluster, kubelet, over, boot } = await joined(t);
  boot('web#1');
  await pause();
  cluster.tell({ t: 'kill', pod: 'web#1' });
  boot('web#2');
  await pause();
  assert.deepEqual(kubelet.pods, ['web']);
  assert.equal(workers.length, 2);
  assert.equal(alive(), 1);
  assert.deepEqual(over, []);
});
