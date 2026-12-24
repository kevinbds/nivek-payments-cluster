// The runtime under the real control plane, from the call a page makes.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import { Browser, buildImages } from './harness.ts';

const MANIFESTS = `
apiVersion: v1
kind: Service
metadata: {name: web}
spec:
  selector: {app: web}
  ports: [{port: 8080}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: web}
spec:
  replicas: 2
  selector: {matchLabels: {app: web}}
  template:
    metadata: {labels: {app: web}}
    spec:
      containers:
        - name: web
          image: network
          args: [serve]
          resources: {limits: {memory: 48Mi}}
          readinessProbe: {httpGet: {path: /name, port: 8080}, periodSeconds: 1}
`;

describe('cluster', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['payments-cluster', 'network']);
    b = await Browser.open();
  });
  after(() => b?.close());

  /** Waits until the service is answered by this many pods and returns their names. */
  const serving = (count: number) =>
    b.page.evaluate(
      async (count) => {
        let names = new Set<string>();
        for (const deadline = Date.now() + 30_000; Date.now() < deadline; ) {
          const asked = Array.from({ length: 6 }, () => cluster.fetch('web', '/name').then((r) => r.text(), () => ''));
          names = new Set((await Promise.all(asked)).filter(Boolean));
          if (names.size === count) return [...names].sort();
          await new Promise((resolve) => setTimeout(resolve, 50));
        }
        throw new Error(`the service is answered by ${[...names]}, not by ${count} pods`);
      },
      count,
    );

  test('manifests become pods that answer', async () => {
    await b.start({ controlPlane: {}, manifests: MANIFESTS });
    await serving(2);
  });

  test('a killed pod starts again while the other one answers', async () => {
    const pods = await serving(2);
    const victim = pods[0]!;
    await b.kill(victim);
    assert.deepEqual(await serving(1), [pods[1]]);
    await b.page.evaluate((p) => until(() => events.filter((e) => e.pod === p && e.type === 'started').length === 2), victim);
    assert.deepEqual(await serving(2), pods);
  });

  test('the pods outlive the control plane, and it remembers what they are for', async () => {
    const pods = await serving(2);
    await b.kill('control-plane');
    assert.deepEqual(await serving(2), pods);
    await b.ready('control-plane', '/readyz');
    const scaled = await b.fetch('control-plane', '/api/deployments/web/scale', { method: 'PUT', body: '{"replicas":3}' });
    assert.equal(scaled.status, 200, scaled.text);
    const now = await serving(3);
    assert.ok(pods.every((p) => now.includes(p)), `${pods} are still among ${now}`);
  });

  test('a reload without manifests starts what was running', async () => {
    await b.page.reload();
    await b.start({ controlPlane: {}, manifests: '' });
    await serving(3);
  });

  test('stopping ends every pod in order, and the next start finds the state', async () => {
    const pods = await serving(3);
    const again = await b.page.evaluate(async () => {
      await Promise.all([cluster.stop(), cluster.stop()]);
      return Promise.all([cluster.stop(), cluster.fetch('web', '/'), cluster.kill('web')].map((p) => p.then(() => 'done', (err: Error) => err.message)));
    });
    assert.deepEqual(again, ['done', 'the cluster was asked to stop', 'the cluster was asked to stop'], 'nobody waits for a kernel that is gone');
    const ends = await b.page.evaluate(() => events.filter((e) => e.type === 'exited').map((e) => ({ pod: e.pod, code: e.code })));
    assert.deepEqual(ends[0], { pod: 'control-plane', code: 0 }, 'first the one that would start the others again');
    assert.deepEqual(ends.slice(1).sort((x, y) => (x.pod < y.pod ? -1 : 1)), pods.map((pod) => ({ pod, code: 0 })));
    await b.start({ controlPlane: {}, manifests: '' });
    assert.deepEqual(await serving(3), pods);
  });

  test('a manifest that is not valid makes start fail with the reason', async () => {
    await b.page.reload();
    await assert.rejects(b.start({ controlPlane: {}, manifests: MANIFESTS.replace('replicas: 2', 'replicas: two') }), /manifests refused: .*replicas/s);
  });
});
