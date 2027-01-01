import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtemp, mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import { build } from './build.mjs';
import { withSync } from './overlay.mjs';
import { check, finish, goSources, join, pageTypes, PART } from './release.mjs';

const root = path.resolve(import.meta.dirname, '..');
const RUNTIME = ['client.js', 'member.js', 'kernel.js', 'pod.js', 'multiverse.js', 'multiverse-worker.js', 'wasm_exec.js'];

describe('the overlay of Go', () => {
  test('says which line moved when a version of Go changes what it replaces', async () => {
    const { stdout } = spawnSync('go', ['env', 'GOROOT', 'GOVERSION'], { cwd: root, encoding: 'utf8' });
    const [goroot, version] = stdout.trim().split('\n');
    const source = await readFile(path.join(goroot, 'src/syscall/fs_js.go'), 'utf8');
    assert.match(withSync(source, version), /f\.sync/);
    assert.throws(() => withSync(source.replace('seeked  bool', 'seeked bool'), 'go1.99'), /fs_js\.go of go1\.99 is not the one.*\n\tseeked  bool/);
  });
});

describe('generated assets of an image', () => {
  let dir;
  let image;
  let outside;
  const name = `build-test-${process.pid}`;
  const declare = (inputs) => writeFile(path.join(image, 'image.json'), JSON.stringify({ inputs }));
  const asset = async () => {
    await build({ out: path.join(dir, 'dist'), go: {}, js: { [name]: image } });
    return readFile(path.join(dir, 'dist/images', name, 'packed.txt'), 'utf8');
  };

  before(async () => {
    await mkdir(path.join(root, 'build'), { recursive: true });
    dir = await mkdtemp(path.join(root, 'build/test-'));
    image = path.join(dir, 'image');
    outside = path.join(dir, 'service');
    await mkdir(image);
    await mkdir(outside);
    await writeFile(path.join(image, 'index.ts'), 'export const run = async () => {};');
    await writeFile(path.join(outside, 'code.py'), 'one');
    await writeFile(
      path.join(image, 'build.ts'),
      `import { readFileSync, writeFileSync } from 'node:fs';
       const code = readFileSync(${JSON.stringify(path.join(outside, 'code.py'))}, 'utf8');
       writeFileSync(process.argv[2] + '/packed.txt', code + ' ' + Math.random());`,
    );
    await declare([path.relative(root, outside)]);
  });
  after(async () => {
    await rm(dir, { recursive: true, force: true });
    for (const f of [name, `${name}.sha256`]) await rm(path.join(root, 'build/images', f), { recursive: true, force: true });
  });

  test('are kept while nothing changes, and made again after a change outside the folder', async () => {
    const first = await asset();
    assert.match(first, /^one /);
    assert.equal(await asset(), first, 'the same inputs do not run build.ts again');
    await writeFile(path.join(outside, 'code.py'), 'two');
    assert.match(await asset(), /^two /);
  });

  test('cannot come from a file that is not declared', async () => {
    await declare([]);
    await assert.rejects(asset(), /service\/code\.py is not among its inputs: declare it in "inputs" of image\.json/);
  });
});

describe('a release', () => {
  const pod = (image, annotation = '') => `kind: Deployment\nspec:\n  template:\n${annotation}    spec:\n      containers:\n        - image: ${image}\n`;

  test('has every image that the manifests use', () => {
    const files = [pod('ghcr.io/x/api:1.2@sha256:00'), 'kind: Service\n---\n' + pod('postgres:18', '    # cluster.browser/image: db\n')];
    assert.equal(join(files, ['api', 'db']).split(/^---$/m).length, 3);
    assert.throws(() => join(files, ['api', 'postgres']), /the image db, which is not in the build/);
    assert.throws(() => join(files, ['db']), /the image api, which is not in the build/);
  });

  test('has the code that the compiler read, and only ours', async () => {
    const files = (await goSources('./cmd/payments-cluster')).map((f) => path.relative(root, f));
    for (const f of ['cmd/payments-cluster/main.go', 'internal/platform/net_js.go', 'db/migrations/0001_payments.sql']) assert.ok(files.includes(f), f);
    assert.deepEqual(files.filter((f) => /^\.\.|_test\.go$|_linux\.go$|stop_native/.test(f)), []);
    const tested = (await goSources('./cmd/multiverse', true)).map((f) => path.relative(root, f));
    for (const f of ['cmd/multiverse/page_js_test.go', 'internal/multiverse/world.go', 'internal/ledger/atomic.go']) assert.ok(tested.includes(f), f);
    assert.deepEqual(tested.filter((f) => /^\.\./.test(f)), []);
  });

  test('replaces the one before it and leaves the page of the user alone', async () => {
    const dir = await mkdtemp(path.join(tmpdir(), 'release-'));
    try {
      const out = path.join(dir, 'dist');
      await mkdir(path.join(dir, 'manifests'));
      for (const f of [...RUNTIME, 'images/index.json', 'source/old.go', 'index.html']) {
        await mkdir(path.dirname(path.join(out, f)), { recursive: true });
        await writeFile(path.join(out, f), f);
      }
      await finish(out, [], { runtime: { components: [], sources: ['runtime/src/client.ts'] } }, path.join(dir, 'manifests'));
      assert.equal(await readFile(path.join(out, 'index.html'), 'utf8'), 'index.html');
      assert.deepEqual((await readdir(path.join(out, 'source'))).sort(), ['index.json', 'runtime']);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  test('has the types of what a page imports in one file each', async () => {
    const dir = await mkdtemp(path.join(tmpdir(), 'types-'));
    try {
      for (const [file, text] of Object.entries(await pageTypes())) await writeFile(path.join(dir, file), text);
      await writeFile(
        path.join(dir, 'page.ts'),
        `import { Cluster, type ClusterEvent, type ClusterOptions, Kubelet, type PodEvent, type PodSpec } from './client.js';
         import { Multiverse, type Protections } from './multiverse.js';
         import { type Link, Member, type MemberOptions, type Reply, type RequestInfo } from './member.js';
         const onpod = (e: PodEvent): number => e.at;
         const options: ClusterOptions = { baseUrl: '/', manifests: '', onpod, signal: new AbortController().signal };
         const cluster: Cluster = await Cluster.start(options);
         cluster.addEventListener('pod', (e) => e.detail.reason satisfies string | undefined);
         cluster.removeEventListener('pod', (e: ClusterEvent) => onpod(e.detail));
         cluster.addEventListener('error', (e) => e.message.trim());
         const { port1, port2 } = new MessageChannel();
         await cluster.join('phone', port1);
         cluster.addEventListener('node', (e) => e.detail.reason satisfies string | undefined);
         const kubelet = await Kubelet.start({ baseUrl: '/', channel: port2, memoryMiB: 64, images: ['antifraud'], onpod });
         kubelet.unplug();
         export const spec: PodSpec['memoryMiB'] = 64;
         const member: Member = await Member.start({ baseUrl: '/', name: 'a', members: ['a', 'b', 'c'], volume: 'a', onpod, signal: new AbortController().signal } satisfies MemberOptions);
         const link: Link = member.link('b', (bytes) => link.receive(bytes));
         const reply: Reply = await member.request('x', 'y', { headers: {} } satisfies RequestInfo);
         reply.headers['nats-sequence'] satisfies string | undefined;
         // @ts-expect-error: a page that gets any would not notice.
         cluster.kill(64);
         // @ts-expect-error
         member.link(64);
         const protections: Protections = { strategy: 'atomic', dedup: false, idempotency: true, outbox: true };
         const multiverse = await Multiverse.open({ baseUrl: '/', workers: 1 });
         const { failures } = await multiverse.play(protections, { count: 10, onprogress: (c) => c.from.toFixed() });
         export const pod: string | undefined = (await multiverse.shrink(protections, failures[0]!.seed)).after.trace?.[0]?.pod;
         // @ts-expect-error
         multiverse.play('atomic', { count: 10 });`,
      );
      const tsc = path.join(root, 'node_modules/typescript/bin/tsc');
      const flags = '--noEmit --strict --target es2022 --module esnext --moduleResolution bundler --lib es2022,dom,dom.iterable'.split(' ');
      const { status, stdout } = spawnSync(process.execPath, [tsc, ...flags, path.join(dir, 'page.ts')], { cwd: dir, encoding: 'utf8' });
      assert.equal(status, 0, stdout);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  });

  test('is refused with anything that must not be published', async () => {
    const out = await mkdtemp(path.join(tmpdir(), 'release-'));
    try {
      const good = { ...Object.fromEntries(RUNTIME.map((f) => [f, ''])), 'kernel.js': 'const url = "//# sourceMappingURL=x";', 'client.d.ts': '', 'member.d.ts': '', 'multiverse.d.ts': '', 'manifests.yaml': '', 'LICENSES.txt': '', 'images/a.wasm': Buffer.alloc(PART), 'source/a.go': '' };
      for (const [f, text] of Object.entries(good)) {
        await mkdir(path.dirname(path.join(out, f)), { recursive: true });
        await writeFile(path.join(out, f), text);
      }
      await check(out);
      const bad = [
        ['images/b.wasm', Buffer.alloc(PART + 1), /images\/b\.wasm is larger than 20 MiB/],
        ['pod.js.map', '{}', /pod\.js\.map has a source map/],
        ['pod.js', 'run();\n//# sourceMappingURL=pod.js.map\n', /pod\.js has a source map/],
        ['images/c.js', `// ../..${root}/node_modules/x.js`, /images\/c\.js has the path /],
      ];
      for (const [f, text, message] of bad) {
        await writeFile(path.join(out, f), text);
        await assert.rejects(check(out), message);
        if (f in good) await writeFile(path.join(out, f), good[f]);
        else await rm(path.join(out, f));
      }
      await rm(path.join(out, 'LICENSES.txt'));
      await assert.rejects(check(out), /LICENSES\.txt is missing/);
    } finally {
      await rm(out, { recursive: true, force: true });
    }
  });
});
