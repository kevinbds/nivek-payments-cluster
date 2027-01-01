// Starts Chromium on a page that can run clusters, and gives tests short names
// for what they do to them.

import { createReadStream } from 'node:fs';
import { mkdtemp, rm, stat } from 'node:fs/promises';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { type BrowserContext, chromium, type Page } from 'playwright';
import type { Cluster, ClusterOptions, Kubelet } from '../../runtime/src/client.ts';
import type { Member } from '../../runtime/src/member.ts';
import type { PodEvent, PodSpec } from '../../runtime/src/types.ts';

const root = path.resolve(import.meta.dirname, '../..');
const dist = path.join(root, 'build/test-dist');

declare global {
  // What the page puts in the window.
  var cluster: Cluster;
  var startMember: typeof Member.start;
  var start: (options?: Partial<ClusterOptions>) => Promise<void>;
  var events: PodEvent[];
  var until: (test: (e: PodEvent) => boolean, ms?: number) => Promise<PodEvent>;
  /** The side of a page on a WebRTC connection: what it says to the other one, and the channel. */
  var wire: { local: (remote?: string) => Promise<string>; accept: (remote: string) => Promise<void>; port: Promise<MessagePort> };
  var kubelet: Kubelet;
  var lend: (memoryMiB: number, images: string[]) => Promise<void>;
}

/** Builds the fixtures and the images a test file needs. Go's cache makes the repeated ones cheap. */
export async function buildImages(images: string[]): Promise<void> {
  const { build } = (await import(path.join(root, 'scripts/build.mjs'))) as {
    build(o: { out: string; go: Record<string, string>; js: Record<string, string>; keep: boolean }): Promise<unknown>;
  };
  const go: Record<string, string> = {};
  const js: Record<string, string> = {};
  for (const name of images) {
    const fixture = path.join(root, 'test/browser/fixtures', name);
    const image = path.join(root, 'images', name);
    if (await exists(path.join(fixture, 'index.ts'))) js[name] = fixture;
    else if (await exists(path.join(image, 'index.ts'))) js[name] = image;
    else if (await exists(fixture)) go[name] = `./test/browser/fixtures/${name}`;
    else go[name] = `./cmd/${name}`;
  }
  await build({ out: dist, go, js, keep: true });
}

export class Browser {
  readonly page: Page;
  readonly #context: BrowserContext;
  readonly #server: Server;
  readonly #profile: string;

  private constructor(page: Page, context: BrowserContext, server: Server, profile: string) {
    this.page = page;
    this.#context = context;
    this.#server = server;
    this.#profile = profile;
  }

  /** Joins another browser to the cluster of this one, through a WebRTC connection between the two. */
  async join(device: Browser, node: string, memoryMiB: number, images: string[], labels: Record<string, string> = {}): Promise<void> {
    await device.page.goto(this.page.url()); // the same files
    const offer = await this.page.evaluate(() => wire.local());
    const answer = await device.page.evaluate((o) => wire.local(o), offer);
    await this.page.evaluate((a) => wire.accept(a), answer);
    await Promise.all([
      device.page.evaluate(([memoryMiB, images]) => lend(memoryMiB, images), [memoryMiB, images] as const),
      this.page.evaluate(async ([node, labels]) => cluster.join(node, await wire.port, labels), [node, labels] as const),
    ]);
  }

  /** The process of the page dies with everything that runs in it, and nobody says a word about it. */
  async crash(): Promise<void> {
    const devtools = await this.#context.newCDPSession(this.page);
    const gone = this.page.waitForEvent('crash');
    devtools.send('Page.crash').catch(() => {}); // it never answers
    await gone;
  }

  /** A real profile on disk: in a private window OPFS lives in memory, which is not what visitors have. */
  static async open(folder = dist): Promise<Browser> {
    const server = await serveFiles(folder);
    const profile = await mkdtemp(path.join(tmpdir(), 'payments-cluster-'));
    // Two browsers on one machine find each other by its own addresses, and there may be no network around it.
    const args = ['--disable-features=WebRtcHideLocalIpsWithMdns', '--allow-loopback-in-peer-connection'];
    const context = await chromium.launchPersistentContext(profile, { args });
    const page = context.pages()[0] ?? (await context.newPage());
    page.on('pageerror', (err) => console.error('page:', err));
    page.on('console', (m) => {
      if (m.type() === 'error' || m.type() === 'warning') console.error('console:', m.text());
    });
    await page.goto(`http://localhost:${(server.address() as AddressInfo).port}/`);
    return new Browser(page, context, server, profile);
  }

  /** One more page of the same site, in the same browser. */
  async another(): Promise<Page> {
    const page = await this.#context.newPage();
    page.on('pageerror', (err) => console.error('page:', err));
    await page.goto(this.page.url());
    return page;
  }

  async close(): Promise<void> {
    await this.#context.close();
    this.#server.closeAllConnections();
    this.#server.close();
    await rm(this.#profile, { recursive: true, force: true });
  }

  /** Starts a cluster whose control plane is the `control` fixture. */
  async start(options: Partial<Omit<ClusterOptions, 'onpod' | 'signal'>> = {}): Promise<void> {
    await this.page.evaluate((o) => start(o), { controlPlane: { image: 'control', args: [], memoryMiB: 64 }, ...options });
  }

  async stop(): Promise<void> {
    await this.page.evaluate(() => cluster.stop());
  }

  async create(spec: Partial<PodSpec> & { name: string; image: string }): Promise<void> {
    const body: PodSpec = { args: [], env: {}, memoryMiB: 64, labels: {}, ...spec };
    const answer = await this.fetch('control-plane', '/pods', { method: 'POST', body: JSON.stringify(body) });
    if (answer.status !== 200) throw new Error(answer.text.trim());
  }

  async endpoints(service: string, pods: string[]): Promise<void> {
    await this.fetch('control-plane', `/endpoints/${service}`, { method: 'PUT', body: JSON.stringify(pods) });
  }

  /** Waits until a service or a pod (`name.pod`) answers. */
  async ready(service: string, target = '/name'): Promise<void> {
    await this.page.evaluate(
      async ({ service, target }) => {
        const answers = () => cluster.fetch(service, target).then((r) => r.ok, () => false);
        for (const deadline = Date.now() + 20_000; !(await answers()); ) {
          if (Date.now() > deadline) throw new Error(`${service} is not ready`);
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      },
      { service, target },
    );
  }

  kill(pod: string): Promise<void> {
    return this.page.evaluate((p) => cluster.kill(p), pod);
  }

  /** Asks a pod to stop, as a control plane does. */
  async stopPod(pod: string, grace: string): Promise<void> {
    const answer = await this.fetch('control-plane', `/pods/${pod}/stop?grace=${grace}`, { method: 'POST' });
    if (answer.status !== 200) throw new Error(answer.text.trim());
  }

  fetch(service: string, target: string, init: { method?: string; body?: string; headers?: Record<string, string> } = {}) {
    return this.page.evaluate(
      async ({ service, target, init }) => {
        const res = await cluster.fetch(service, target, init);
        return { status: res.status, headers: Object.fromEntries(res.headers), text: await res.text() };
      },
      { service, target, init },
    );
  }

  /** Waits for a line of a pod, counting the ones already printed. */
  line(pod: string, text: string, ms = 30_000): Promise<string> {
    return this.page.evaluate(
      async ({ pod, text, ms }) => (await until((e) => e.pod === pod && e.type === 'log' && e.line!.includes(text), ms)).line!,
      { pod, text, ms },
    );
  }

  /** Waits for a pod to end and returns how, with everything it printed. */
  exit(pod: string, ms = 60_000): Promise<{ code: number; reason: string; log: string }> {
    return this.page.evaluate(
      async ({ pod, ms }) => {
        const end = await until((e) => e.pod === pod && e.type === 'exited', ms);
        const log = events.filter((e) => e.pod === pod && e.type === 'log').map((e) => e.line);
        return { code: end.code!, reason: end.reason!, log: log.join('\n') };
      },
      { pod, ms },
    );
  }

  /** Runs a pod to the end. */
  async run(spec: Partial<PodSpec> & { name: string; image: string }): Promise<{ code: number; reason: string; log: string }> {
    await this.forget(spec.name);
    await this.create(spec);
    return this.exit(spec.name);
  }

  /** Drops the events of a pod, before its name is used again. */
  async forget(pod: string): Promise<void> {
    await this.page.evaluate((p) => {
      events = events.filter((e) => e.pod !== p);
    }, pod);
  }
}

const PAGE = `<!doctype html>
<title>test</title>
<script type="module">
  import { Cluster, Kubelet } from '/cluster/client.js';
  import { Member } from '/cluster/member.js';
  window.startMember = Member.start;
  const waiting = new Set();
  window.events = [];
  const onpod = (e) => { events.push(e); for (const check of waiting) check(e); };
  window.start = async (options) => {
    window.events = [];
    window.cluster = await Cluster.start({ baseUrl: '/cluster/', manifests: '', onpod, ...options });
  };
  window.until = (test, ms = 30000) => new Promise((resolve, reject) => {
    const found = events.find(test);
    if (found) return resolve(found);
    const timer = setTimeout(() => {
      waiting.delete(check);
      const all = events.filter((e) => e.type !== 'usage').map((e) => [e.pod, e.type, e.line ?? e.reason ?? ''].join(' '));
      // A Go crash says what happened first and prints every goroutine after.
      const crash = all.findIndex((l) => / log (fatal error|panic|runtime):? /.test(l));
      const last = crash < 0 ? all.slice(-20) : all.slice(Math.max(0, crash - 5), crash + 25);
      reject(new Error('it did not happen in ' + ms + ' ms: ' + test + '\\n' + last.join('\\n')));
    }, ms);
    const check = (e) => { if (test(e)) { clearTimeout(timer); waiting.delete(check); resolve(e); } };
    waiting.add(check);
  });
  window.lend = async (memoryMiB, images) => {
    window.kubelet = await Kubelet.start({ baseUrl: '/cluster/', channel: await wire.port, memoryMiB, images, onpod });
  };

  // docs/nodes.md explains this function.
  function portOf(channel) {
    const { port1, port2 } = new MessageChannel();
    const waiting = [];
    const flush = () => { while (waiting.length > 0 && channel.readyState === 'open' && channel.bufferedAmount < 1 << 20) channel.send(waiting.shift()); };
    channel.binaryType = 'arraybuffer';
    channel.bufferedAmountLowThreshold = 1 << 19;
    channel.onopen = channel.onbufferedamountlow = flush;
    channel.onmessage = ({ data }) => port1.postMessage(new Uint8Array(data), [data]);
    port1.onmessage = ({ data }) => { waiting.push(data); flush(); };
    return port2;
  }
  const connection = new RTCPeerConnection();
  const { promise: port, resolve: found } = Promise.withResolvers();
  connection.ondatachannel = ({ channel }) => found(portOf(channel));
  window.wire = {
    port,
    async local(remote) {
      if (remote) await connection.setRemoteDescription(JSON.parse(remote));
      else found(portOf(connection.createDataChannel('node')));
      // The addresses of this machine are there at once. Without a network around it, the end of the search takes longer than the test.
      const gathered = new Promise((done) => {
        connection.onicegatheringstatechange = () => connection.iceGatheringState === 'complete' && done();
        setTimeout(done, 1000);
      });
      await connection.setLocalDescription();
      await gathered;
      return JSON.stringify(connection.localDescription);
    },
    accept: (remote) => connection.setRemoteDescription(JSON.parse(remote)),
  };
</script>`;

const TYPES: Record<string, string> = { '.js': 'text/javascript', '.mjs': 'text/javascript', '.json': 'application/json', '.wasm': 'application/wasm' };

/** No special headers, because the cluster must run from any static host. */
async function serveFiles(folder: string): Promise<Server> {
  const server = createServer(async (req, res) => {
    const { pathname } = new URL(req.url ?? '/', 'http://localhost');
    if (pathname === '/') return res.setHeader('content-type', 'text/html').end(PAGE);
    const file = path.join(folder, path.normalize(pathname.replace('/cluster/', '/')));
    if (!pathname.startsWith('/cluster/') || !(await exists(file))) return res.writeHead(404).end();
    res.setHeader('content-type', TYPES[path.extname(file)] ?? 'application/octet-stream');
    createReadStream(file).pipe(res);
  });
  await new Promise<void>((resolve) => server.listen(0, resolve));
  return server;
}

function exists(file: string): Promise<boolean> {
  return stat(file).then(
    () => true,
    () => false,
  );
}
