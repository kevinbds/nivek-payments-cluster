// The query pod on Linux, with ordinary sockets.
//
//   node images/query/node.ts <folder with duckdb.wasm and the extensions>
//
// PORT is the port to listen on, default 8080. SHUTDOWN_DELAY, such as 3s or 500ms, is how long the pod still answers after
// SIGTERM, with /readyz failing: on Kubernetes new requests arrive for a moment. All pods get the same value, so it has
// the form that the Go services read. config.ts lists the rest.

import './as-browser.ts';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { api, type ApiRequest } from './api.ts';
import { configure } from './config.ts';
import { Engine } from './engine.ts';
import type { Outgoing } from './objects.ts';
import { BadRequest } from './requests.ts';

/** A long list of files for a build is some hundreds of KiB. */
const MAX_BODY = 4 << 20;

const [folder] = process.argv.slice(2);
if (!folder) throw new Error('usage: node node.ts <folder with the files of the image>');
const delay = process.env['SHUTDOWN_DELAY'] || '0';
if (!/^(0|(\d+(\.\d+)?(ms|s|m))+)$/.test(delay)) throw new Error(`SHUTDOWN_DELAY must be a time such as 3s or 500ms, not ${delay}`);
const delayMs = [...delay.matchAll(/([\d.]+)(ms|s|m)/g)].reduce((sum, [, n, unit]) => sum + Number(n) * (unit === 'ms' ? 1 : unit === 's' ? 1000 : 60_000), 0);

let engine: Engine | null = null;
let stopping = false;
const handle = api(() => engine);
const log = (line: string): void => void process.stderr.write(line + '\n');

async function json(req: IncomingMessage): Promise<unknown> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of req as AsyncIterable<Uint8Array>) {
    size += chunk.length;
    // The rest is read and dropped, because a client that is still sending does not see an answer.
    if (size <= MAX_BODY) chunks.push(chunk);
  }
  if (size > MAX_BODY) throw new BadRequest(`the body is larger than ${MAX_BODY >> 20} MiB`);
  return JSON.parse(new TextDecoder().decode(Buffer.concat(chunks)));
}

async function answer(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const gone = new AbortController();
  res.once('close', () => gone.abort(new Error('client went away')));
  const headers = new Headers();
  for (const [name, value] of Object.entries(req.headers)) if (value !== undefined) headers.set(name, String(value));
  const request: ApiRequest = {
    method: req.method ?? 'GET',
    url: new URL(req.url ?? '/', 'http://query'),
    headers,
    json: () => json(req),
    signal: gone.signal,
  };
  const out = stopping && request.url.pathname === '/readyz' ? new Response('stopping\n', { status: 503 }) : await handle(request);
  res.writeHead(out.status, Object.fromEntries(out.headers));
  if (out.body && req.method !== 'HEAD') await pipeline(Readable.fromWeb(out.body as Parameters<typeof Readable.fromWeb>[0]), res);
  else res.end();
}

const server = createServer((req, res) => {
  // The client went away, or sent something that is not HTTP.
  answer(req, res).catch(() => res.destroy());
});
await new Promise<void>((resolve) => server.listen(Number(process.env['PORT'] ?? 8080), resolve));
const address = server.address();
log(`listening on ${typeof address === 'object' ? address?.port : address}`);

const asset = async (path: string): Promise<Response> => {
  const type = path.endsWith('.wasm') ? 'application/wasm' : 'application/octet-stream';
  return new Response(await readFile(join(folder, path)), { headers: { 'content-type': type } });
};
const connect = (endpoint: URL) => (path: string, options: Outgoing) => fetch(endpoint.origin + path, options);
engine = await Engine.start(configure(process.env, connect, asset, log));

/** Takes no more connections, and exits when the requests in progress have their answers. */
function close(code: number): void {
  server.close(() => process.exit(code));
  // A client keeps its connection open after the answer, which would hold the exit for seconds.
  setInterval(() => server.closeIdleConnections(), 20);
}
engine.died.catch((err: Error) => {
  log(err.message);
  close(1);
  // Every query has its answer now, so a client that keeps its connection busy must not hold the restart.
  setTimeout(() => process.exit(1), 2000);
});
for (const signal of ['SIGTERM', 'SIGINT'] as const) {
  process.once(signal, () => {
    stopping = true;
    setTimeout(close, delayMs, 0);
  });
}
log('ready');
