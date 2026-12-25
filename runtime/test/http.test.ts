// The HTTP client and server against each other and against raw bytes, over two
// ends of a real MessageChannel.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { request, serve } from '../src/http.ts';
import { Network } from '../src/net.ts';
import type { NetToKernel } from '../src/protocol.ts';
import { Stream, WINDOW } from '../src/stream.ts';

/** Two participants and the shortest possible kernel between them. */
function pair(): { client: Network; server: Network } {
  const nets: Record<'client' | 'server', Network> = {
    client: new Network('client', (m) => connect(m, 'server')),
    server: new Network('server', (m) => connect(m, 'client')),
  };
  const connect = (m: NetToKernel, to: 'client' | 'server') => {
    if (m.t === 'dial') nets[to].handle({ t: 'conn', id: m.id, port: m.port, from: to === 'server' ? 'client' : 'server', via: m.via });
  };
  return nets;
}

/** Sends raw bytes to a server and returns everything it answers. */
async function raw(net: Network, text: string, keepWriting = false): Promise<string> {
  const s = new Stream(await net.dial('server', 8080));
  await s.write(new TextEncoder().encode(text));
  if (!keepWriting) s.closeWrite();
  let out = '';
  for (let b = await s.read(); b; b = await s.read()) out += new TextDecoder().decode(b);
  s.close();
  return out;
}

/** Answers every connection with fixed bytes, whatever was asked. */
function canned(net: Network, answer: string, close = true): void {
  net.listen(8080, async (c) => {
    const s = new Stream(c);
    await s.read();
    await s.write(new TextEncoder().encode(answer));
    if (close) s.close();
  });
}

test('several requests on one connection, with bodies nobody reads', async () => {
  const { client, server } = pair();
  serve(server, 8080, async (req) => {
    if (req.url.pathname === '/ignore') return new Response('ignored');
    return new Response(`${req.method} ${await req.text()}`);
  });
  const out = await raw(
    client,
    'POST /ignore HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nhello' +
      'POST /a HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n3;ext=1\r\nabc\r\n2\r\nde\r\n0\r\nTrailer: x\r\n\r\n' +
      'GET /last HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n',
  );
  const bodies = out.split(/HTTP\/1\.1 200 .*\r\n/).slice(1).map((r) => r.split('\r\n\r\n').slice(1).join('').replace(/^\w+\r\n|\r\n0?$/g, ''));
  assert.deepEqual(bodies, ['ignored', 'POST abcde', 'GET ']);
});

test('what a server must refuse', async () => {
  const { client, server } = pair();
  let handled = 0;
  serve(server, 8080, () => {
    handled++;
    return new Response('ok');
  });
  const status = async (text: string) => /^HTTP\/1\.1 (\d+)/.exec(await raw(client, text, true))?.[1];
  assert.equal(await status('nonsense\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nContent-Length: 3\r\nTransfer-Encoding: chunked\r\n\r\nabc'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nContent-Length: 1, 2\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nContent-Length: -1\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nBad Header: x\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\n folded: x\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nTransfer-Encoding: gzip\r\n\r\n'), '501');
  assert.equal(await status(`GET / HTTP/1.1\r\nx: ${'a'.repeat(70_000)}\r\n\r\n`), '431');
  assert.equal(handled, 0);
});

test('a header cut in any place is put together again', async () => {
  const { client, server } = pair();
  serve(server, 8080, async (req) => new Response(await req.text()));
  const text = 'POST / HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 4\r\n\r\nbody';
  for (let cut = 1; cut < text.length; cut++) {
    const s = new Stream(await client.dial('server', 8080));
    await s.write(new TextEncoder().encode(text.slice(0, cut)));
    await new Promise((resolve) => setImmediate(resolve));
    await s.write(new TextEncoder().encode(text.slice(cut)));
    let out = '';
    for (let b = await s.read(); b; b = await s.read()) out += new TextDecoder().decode(b);
    assert.ok(out.includes('\r\nbody\r\n'), `cut at ${cut}: ${out}`);
  }
});

test('100 Continue is sent only when the handler wants the body', async () => {
  const { client, server } = pair();
  serve(server, 8080, async (req) => (req.url.pathname === '/no' ? new Response('no', { status: 403 }) : new Response(await req.text())));
  const ask = async (path: string) => {
    const s = new Stream(await client.dial('server', 8080));
    await s.write(new TextEncoder().encode(`PUT ${path} HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n`));
    const first = new TextDecoder().decode((await s.read())!);
    s.close();
    return first.split('\r\n')[0];
  };
  assert.equal(await ask('/yes'), 'HTTP/1.1 100 Continue');
  assert.match((await ask('/no'))!, /^HTTP\/1\.1 403/);
});

test('answers that end in every legal way', async () => {
  const ask = async (answer: string, method = 'GET') => {
    const { client, server } = pair();
    canned(server, answer);
    const res = await request(client, 'server', '/', { method });
    return [res.status, res.statusText, await res.text()];
  };
  assert.deepEqual(await ask('HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi'), [200, 'OK', 'hi']);
  assert.deepEqual(await ask('HTTP/1.1 200 OK\r\n\r\nuntil the end'), [200, 'OK', 'until the end']);
  assert.deepEqual(await ask('HTTP/1.1 103 Early\r\nx: y\r\n\r\nHTTP/1.1 404 Not Found\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nno\r\n0\r\n\r\n'), [404, 'Not Found', 'no']);
  assert.deepEqual(await ask('HTTP/1.1 204 No Content\r\n\r\n'), [204, 'No Content', '']);
  assert.deepEqual(await ask('HTTP/1.1 200\r\nContent-Length: 10\r\n\r\n', 'HEAD'), [200, '', '']);
});

test('a status carries its usual name unless the handler gives another', async () => {
  const { client, server } = pair();
  serve(server, 8080, (req) => {
    const [, status, statusText = ''] = req.url.pathname.split('/');
    return new Response(null, { status: Number(status), statusText });
  });
  const ask = async (path: string) => (await request(client, 'server', path)).statusText;
  assert.equal(await ask('/200'), 'OK');
  assert.equal(await ask('/404'), 'Not Found');
  assert.equal(await ask('/200/Fine'), 'Fine');
  assert.equal(await ask('/599'), '');
});

test('answers that are cut are errors', async () => {
  for (const answer of [
    '',
    'HTTP/1.1 200 OK\r\nContent-Le',
    'HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort',
    'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabc',
    'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n',
    'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n',
  ]) {
    const { client, server } = pair();
    canned(server, answer);
    await assert.rejects(request(client, 'server', '/').then((r) => r.text()), `accepted ${JSON.stringify(answer)}`);
  }
});

test('a slow reader stops the server at one window', async () => {
  const { client, server } = pair();
  let made = 0;
  let cancelled = false;
  serve(server, 8080, () => {
    const body = new ReadableStream<Uint8Array>(
      {
        pull(out) {
          made += 1 << 16;
          out.enqueue(new Uint8Array(1 << 16));
        },
        cancel() {
          cancelled = true;
        },
      },
      { highWaterMark: 0 },
    );
    return new Response(body);
  });
  const res = await request(client, 'server', '/endless');
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.ok(made >= WINDOW && made <= WINDOW + (2 << 16), `${made} bytes were made for nobody`);
  await res.body!.cancel();
  while (!cancelled) await new Promise((resolve) => setImmediate(resolve));
});

test('a body that fails half way is not a complete answer', async (t) => {
  const { client, server } = pair();
  t.mock.method(console, 'error', () => {});
  serve(server, 8080, () => {
    let first = true;
    const body = new ReadableStream<Uint8Array>({
      pull(out) {
        if (!first) throw new Error('disk on fire');
        first = false;
        out.enqueue(new TextEncoder().encode('half'));
      },
    });
    return new Response(body);
  });
  await assert.rejects(request(client, 'server', '/').then((r) => r.text()));
});

test('requests that cannot be written are refused before the network', async () => {
  const { client } = pair();
  await assert.rejects(request(client, 'server', '/a b'), TypeError);
  await assert.rejects(request(client, 'server', 'no-slash'), TypeError);
  await assert.rejects(request(client, 'server', '/', { method: 'GET /x' }), TypeError);
  await assert.rejects(request(client, 'server', '/', { headers: { a: 'b\r\nc: d' } }), TypeError);
});
