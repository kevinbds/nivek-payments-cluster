// The HTTP client and server against each other and against raw bytes, over two
// ends of a real MessageChannel.

import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { test } from 'node:test';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { request, serve, type ServerRequest } from '../src/http.ts';
import { Network } from '../src/net.ts';
import type { NetToKernel } from '../src/protocol.ts';
import { ConnReset, Stream, WINDOW } from '../src/stream.ts';

/** Two participants and the shortest possible kernel between them. `closed` counts the connections that each one gave up. */
function pair(): { client: Network; server: Network; closed: { client: number; server: number } } {
  const closed = { client: 0, server: 0 };
  const nets: Record<'client' | 'server', Network> = {
    client: new Network('client', (m) => connect(m, 'server')),
    server: new Network('server', (m) => connect(m, 'client')),
  };
  const connect = (m: NetToKernel, to: 'client' | 'server') => {
    const from = to === 'server' ? 'client' : 'server';
    if (m.t === 'dial') nets[to].handle({ t: 'conn', id: m.id, port: m.port, from, via: m.via });
    else closed[from]++;
  };
  return { ...nets, closed };
}

/** The timeout of the test is the limit. */
async function until(done: () => boolean): Promise<void> {
  while (!done()) await new Promise((resolve) => setImmediate(resolve));
}

/** A body of `size` bytes, made as it is read. */
function made(size: number): ReadableStream<Uint8Array> {
  let left = size;
  return new ReadableStream<Uint8Array>(
    {
      pull(out) {
        const n = Math.min(left, 1 << 16);
        if (n === 0) return out.close();
        left -= n;
        out.enqueue(new Uint8Array(n).fill(7));
      },
    },
    { highWaterMark: 0 },
  );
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
  assert.equal(await status('GET / HTTP/1.1\r\nX(Bad): 1\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nx: a\0b\r\n\r\n'), '400');
  assert.equal(await status('GET / HTTP/1.1\r\nx: \u65e5\u672c\r\n\r\n'), '400');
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

test('the path arrives as it was asked, and never becomes a host', async () => {
  const { client, server } = pair();
  serve(server, 8080, (req) => new Response(`${req.url.host} ${req.url.pathname}`));
  const ask = async (target: string, host = 'db:8080') =>
    /\r\n\r\n\w+\r\n(.*)\r\n/.exec(await raw(client, `GET ${target} HTTP/1.1\r\nHost: ${host}\r\nConnection: close\r\n\r\n`))?.[1];
  assert.equal(await ask('/v1/tables'), 'db:8080 /v1/tables');
  assert.equal(await ask('//v1/tables'), 'db:8080 //v1/tables');
  assert.equal(await ask('http://other/v1/tables'), 'other /v1/tables');
  assert.equal(await ask('/v1/tables', 'db/../x?y'), 'db /v1/tables');
});

test('100 Continue is sent only when the handler wants the body', async () => {
  const { client, server } = pair();
  serve(server, 8080, async (req) => {
    if (req.url.pathname === '/no') return new Response('no', { status: 403 });
    return new Response(req.url.pathname === '/echo' ? req.body : await req.text());
  });
  const ask = async (path: string) => {
    const s = new Stream(await client.dial('server', 8080));
    await s.write(new TextEncoder().encode(`PUT ${path} HTTP/1.1\r\nHost: x\r\nExpect: 100-continue\r\nContent-Length: 4\r\n\r\n`));
    const first = new TextDecoder().decode((await s.read())!);
    s.close();
    return first.split('\r\n')[0];
  };
  assert.equal(await ask('/yes'), 'HTTP/1.1 100 Continue');
  assert.equal(await ask('/echo'), 'HTTP/1.1 100 Continue', 'before the answer, never inside it');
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
  const { mock: log } = t.mock.method(console, 'error', () => {});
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
  assert.deepEqual(log.calls.map((c) => [c.arguments[0], (c.arguments[1] as Error).message]), [['GET / failed while answering:', 'disk on fire']]);
});

test('a handler that returns no Response is an error in the log and a 500', async (t) => {
  const { client, server } = pair();
  const { mock: log } = t.mock.method(console, 'error', () => {});
  serve(server, 8080, () => 'text' as unknown as Response);
  assert.equal((await request(client, 'server', '/')).status, 500);
  assert.equal(log.callCount(), 1);
});

test('a client that leaves in the middle is not an error of the server', async (t) => {
  const { client, server, closed } = pair();
  const { mock: log } = t.mock.method(console, 'error', () => {});
  serve(server, 8080, (req) => {
    if (req.url.pathname === '/plain') return new Response(made(10 * WINDOW));
    // What a request to a third pod does when it gets this signal, and that pod takes its time.
    return new Response(new ReadableStream<Uint8Array>().pipeThrough(new TransformStream(), { signal: req.signal }));
  });
  for (const path of ['/plain', '/signal']) {
    const res = await request(client, 'server', path);
    await res.body!.cancel();
  }
  await until(() => closed.server === 2);
  assert.deepEqual(log.calls.map((c) => c.arguments), []);
});

test('an answer made of the request carries all of it', async () => {
  const { client, server } = pair();
  serve(server, 8080, (req) => new Response(req.url.pathname === '/piped' ? req.body.pipeThrough(new TransformStream()) : req.body));
  for (const path of ['/', '/piped']) {
    // The second is more than the server would drain.
    for (const size of [5, 300_000]) {
      const res = await request(client, 'server', path, { method: 'POST', body: made(size) });
      assert.equal((await res.arrayBuffer()).byteLength, size, `${size} bytes to ${path}`);
    }
  }
});

test('a body read after its answer does not touch the next request', async () => {
  const { client, server } = pair();
  let first: ServerRequest | undefined;
  const seen: string[] = [];
  serve(server, 8080, async (req) => {
    seen.push(req.url.pathname);
    if (first) await first.text();
    first ??= req;
    return new Response('ok');
  });
  const post = (path: string, body: string) => `POST ${path} HTTP/1.1\r\nHost: x\r\nContent-Length: ${body.length}\r\n\r\n${body}`;
  await raw(client, post('/a', 'hello') + post('/b', 'GET /inside HTTP/1.1\r\nHost: x\r\n\r\n'));
  assert.deepEqual(seen, ['/a', '/b'], 'a body is never taken for a request');
});

test('a malformed body does not take the answer away', async () => {
  const { client, server } = pair();
  serve(server, 8080, async (req) => {
    if (req.url.pathname === '/ignore') return new Response('ignored');
    if (req.url.pathname === '/release') {
      const source = req.body.getReader();
      await source.read().catch(() => {});
      source.releaseLock(); // The server gets the body back, as broken as it is.
      return new Response('released');
    }
    const read = await req.text().catch((err: Error) => err.message);
    return new Response(read, { status: 400 });
  });
  const ask = (path: string) => raw(client, `POST ${path} HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n`, true);
  assert.match(await ask('/read'), /^HTTP\/1\.1 400 [\s\S]*connection: close[\s\S]*bad chunk size/);
  assert.match(await ask('/release'), /^HTTP\/1\.1 200 [\s\S]*connection: close[\s\S]*released/);
  assert.match(await ask('/ignore'), /^HTTP\/1\.1 200 [\s\S]*connection: close[\s\S]*ignored/);
});

test('a file is sent as it is read, with its size and type', async () => {
  const { client, server } = pair();
  let read = 0;
  const file = new Blob(Array(64).fill(new Uint8Array(WINDOW / 16)), { type: 'text/csv' });
  file.stream = () =>
    Blob.prototype.stream.call(file).pipeThrough(
      new TransformStream({
        transform(chunk, out) {
          read += chunk.byteLength;
          out.enqueue(chunk);
        },
      }),
    );
  serve(server, 8080, async (req) => {
    const early = read;
    const { length } = await req.bytes();
    return Response.json([early < 2 * WINDOW, length, req.headers.get('content-length'), req.headers.get('content-type')]);
  });
  const send = async (headers = {}) => (await request(client, 'server', '/', { method: 'POST', body: file, headers })).json();
  assert.deepEqual(await send(), [true, 4 * WINDOW, String(4 * WINDOW), 'text/csv']);
  read = 0;
  assert.deepEqual(await send({ 'content-type': 'text/plain' }), [true, 4 * WINDOW, String(4 * WINDOW), 'text/plain']);
});

test('an upload that fails says why', async () => {
  const { client, server, closed } = pair();
  serve(server, 8080, async (req) => new Response(await req.text().catch(() => 'cut')));
  const lost = new Error('the file was deleted');
  let first = true;
  const body = new ReadableStream<Uint8Array>({
    pull(out) {
      if (!first) throw lost;
      first = false;
      out.enqueue(new Uint8Array(10));
    },
  });
  await assert.rejects(request(client, 'server', '/', { method: 'POST', body }), (err) => err === lost);
  assert.equal(closed.client, 1);
});

test('an abort is an AbortError in every phase', async () => {
  const { client, server, closed } = pair();
  const isAbort = { name: 'AbortError' };
  const asked = new AbortController();
  serve(server, 8080, (req) => {
    const size = Number(req.url.pathname.slice(1));
    if (size > 0) return new Response(made(size));
    asked.abort();
    return new Promise(() => {});
  });
  await assert.rejects(request(client, 'server', '/1', { signal: AbortSignal.abort() }), isAbort);
  const dialing = new AbortController();
  const dialed = request(client, 'server', '/1', { signal: dialing.signal });
  dialing.abort();
  await assert.rejects(dialed, isAbort);
  await assert.rejects(request(client, 'server', '/0', { signal: asked.signal }), isAbort);
  const coming = new AbortController();
  const half = await request(client, 'server', `/${3 * WINDOW}`, { signal: coming.signal });
  coming.abort();
  await assert.rejects(half.arrayBuffer(), isAbort);
  const late = new AbortController();
  const arrived = await request(client, 'server', '/200000', { signal: late.signal });
  await until(() => closed.client === 4); // All of it is here, and nobody read it.
  late.abort();
  await assert.rejects(arrived.arrayBuffer(), isAbort);
  // Two bytes come together with the head. They are the whole body, or the third never comes.
  for (const [when, length] of [['before', 2], ['during', 3]] as const) {
    const { client, server } = pair();
    canned(server, `HTTP/1.1 200 OK\r\nContent-Length: ${length}\r\n\r\nhi`, false);
    const reading = new AbortController();
    const res = await request(client, 'server', '/', { signal: reading.signal });
    if (when === 'before') reading.abort();
    else setTimeout(() => reading.abort(), 10);
    await assert.rejects(res.text(), isAbort, `an abort ${when} the read`);
  }
});

test('nothing stays with a signal that outlives the request', async () => {
  const { signal } = new AbortController();
  const ask = async (answer: string, read: (res: Response) => Promise<unknown>) => {
    const { client, server } = pair();
    if (answer !== '') canned(server, answer);
    await request(client, 'server', '/', { signal }).then(read, () => {});
    assert.equal(getEventListeners(signal, 'abort').length, 0, JSON.stringify(answer));
  };
  await ask('HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi', (res) => res.text());
  await ask('HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi', async (res) => res.body!.cancel());
  await ask('HTTP/1.1 204 No Content\r\n\r\n', async () => {});
  await ask('HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi', (res) => assert.rejects(res.text()));
  await ask('nonsense\r\n\r\n', async () => {});
  await ask('', async () => {}); // Nobody listens.
});

test('a body that fails closes the connection on both sides', async () => {
  for (const answer of ['HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nshort', 'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n']) {
    const { client, server, closed } = pair();
    let writer: unknown = null;
    server.listen(8080, async (c) => {
      const s = new Stream(c);
      await s.read();
      await s.write(new TextEncoder().encode(answer));
      // The first answer ends here. In the second the server has more to say than anybody will read.
      if (answer.includes('zz')) await s.write(new Uint8Array(3 * WINDOW)).catch((err: unknown) => (writer = err));
      s.close();
    });
    await assert.rejects(request(client, 'server', '/').then((r) => r.text()));
    await until(() => closed.client === 1 && closed.server === 1);
    if (answer.includes('zz')) assert.ok(writer instanceof ConnReset, String(writer));
  }
});

test('answers whose body nobody reads do not hold on to the connection', async () => {
  const { client, server, closed } = pair();
  serve(server, 8080, (req) => new Response(req.url.pathname === '/empty' ? null : made(100_000)));
  const kept: Response[] = [];
  for (let i = 0; i < 10; i++) kept.push(await request(client, 'server', i % 2 === 0 ? '/empty' : '/data'));
  await until(() => closed.client === 10);
  assert.equal((await kept[1]!.arrayBuffer()).byteLength, 100_000, 'what arrived can still be read');
});

test('an answer larger than the window is given up when the program drops it, and not before', async () => {
  setFlagsFromString('--expose-gc');
  const gc = runInNewContext('gc') as () => void;
  const { client, server, closed } = pair();
  serve(server, 8080, () => new Response(made(3 * WINDOW)));
  // As long as a page: it must not keep the answers either.
  const { signal } = new AbortController();
  const kept = await request(client, 'server', '/', { signal });
  for (let i = 0; i < 5; i++) assert.ok((await request(client, 'server', '/', { signal })).ok);
  await until(() => {
    gc();
    return closed.client === 5 && closed.server === 5;
  });
  assert.equal((await kept.arrayBuffer()).byteLength, 3 * WINDOW);
});

test('requests that cannot be written are refused before the network', async () => {
  const { client } = pair();
  await assert.rejects(request(client, 'server', '/a b'), TypeError);
  await assert.rejects(request(client, 'server', 'no-slash'), TypeError);
  await assert.rejects(request(client, 'server', '/', { method: 'GET /x' }), TypeError);
  await assert.rejects(request(client, 'server', '/', { headers: { a: 'b\r\nc: d' } }), TypeError);
});
