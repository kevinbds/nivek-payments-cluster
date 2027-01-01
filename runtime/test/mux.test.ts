// Two networks with one channel between them, as in two browsers, and what a
// peer that does not follow the rules gets.

import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { MAX_FRAME, Mux, Violation } from '../src/mux.ts';
import { Network } from '../src/net.ts';
import type { KernelToNet } from '../src/protocol.ts';
import { Stream, WINDOW } from '../src/stream.ts';

const json = (m: unknown): Uint8Array => new TextEncoder().encode(JSON.stringify(m));
function frame(kind: number, link: number, body: Uint8Array = new Uint8Array()): Uint8Array<ArrayBuffer> {
  const f = new Uint8Array(5 + body.byteLength);
  f[0] = kind;
  new DataView(f.buffer).setUint32(1, link);
  f.set(body, 5);
  return f;
}
const word = (n: number): Uint8Array => {
  const b = new Uint8Array(4);
  new DataView(b.buffer).setUint32(0, n);
  return b;
};

/** A client here and a server on another device. */
function devices(t: TestContext) {
  const { port1, port2 } = new MessageChannel();
  let largest = 0;
  const mux = (side: 'kernel' | 'node', port: MessagePort, network: () => Network): Mux => {
    const m = new Mux({
      side,
      send: (f) => {
        largest = Math.max(largest, f.byteLength);
        port.postMessage(f, [f.buffer]);
      },
      control: (c, via) => network().handle((via ? { ...c, via } : c) as KernelToNet),
    });
    port.onmessage = ({ data }) => m.receive(data);
    return m;
  };
  const here = mux('kernel', port1, () => client);
  const there = mux('node', port2, () => server);
  const client: Network = new Network('client', (m) => {
    if (m.t === 'dial') here.tell({ t: 'conn', pod: 'client', id: m.id, port: m.port, from: 'client' }, m.via);
  });
  const server = new Network('server', () => {});
  t.after(() => {
    here.close();
    there.close();
    port1.close();
  });
  return { client, server, here, there, largest: () => largest };
}

const until = async (done: () => boolean): Promise<void> => {
  for (const end = Date.now() + 5_000; !done(); await new Promise((r) => setTimeout(r, 5))) assert.ok(Date.now() < end, 'it did not happen');
};

async function read(stream: Stream): Promise<Uint8Array[]> {
  const chunks: Uint8Array[] = [];
  for (let c = await stream.read(); c; c = await stream.read()) chunks.push(c);
  return chunks;
}
const size = (chunks: Uint8Array[]): number => chunks.reduce((n, c) => n + c.byteLength, 0);

test('a connection works across two devices, several windows of data included', async (t) => {
  const { client, server, here, there, largest } = devices(t);
  server.listen(1, (c, from) => {
    const s = new Stream(c);
    void read(s).then(async (chunks) => {
      for (const c of chunks) await s.write(c);
      await s.write(json(from));
      s.close();
    });
  });
  const s = new Stream(await client.dial('server', 1));
  const sent = new Uint8Array(3 * WINDOW + 7).map((_, i) => i * 31);
  await s.write(sent);
  s.closeWrite();
  const back = Buffer.concat(await read(s));
  assert.equal(size([back]), sent.byteLength + '"client"'.length);
  assert.ok(back.subarray(0, sent.byteLength).equals(sent), 'the same bytes in the same order');
  assert.ok(largest() <= MAX_FRAME);
  s.close();
  await until(() => here.size + there.size === 0);
});

test('a refusal crosses, and leaves nothing behind', async (t) => {
  const { client, here, there } = devices(t);
  await assert.rejects(client.dial('server', 9), /connection refused/);
  await until(() => here.size + there.size === 0);
});

test('many connections share the channel without mixing', async (t) => {
  const { client, server } = devices(t);
  server.listen(1, (c) => {
    const s = new Stream(c);
    void read(s).then(async (chunks) => {
      for (const c of chunks) await s.write(c);
      s.close();
    });
  });
  const echoes = await Promise.all(
    Array.from({ length: 50 }, async (_, i) => {
      const s = new Stream(await client.dial('server', 1));
      await s.write(new Uint8Array(10_000).fill(i));
      s.closeWrite();
      const back = Buffer.concat(await read(s));
      s.close();
      return back.byteLength === 10_000 && back.every((b) => b === i);
    }),
  );
  assert.ok(echoes.every(Boolean));
});

test('what a pod sent before it died still arrives, and then the connection is gone', async (t) => {
  const { client, server, here, there } = devices(t);
  server.listen(1, (c) => {
    for (let i = 0; i < 500; i++) c.send(new Uint8Array(100));
    there.endAll('client');
  });
  const conn = await client.dial('server', 1);
  const events: (number | string)[] = [];
  conn.bind((b) => events.push(b.byteLength), () => {}, (reset) => events.push(reset ? 'reset' : 'end'));
  client.handle({ t: 'reset', id: 'client/1' });
  here.end('client', 'client/1');
  await until(() => events.includes('reset'));
  assert.equal(events.length, 501);
  await until(() => here.size + there.size === 0);
});

test('two pods of one device talk to each other through the other device', async (t) => {
  const { port1, port2 } = new MessageChannel();
  const pods = new Map<string, Network>();
  const cluster: Mux = new Mux({
    side: 'kernel',
    send: (f) => port1.postMessage(f, [f.buffer]),
    control: ({ id, port }, via) => via && cluster.tell({ t: 'conn', pod: 'server', id: String(id), port, from: 'client' }, via),
  });
  const device: Mux = new Mux({
    side: 'node',
    send: (f) => port2.postMessage(f, [f.buffer]),
    control: (c, via) => pods.get(String(c.pod))?.handle({ ...c, via } as KernelToNet),
  });
  port1.onmessage = ({ data }) => cluster.receive(data);
  port2.onmessage = ({ data }) => device.receive(data);
  t.after(() => {
    cluster.close();
    device.close();
    port1.close();
  });
  const client = new Network('client', (m) => {
    if (m.t === 'dial') device.tell({ t: 'dial', pod: 'client', id: m.id, port: m.port }, m.via);
  });
  const server = new Network('server', () => {});
  pods.set('client', client).set('server', server);
  server.listen(1, (c) => {
    const s = new Stream(c);
    void read(s).then(async (chunks) => {
      for (const c of chunks) await s.write(c);
      s.close();
    });
  });
  const talk = async (): Promise<number> => {
    const s = new Stream(await client.dial('server', 1));
    await s.write(new Uint8Array(3 * WINDOW));
    s.closeWrite();
    const got = size(await read(s));
    s.close();
    return got;
  };
  assert.equal(await talk(), 3 * WINDOW);
  await until(() => cluster.size + device.size === 0);

  // Each pod holds one half, and only what is said about that pod ends it.
  server.listen(2, () => {});
  await client.dial('server', 2);
  device.end('another', 'client/2');
  device.end('client', 'client/2');
  await until(() => device.size < 2);
  assert.equal(device.size, 1);
  device.end('server', 'client/2');
  await until(() => device.size === 0);
});

test('a cluster cannot open two connections with one name, whoever has that name here', () => {
  const ports: MessagePort[] = [];
  const device = new Mux({ side: 'node', send: () => {}, control: (_, via) => void (via && ports.push(via)) });
  const { port1, port2 } = new MessageChannel();
  device.tell({ t: 'dial', pod: 'p', id: 'p/1' }, port2);
  const conn = json({ t: 'conn', pod: 'q', id: 'p/1' });
  device.receive(frame(0, 2, conn));
  assert.equal(ports.length, 1);
  assert.throws(() => device.receive(frame(0, 4, conn)), Violation);
  device.close();
  for (const p of [port1, ...ports]) p.close();
});

test('a frame that a correct peer never sends is a violation', () => {
  const dial = json({ t: 'dial', pod: 'p', id: 'p/1' });
  const open = frame(0, 1, dial);
  const wrong: [string, unknown[]][] = [
    ['not bytes', ['hello']],
    ['a frame without a head', [new Uint8Array(4)]],
    ['a frame that is too large', [new Uint8Array(MAX_FRAME + 1)]],
    ['a kind that does not exist', [open, frame(9, 1)]],
    ['control that is not JSON', [frame(0, 0, new Uint8Array([123]))]],
    ['control that is not text', [frame(0, 0, new Uint8Array([255, 254]))]],
    ['control that is not an object', [frame(0, 0, json([1]))]],
    ['data for a connection that nobody opened', [frame(1, 1, new Uint8Array(1))]],
    ['data for a connection that only this side can open', [frame(1, 2, new Uint8Array(1))]],
    ['a connection with a number of this side', [frame(0, 2, dial)]],
    ['a connection opened twice', [open, open]],
    ['a name taken twice', [open, frame(0, 3, dial)]],
    ['a connection without a name', [frame(0, 1, json({ t: 'dial', pod: 'p' }))]],
    ['data with nothing in it', [open, frame(1, 1)]],
    ['more than the window', [open, ...Array.from({ length: 33 }, () => frame(1, 1, new Uint8Array(32 << 10)))]],
    ['data after the end', [open, frame(4, 1), frame(1, 1, new Uint8Array(1))]],
    ['two ends', [open, frame(4, 1), frame(4, 1)]],
    ['credit for nothing', [open, frame(2, 1, word(1))]],
    ['credit that says nothing', [open, frame(2, 1)]],
    ['an answer to its own question', [open, frame(3, 1)]],
    ['a refusal of its own question', [open, frame(6, 1)]],
  ];
  for (const [what, frames] of wrong) {
    const ports: MessagePort[] = [];
    const mux = new Mux({ side: 'kernel', send: () => {}, control: (_, via) => void (via && ports.push(via)) });
    const last = frames.pop();
    for (const f of frames) mux.receive(f);
    assert.throws(() => mux.receive(last), Violation, what);
    mux.close();
    for (const p of ports) p.close();
  }
});

test('a connection that this side opened has its own rules', () => {
  for (const [what, frames] of [
    ['data before the answer', [frame(1, 2, new Uint8Array(1))]],
    ['an end before the answer', [frame(4, 2)]],
    ['two answers', [frame(3, 2), frame(3, 2)]],
    ['a refusal after the answer', [frame(3, 2), frame(6, 2)]],
  ] as const) {
    const mux = new Mux({ side: 'kernel', send: () => {}, control: () => {} });
    const { port1, port2 } = new MessageChannel();
    mux.tell({ t: 'conn', pod: 'p', id: 'x/1' }, port2);
    for (const f of frames.slice(0, -1)) mux.receive(f);
    assert.throws(() => mux.receive(frames.at(-1)), Violation, what);
    mux.close();
    port1.close();
  }
});

test('too many connections or messages are a violation', () => {
  const mux = (): Mux => new Mux({ side: 'kernel', send: () => {}, control: (_, via) => via?.close() });
  const crowded = mux();
  assert.throws(() => {
    for (let i = 0; i < 1_000; i++) crowded.receive(frame(0, 1 + 2 * i, json({ t: 'dial', pod: 'p', id: `p/${i}` })));
  }, /more than 128 connections/);
  crowded.close();
  const noisy = mux();
  assert.throws(() => {
    for (let i = 0; i < 100_000; i++) noisy.receive(frame(0, 0, json({ t: 'alive' })));
  }, /too many messages/);
});

test('a frame that was late is ignored', () => {
  let said = 0;
  const mux = new Mux({ side: 'kernel', send: () => said++, control: (_, via) => via?.close() });
  mux.receive(frame(0, 1, json({ t: 'dial', pod: 'p', id: 'p/1' })));
  mux.receive(frame(5, 1));
  assert.equal(mux.size, 0);
  mux.receive(frame(1, 1, new Uint8Array(10)));
  mux.receive(frame(2, 1, word(5)));
  mux.close();
  mux.receive('anything');
  mux.tell({ t: 'alive' });
  assert.equal(said, 0);
});
