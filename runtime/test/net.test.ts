// Two participants joined by a kernel that only passes messages on, so a test
// can decide what the kernel says and when.

import assert from 'node:assert/strict';
import { test, type TestContext } from 'node:test';
import { Network } from '../src/net.ts';
import type { KernelToNet, NetToKernel } from '../src/protocol.ts';
import { Stream } from '../src/stream.ts';
import type { PodConn } from '../src/types.ts';

type Event = number | 'end' | 'reset';

function pair(t: TestContext) {
  const said: NetToKernel[] = [];
  const ports: MessagePort[] = [];
  /** A pod in a busy loop: messages wait here. */
  const frozen: KernelToNet[] = [];
  let busy = false;
  const client: Network = new Network('client', (m) => {
    said.push(m);
    if (m.t !== 'dial') return;
    ports.push(m.via);
    const conn: KernelToNet = { t: 'conn', id: m.id, port: m.port, from: 'client', via: m.via };
    if (busy) frozen.push(conn);
    else server.handle(conn);
  });
  const server = new Network('server', () => {});
  t.after(() => {
    client.close();
    server.close();
    for (const p of ports) p.close();
  });
  return {
    client,
    server,
    said,
    ports,
    freeze: () => (busy = true),
    thaw: () => {
      busy = false;
      for (const m of frozen.splice(0)) server.handle(m);
    },
  };
}

/** Records what a connection delivers. */
function record(conn: PodConn): { events: Event[]; until(done: (e: Event[]) => boolean): Promise<void> } {
  const events: Event[] = [];
  let check = (): void => {};
  const add = (e: Event): void => {
    events.push(e);
    check();
  };
  conn.bind((b) => add(b.byteLength), () => {}, (reset) => add(reset ? 'reset' : 'end'));
  return {
    events,
    until: (done) =>
      new Promise((resolve) => {
        check = () => void (done(events) && resolve());
        check();
      }),
  };
}

const settled = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 100));

for (const channel of ['stays open', 'closes'] as const) {
  test(`a reset waits for the data sent before the death, when the channel ${channel}`, async (t) => {
    const { client, server, said, ports } = pair(t);
    server.listen(1, (c) => {
      for (let i = 0; i < 3000; i++) c.send(new Uint8Array(100));
    });
    const conn = await client.dial('server', 1);
    const seen = record(conn);
    // The word of the kernel gets here first. Not every browser says that the channel closed.
    client.handle({ t: 'reset', id: 'client/1' });
    if (channel === 'closes') ports[0]?.close();
    await seen.until((e) => e.includes('reset'));
    assert.equal(seen.events.length, 3001);
    assert.equal(seen.events.at(-1), 'reset');
    assert.deepEqual(said.map((m) => m.t), ['dial', 'closed'], 'only the program still holds the connection');
  });
}

test('nothing comes after a reset', async (t) => {
  const { client, server } = pair(t);
  let far: PodConn | undefined;
  server.listen(1, (c) => (far = c));
  const conn = await client.dial('server', 1);
  const seen = record(conn);
  client.handle({ t: 'reset', id: 'client/1' });
  await seen.until((e) => e.includes('reset'));
  far?.send(new Uint8Array(5));
  far?.closeWrite();
  client.handle({ t: 'reset', id: 'client/1' });
  conn.send(new Uint8Array(1));
  await settled();
  assert.deepEqual(seen.events, ['reset']);
});

test('a dial to a pod that never answers ends, and leaves nothing behind', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { client, server, said, freeze, thaw } = pair(t);
  const accepted: ReturnType<typeof record>[] = [];
  server.listen(1, (c) => void accepted.push(record(c)));
  freeze();
  const dialing = client.dial('server', 1);
  const failed = assert.rejects(dialing, /connection timed out/);
  t.mock.timers.tick(10_000);
  await failed;
  assert.deepEqual(said.map((m) => m.t), ['dial', 'closed'], 'the kernel forgets the connection');
  t.mock.timers.reset();
  // The target wakes up later and finds a connection that ended.
  thaw();
  await accepted[0]?.until((e) => e.length > 0);
  assert.deepEqual(accepted[0]?.events, ['end']);
});

test('a dial that the target answered is not cut by the timeout', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const { client, server } = pair(t);
  server.listen(1, (c) => c.send(new Uint8Array(3)));
  const seen = record(await client.dial('server', 1));
  t.mock.timers.tick(20_000);
  await seen.until((e) => e.length > 0);
  assert.deepEqual(seen.events, [3]);
});

test('a dial fails when the target dies during the handshake', async (t) => {
  const { client, freeze } = pair(t);
  freeze();
  const dialing = client.dial('server', 1);
  client.handle({ t: 'reset', id: 'client/1' });
  await assert.rejects(dialing, /connection reset/);
});

test('credit travels in steps, and is complete before the end', async (t) => {
  const { client, server } = pair(t);
  const credits: number[] = [];
  let ended = (_reset: boolean): void => {};
  const end = new Promise<boolean>((resolve) => (ended = resolve));
  server.listen(1, (c) => {
    c.bind(() => {}, (n) => credits.push(n), ended);
    for (let i = 0; i < 100; i++) c.send(new Uint8Array(10_000));
  });
  const conn = await client.dial('server', 1);
  let read = 0;
  await new Promise<void>((resolve) => {
    conn.bind((b) => {
      conn.credit(b.byteLength);
      if ((read += b.byteLength) === 1_000_000) resolve();
    }, () => {}, () => {});
  });
  conn.close();
  assert.equal(await end, false, 'everything was read, so nothing was lost');
  assert.equal(credits.reduce((a, b) => a + b, 0), 1_000_000);
  assert.ok(credits.length <= 4, `${credits.length} messages for 100 reads`);
});

test('closing with data unread is a reset for the writer', async (t) => {
  const { client, server } = pair(t);
  server.listen(1, (c) => c.close());
  // The server closes before it can know about these bytes.
  const conn = await client.dial('server', 1);
  const seen = record(conn);
  conn.send(new Uint8Array(1));
  await seen.until((e) => e.length > 0);
  await settled();
  assert.deepEqual(seen.events, ['reset']);
});

test('a stream reads to the end even when a reset follows', async (t) => {
  const { client, server } = pair(t);
  server.listen(1, (c) => {
    c.send(new Uint8Array(3));
    c.closeWrite();
  });
  const stream = new Stream(await client.dial('server', 1));
  await new Promise<void>((resolve) => stream.onEnd(resolve));
  client.handle({ t: 'reset', id: 'client/1' });
  await settled();
  assert.equal((await stream.read())?.byteLength, 3);
  assert.equal(await stream.read(), null);
  assert.equal(await stream.read(), null);
  await assert.rejects(stream.write(new Uint8Array(1)), /connection reset by peer/);
  stream.close(); // From here on nobody can say that all of it was read.
  await assert.rejects(stream.read());
});

test('long transfers do not end in tiny messages', async () => {
  const size = 60_000;
  const writes = 300;
  const sent: number[] = [];
  let messages = 0;
  let oncredit = (_n: number): void => {};
  const stream = new Stream({
    bind: (_data, credit) => (oncredit = credit),
    send: (b) => {
      messages++;
      sent.push(b.byteLength);
    },
    credit: () => {},
    closeWrite: () => {},
    close: () => {},
  });
  // A reader that gives credit for half a chunk at a time, when the writer has nothing else to do.
  const reading = setInterval(() => {
    const n = Math.min(sent[0] ?? 0, 32 << 10);
    if (n === sent[0]) sent.shift();
    else sent[0] = (sent[0] ?? 0) - n;
    oncredit(n);
  }, 0);
  for (let i = 0; i < writes; i++) await stream.write(new Uint8Array(size));
  clearInterval(reading);
  assert.ok(messages <= 2 * writes, `${messages} messages for ${writes} writes`);
});
