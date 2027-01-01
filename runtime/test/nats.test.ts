import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Nats } from '../src/nats.ts';
import type { PodConn } from '../src/types.ts';

type Handlers = Parameters<PodConn['bind']>;

/** The server side of a connection: what the client wrote, and a way to answer. */
function server() {
  let handlers: Handlers | undefined;
  let written = '';
  const conn: PodConn = {
    bind: (...h) => void (handlers = h),
    send: (b) => {
      written += Buffer.from(b).toString();
      handlers?.[1](b.byteLength);
    },
    credit: () => {},
    closeWrite: () => {},
    close: () => {},
  };
  return {
    conn,
    /** Everything since the last time. */
    async read(): Promise<string> {
      await new Promise((resolve) => setImmediate(resolve));
      const text = written;
      written = '';
      return text;
    },
    say: (text: string) => handlers?.[0](new Uint8Array(Buffer.from(text))),
    end: () => handlers?.[2](true),
  };
}

const text = (b: Uint8Array): string => Buffer.from(b).toString();

test('a request goes out with its headers and gets its answer, however the bytes are cut', async () => {
  const s = server();
  const nats = new Nats(s.conn);
  assert.match(await s.read(), /^CONNECT \{.*"no_responders":true.*\}\r\nSUB _INBOX\.page\.\* 1\r\n$/);
  const answer = nats.request('a.b', 'olá', { headers: { 'Nats-Msg-Id': '7' } });
  // The sizes count bytes, not characters.
  assert.equal(await s.read(), 'HPUB a.b _INBOX.page.1 28 32\r\nNATS/1.0\r\nNats-Msg-Id: 7\r\n\r\nolá\r\n');
  for (const c of 'INFO {}\r\nPING\r\nMSG _INBOX.page.1 1 4\r\nsim!\r\n') s.say(c);
  const reply = await answer;
  assert.deepEqual([reply.status, text(reply.data)], [200, 'sim!']);
  assert.equal(await s.read(), 'PONG\r\n');
});

test('a subject that nobody listens to answers 503 and no data', async () => {
  const s = server();
  const answer = new Nats(s.conn).request('nobody');
  await s.read();
  s.say('HMSG _INBOX.page.1 1 16 16\r\nNATS/1.0 503\r\n\r\n\r\n');
  const reply = await answer;
  assert.deepEqual([reply.status, reply.data.byteLength], [503, 0]);
});

test('a batch ends with a status, which is only kept when it is an error', async () => {
  const s = server();
  const nats = new Nats(s.conn);
  const message = (inbox: number, n: number) => {
    const head = `NATS/1.0\r\nNats-Sequence: ${n}\r\n\r\n`;
    return `HMSG _INBOX.page.${inbox} 1 ${head.length} ${head.length + 1}\r\n${head}${n}\r\n`;
  };
  const status = (inbox: number, line: string) => `HMSG _INBOX.page.${inbox} 1 ${line.length + 13} ${line.length + 13}\r\nNATS/1.0 ${line}\r\n\r\n\r\n`;
  const two = nats.requestMany('get');
  const none = nats.requestMany('get');
  await s.read();
  s.say(message(1, 1) + status(2, '404 Message Not Found') + message(1, 2) + status(1, '204 EOB'));
  assert.deepEqual((await two).map((r) => [r.headers['nats-sequence'], text(r.data)]), [['1', '1'], ['2', '2']]);
  assert.deepEqual((await none).map((r) => [r.status, r.reason]), [[404, 'Message Not Found']]);
});

test('without an answer a request ends by itself, and one that comes late is dropped', async () => {
  const s = server();
  const nats = new Nats(s.conn);
  await assert.rejects(nats.request('slow', '', { timeoutMs: 10 }), { name: 'TimeoutError' });
  s.say('MSG _INBOX.page.1 1 1\r\nx\r\n');
  const next = nats.request('fast');
  await s.read();
  s.say('MSG _INBOX.page.2 1 1\r\ny\r\n');
  assert.equal(text((await next).data), 'y');
});

test('everything that waits fails when the connection breaks', async () => {
  const s = server();
  const nats = new Nats(s.conn);
  const waiting = nats.request('a');
  await s.read();
  s.end();
  await assert.rejects(waiting, { name: 'ConnReset' });
  assert.equal(nats.broken, true);
  await assert.rejects(nats.request('b'), { name: 'ConnReset' });
});

test('nothing in a subject or in a header can start another command', async () => {
  const nats = new Nats(server().conn);
  await assert.rejects(nats.request('a b'), TypeError);
  await assert.rejects(nats.request('a\r\nPUB b 0'), TypeError);
  await assert.rejects(nats.request('a', '', { headers: { 'x-y': '1\r\nz: 2' } }), TypeError);
});
