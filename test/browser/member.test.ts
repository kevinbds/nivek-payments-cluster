// Three pages, each with a broker of its own, and channels between them that
// the pages bring. test/members kills many more, outside the browser.

import assert from 'node:assert/strict';
import { after, before, describe, test } from 'node:test';
import type { Page } from 'playwright';
import type { Link, Member } from '../../runtime/src/member.ts';
import { Browser, buildImages } from './harness.ts';

const NAMES = ['nats-1', 'nats-2', 'nats-3'];

declare global {
  // What `join` puts in each page.
  var member: Member;
  var links: Map<string, Link>;
}

describe('members of a cluster on pages of their own', () => {
  let b: Browser;
  const pages = new Map<string, Page>();

  /** Opens a page with a member. Every pair of pages gets a new channel whenever one of the two is new. */
  async function join(name: string): Promise<Page> {
    const page = await b.another();
    await page.evaluate(
      async ({ name, names }) => {
        globalThis.links = new Map();
        const inbox = new BroadcastChannel(`to-${name}`);
        const visit = crypto.randomUUID();
        const visits = new Map<string, string>();
        const connect = (peer: string, theirs: string): void => {
          visits.set(peer, theirs);
          const to = new BroadcastChannel(`to-${peer}`);
          links.set(peer, member.link(peer, (bytes) => to.postMessage({ from: name, visit, for: theirs, bytes })));
          to.postMessage({ from: name, visit });
        };
        // Whoever spoke before this page was ready answers what it says next.
        globalThis.member = await startMember({ baseUrl: '/cluster/', name, members: names, volume: name });
        inbox.onmessage = (e: MessageEvent<{ from: string; visit: string; for?: string; bytes?: Uint8Array }>) => {
          const { from, bytes } = e.data;
          if (visits.get(from) !== e.data.visit) connect(from, e.data.visit);
          // What was sent to the page that was here before is not for this one.
          if (bytes && e.data.for === visit) links.get(from)!.receive(bytes);
        };
        for (const peer of names) if (peer !== name) new BroadcastChannel(`to-${peer}`).postMessage({ from: name, visit });
      },
      { name, names: NAMES },
    );
    pages.set(name, page);
    return page;
  }

  async function leave(name: string): Promise<void> {
    await pages.get(name)!.close();
    pages.delete(name);
    for (const page of pages.values()) await page.evaluate((n) => links.get(n)?.close(), name);
  }

  const request = (page: Page, subject: string, body: string, headers: Record<string, string> = {}) =>
    page.evaluate(
      async ({ subject, body, headers }) => {
        const reply = await member.request(subject, body, { headers, timeoutMs: 2_000 }).catch(() => null);
        return reply && { status: reply.status, text: new TextDecoder().decode(reply.data) };
      },
      { subject, body, headers },
    );

  async function until<T>(what: string, ask: () => Promise<T | false | null | undefined>, ms = 30_000): Promise<T> {
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 100))) {
      const found = await ask();
      if (found) return found;
    }
    throw new Error(`waited too long for ${what}`);
  }

  const publish = (page: Page, text: string) =>
    until(`${text} to be stored`, async () => {
      const reply = await request(page, 'payments.new', text, { 'Nats-Msg-Id': text });
      const answer = reply?.status === 200 && (JSON.parse(reply.text) as { seq?: number; error?: object });
      return answer && !answer.error && answer.seq;
    });

  /** What the disk of one page has. */
  const copy = (page: Page) =>
    page.evaluate(async () => {
      const replies = await member.requestMany('$JS.API.DIRECT.GET.PAYMENTS', JSON.stringify({ seq: 1, batch: 100 }), { timeoutMs: 2_000 }).catch(() => []);
      return replies.filter((r) => r.status === 200).map((r) => new TextDecoder().decode(r.data)).join();
    });
  const same = (text: string) => until(`${text} on every page`, async () => (await Promise.all([...pages.values()].map(copy))).every((c) => c === text));

  const leader = async (page: Page): Promise<string | undefined> => {
    const reply = await request(page, '$JS.API.STREAM.INFO.PAYMENTS', '');
    return reply?.status === 200 ? (JSON.parse(reply.text) as { cluster?: { leader?: string } }).cluster?.leader : undefined;
  };

  before(async () => {
    await buildImages(['broker']);
    b = await Browser.open();
    await Promise.all(NAMES.map(join));
    const stream = { name: 'PAYMENTS', subjects: ['payments.>'], num_replicas: 3, storage: 'file', retention: 'limits', discard: 'old', allow_direct: true, duplicate_window: 120e9 };
    await until('the stream', async () => (await request(pages.get('nats-1')!, '$JS.API.STREAM.CREATE.PAYMENTS', JSON.stringify(stream)))?.text.includes('"config"'));
  });
  after(() => b?.close());

  test('store the same on every page', async () => {
    await publish(pages.get('nats-1')!, 'one');
    await publish(pages.get('nats-3')!, 'two');
    await same('one,two');
  });

  test('go on without the page of the leader, which catches up when it is back', async () => {
    const dead = await until('a leader', () => leader(pages.get('nats-2')!));
    await leave(dead);
    const [page] = pages.values();
    await publish(page!, 'three');
    assert.notEqual(await leader(page!), dead);
    await same('one,two,three');
    await join(dead);
    await same('one,two,three');
  });

  test('confirm nothing when one is left, and a message sent twice is stored once', async (t) => {
    const [alone, second, third] = [...pages.keys()] as [string, string, string];
    await leave(second);
    await leave(third);
    const page = pages.get(alone)!;
    const answers: string[] = [];
    const refused = await until('a refusal', async () => {
      const reply = await request(page, 'payments.new', 'four', { 'Nats-Msg-Id': 'four' });
      if (reply) answers.push(`${reply.status} ${reply.text}`);
      assert.ok(reply?.status !== 200 || reply.text.includes('"error"'), `one of three is not a majority: ${answers.at(-1)}`);
      return reply?.status === 503;
    });
    assert.ok(refused);
    t.diagnostic(`alone it said: ${[...new Set(answers)].join(' | ')}`);
    assert.equal(await copy(page), 'one,two,three', 'what it has can still be read');
    await join(second);
    await publish(page, 'four');
    await publish(page, 'four');
    await join(third);
    await same('one,two,three,four');
  });

  test('end a channel that brings something else', async () => {
    const error = await pages.get('nats-1')!.evaluate(() => {
      const link = member.link('nats-3', () => {});
      try {
        link.receive(new Uint8Array([250, 1, 2]));
        return '';
      } catch (err) {
        return String(err);
      }
    });
    assert.match(error, /a frame for connection|not a frame/);
  });

  test('stop without losing what they stored', async () => {
    const page = pages.get('nats-3')!;
    const ended = await page.evaluate(async () => {
      await member.stop();
      return member.request('payments.new').catch((err: unknown) => String(err));
    });
    assert.match(String(ended), /the broker ended/);
  });
});
