// Universes of internal/multiverse in the browser: the same histories as on
// Linux, with the double of Postgres and with the one of the cluster.

import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { after, before, describe, test } from 'node:test';
import type { Multiverse, Protections } from '../../runtime/src/multiverse.ts';
import { Browser, buildImages } from './harness.ts';

declare global {
  var multiverse: Multiverse;
}

const safe: Protections = { strategy: 'atomic', dedup: true, idempotency: true, outbox: true };
const withoutDedup = { ...safe, dedup: false };

describe('the multiverse', () => {
  let b: Browser;

  before(async () => {
    await buildImages(['multiverse', 'postgres']);
    b = await Browser.open();
    await b.page.evaluate(async () => {
      const program = '/cluster/multiverse.js';
      const { Multiverse } = (await import(program)) as typeof import('../../runtime/src/multiverse.ts');
      globalThis.multiverse = await Multiverse.open({ baseUrl: '/cluster/', workers: 2 });
    });
  });
  after(() => b?.close());

  const play = (protections: Protections, count: number) =>
    b.page.evaluate(
      async ({ protections, count }) => {
        const chunks: number[] = [];
        const played = await multiverse.play(protections, { count, onprogress: (c) => chunks.push(c.count) });
        return { ...played, chunks };
      },
      { protections, count },
    );

  test('gives the histories that the tests in Go wrote down', async () => {
    const written = JSON.parse(await readFile(path.join(import.meta.dirname, '../../internal/multiverse/testdata/fingerprints.json'), 'utf8')) as Record<string, string>;
    const all: [string, Protections][] = [
      ['atomic', safe],
      ['optimistic', { ...safe, strategy: 'optimistic' }],
      ['naive', { ...safe, strategy: 'naive' }],
      ['without idempotency', { ...safe, idempotency: false }],
      ['without outbox', { ...safe, outbox: false }],
    ];
    for (const [name, protections] of all) {
      const { fingerprint, chunks } = await play(protections, 40);
      assert.equal(fingerprint, written[name], name);
      assert.deepEqual(chunks, [10, 10, 10, 10]);
    }
  });

  test('finds a case, makes it small, and the Postgres of the cluster agrees', async () => {
    const { failures } = await play(withoutDedup, 60);
    const seed = failures[0]?.seed;
    assert.ok(seed !== undefined, 'nobody was charged twice');
    const { before, after, same } = await b.page.evaluate(
      async ({ withoutDedup, seed }) => {
        const shrunk = await multiverse.shrink(withoutDedup, seed);
        const told = await multiverse.tell(withoutDedup, shrunk.after.universe);
        return { ...shrunk, same: JSON.stringify(told) === JSON.stringify(shrunk.after) };
      },
      { withoutDedup, seed },
    );
    assert.ok(after.steps < before.steps);
    assert.equal(after.violations[0]?.kind, 'double_charge');
    assert.ok(same, 'the small universe told another history');
    assert.ok(after.trace?.some((s) => s.sql?.length && s.stack?.some((p) => p.file === 'internal/ledger/atomic.go')));

    const check = (protections: Protections) => b.page.evaluate(async ({ protections, universe }) => multiverse.check(protections, universe), { protections, universe: after.universe });
    const broken = await check(withoutDedup);
    assert.ok(broken.compared > 10, `only ${broken.compared} answers`);
    assert.equal(broken.report.ok, false);
    assert.equal(broken.report.double_postings, 1);
    const fine = await check(safe);
    assert.deepEqual([fine.report.ok, fine.violations], [true, []]);
  });

  test('tells a history in the middle of a long search', async () => {
    const order = await b.page.evaluate(async (protections) => {
      const order: string[] = [];
      const search = multiverse.play(protections, { count: 300 }).then(() => order.push('search'));
      const universe = { seed: 1, orders: [{ key: 'order-1', customer: 'ana', merchant: 'coffee-shop', amount: 2590 }], faults: [] };
      const { trace, violations } = await multiverse.tell(protections, universe);
      order.push(`${trace?.findLast((s) => s.state)?.state?.balances['customer:ana:BRL']}, ${violations.length} violations`);
      await search;
      return order;
    }, safe);
    assert.deepEqual(order, ['7410, 0 violations', 'search']);
  });

  test('can be given up', async () => {
    const reason = await b.page.evaluate(async (protections) => {
      const gone = new AbortController();
      const playing = multiverse.play(protections, { count: 100_000, signal: gone.signal });
      gone.abort(new Error('enough'));
      const first = await playing.then(() => 'finished', String);
      const { steps } = await multiverse.play(protections, { count: 10 });
      const last = multiverse.play(protections, { count: 10 }).then(() => 'finished', String);
      multiverse.close(new Error('bye'));
      return [first, steps > 100, await last];
    }, safe);
    assert.deepEqual(reason, ['Error: enough', true, 'Error: bye']);
  });
});
