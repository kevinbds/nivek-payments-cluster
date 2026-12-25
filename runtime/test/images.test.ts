// Downloads against a host that does not always have what the index says.

import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { joined } from '../src/images.ts';

const text = 'the first part, and the second one';
const cut = 16;
const file = {
  urls: ['http://host/images/a.0.bin?v=1', 'http://host/images/a.1.bin?v=1'],
  size: text.length,
  sha256: createHash('sha256').update(text).digest('hex'),
};

for (const [what, first, second, problem] of [
  ['what the build wrote', text.slice(0, cut), text.slice(cut), null],
  ['a file that was cut', text.slice(0, cut), text.slice(cut, -1), /^\/images\/a\.0\.bin: 33 bytes instead of 34\. If the site was updated, reload the page$/],
  ['a part more', text.slice(0, cut), text, /more than the 34 bytes of the build/],
  ['another version of the same size', text.slice(0, cut), text.slice(cut).replace('one', 'two'), /not the bytes of the build/],
  ['a page for a path it does not know', '<!doctype html>', '<!doctype html>', /30 bytes instead of 34/],
  ['nothing', text.slice(0, cut), null, /^\/images\/a\.1\.bin: 404$/],
] as const) {
  test(`a host that has ${what}`, async (t) => {
    const { mock } = t.mock.method(globalThis, 'fetch', async (url: string, _init?: RequestInit) => {
      const body = url === file.urls[0] ? first : second;
      return new Response(body, { status: body === null ? 404 : 200 });
    });
    const reading = new Response(joined(file)).text();
    if (problem) await assert.rejects(reading, (err: Error) => problem.test(err.message));
    else assert.equal(await reading, text);
    const asked = [undefined, 'no-cache'].map((cache) => mock.calls.flatMap(({ arguments: [url, init] }) => (init?.cache === cache ? [url] : [])));
    // A wrong copy may come from the cache of the browser, which would give it again to the next try.
    const again = problem !== null && second !== null;
    assert.deepEqual(asked, [file.urls, again ? file.urls : []], 'each part is asked for once');
  });
}
