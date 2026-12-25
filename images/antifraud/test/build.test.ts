// app.zip, as build.ts makes it. The wheel of nats-py comes from PyPI.

import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { promisify } from 'node:util';

const script = path.resolve(import.meta.dirname, '../build.ts');

test('the same input gives the same bytes, at any time and in any time zone', async (t) => {
  const zips = await Promise.all(
    ['America/Sao_Paulo', 'Asia/Tokyo'].map(async (TZ) => {
      const out = await mkdtemp(path.join(tmpdir(), 'antifraud-'));
      t.after(() => rm(out, { recursive: true }));
      await promisify(execFile)(process.execPath, ['--no-warnings', script, out], { env: { ...process.env, TZ } });
      return readFile(path.join(out, 'app.zip'));
    }),
  );
  assert.ok(zips[0]!.length > 100_000);
  assert.ok(zips[0]!.equals(zips[1]!));
});
