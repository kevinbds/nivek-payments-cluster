import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { test } from 'node:test';
import { PGlite } from '@electric-sql/pglite';

// A volume of one major version does not open with another, so this cannot be
// put right later without a migration of the data.
test('Postgres has the same major version in the browser and on Kubernetes', async () => {
  const manifest = await readFile(path.join(import.meta.dirname, '../deploy/base/postgres.yaml'), 'utf8');
  const db = await PGlite.create();
  try {
    const { rows } = await db.query('show server_version');
    assert.equal(/image: postgres:(\d+)/.exec(manifest)?.[1], parseInt(rows[0].server_version).toString());
  } finally {
    await db.close();
  }
});
