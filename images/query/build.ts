// Downloads the DuckDB extensions at build time, so that nothing is fetched
// from the internet when a query runs. extensions.json pins the version, which
// must be the one of the npm package, and the hash of every file.
//
//   node build.ts <outdir>

import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdir, readFile, rename, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

interface Pins {
  repository: string;
  version: string;
  platform: string;
  sha256: Record<string, string>;
}

const [outdir] = process.argv.slice(2);
if (!outdir) throw new Error('usage: node build.ts <outdir>');
if (process.env['HTTPS_PROXY'] && !process.env['NODE_USE_ENV_PROXY']) {
  // Node reads this variable only when it starts.
  const again = spawnSync(process.execPath, process.argv.slice(1), { stdio: 'inherit', env: { ...process.env, NODE_USE_ENV_PROXY: '1' } });
  process.exit(again.status ?? 1);
}
const pins = JSON.parse(await readFile(new URL('extensions.json', import.meta.url), 'utf8')) as Pins;
const cache = new URL('../../build/cache/duckdb-extensions/', import.meta.url);
await mkdir(cache, { recursive: true });
await mkdir(outdir, { recursive: true });

const hash = (b: Uint8Array): string => createHash('sha256').update(b).digest('hex');

await Promise.all(
  Object.entries(pins.sha256).map(async ([name, want]) => {
    const kept = new URL(`${want}.wasm`, cache);
    let bytes = await readFile(kept).catch(() => null);
    if (!bytes || hash(bytes) !== want) {
      const url = `${pins.repository}/${pins.version}/${pins.platform}/${name}.duckdb_extension.wasm`;
      const res = await fetch(url);
      if (!res.ok) throw new Error(`${url}: ${res.status}`);
      bytes = Buffer.from(await res.arrayBuffer());
      if (hash(bytes) !== want) throw new Error(`${url}: sha256 is ${hash(bytes)}, not ${want}`);
      const part = new URL(`${want}.${process.pid}.part`, cache);
      await writeFile(part, bytes);
      await rename(part, kept);
    }
    await writeFile(join(outdir, `${name}.duckdb_extension.wasm`), bytes);
  }),
);
