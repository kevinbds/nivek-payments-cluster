// Makes the data directory that new volumes start from, already through initdb.
//
//   node images/postgres/build.ts <output directory>

import { mkdir, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';
import { PGlite } from '@electric-sql/pglite';
import { MemoryDevice } from '../../runtime/src/memory.ts';
import { Volume } from '../../runtime/src/volume.ts';
import { Engine } from './engine.ts';
import { PgData, type Seed } from './pgdata.ts';

export async function initdb(): Promise<{ seed: Seed; blob: Uint8Array }> {
  const first = new PgData(Volume.memory(new MemoryDevice()));
  // PGlite runs initdb in a scratch instance and copies the result to our files.
  const pg = await PGlite.create({ fs: first, initDbStartParams: ['--wal-segsize=1'], startParams: PGlite.defaultStartParams });
  // Nobody can connect to these two, and they are two thirds of the files.
  await pg.exec("update pg_database set datistemplate = false where datname like 'template%'");
  await pg.exec('drop database template0');
  await pg.exec('drop database template1');
  await pg.close();

  // A second start, with the settings of the image, leaves a log of the right size.
  const second = new PgData(Volume.memory(new MemoryDevice()));
  const { seed, blob } = first.export();
  second.create(seed, blob);
  const engine = await Engine.start(second);
  await engine.command('vacuum (freeze, analyze)');
  await engine.command('checkpoint');
  await engine.close();
  return second.export();
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const out = process.argv[2];
  if (!out) throw new Error('usage: node images/postgres/build.ts <output directory>');
  const { seed, blob } = await initdb();
  await mkdir(out, { recursive: true });
  await writeFile(path.join(out, 'seed.json'), JSON.stringify(seed));
  // Not named .gz: some web servers would unpack it on the way.
  await writeFile(path.join(out, 'seed.bin'), gzipSync(blob, { level: 9 }));
}
