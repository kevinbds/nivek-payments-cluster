// One long run of transactions. At chosen moments we copy what the disk would
// hold after a kill and after a power cut; later Postgres starts from each
// copy and must find every acknowledged transaction, whole.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MemoryDevice } from '../../../runtime/src/memory.ts';
import { type Files, Volume } from '../../../runtime/src/volume.ts';
import { initdb } from '../build.ts';
import { Engine, EngineCrash } from '../engine.ts';
import { ordered } from '../ordered.ts';
import { PgData } from '../pgdata.ts';
import { message } from '../protocol.ts';
import { FaultyFiles, randomFrom } from './faulty.ts';

const POINTS = Number(process.env['CRASH_POINTS'] ?? 12);
const image = initdb();

interface Crash {
  at: string;
  files: Files;
  acknowledged: number;
}

async function crashes(between: (random: () => number) => number): Promise<Crash[]> {
  const { seed, blob } = await image;
  const random = randomFrom(Number(process.env['CRASH_SEED'] ?? 1));
  const found: Crash[] = [];
  let acknowledged = 0;
  let calls = 0;
  let next = Infinity;
  const files = new FaultyFiles(() => {
    if (++calls < next || found.length >= POINTS * 2) return;
    next = calls + between(random);
    found.push({ at: `kill before call ${calls}`, files: files.afterKill(), acknowledged });
    found.push({ at: `power cut before call ${calls}`, files: files.afterPowerCut(random), acknowledged });
  });
  const data = new PgData(Volume.mount(ordered(files)));
  data.create(seed, blob);
  // The smallest cache makes Postgres write pages of open transactions, too.
  const engine = await Engine.start(data, undefined, { shared_buffers: '512kB' });
  await engine.command('create table payment(id int primary key, note text); create table entry(payment int, line int, note text); create index on entry(payment)');
  next = calls + 5;
  for (let id = 1; found.length < POINTS * 2; ) {
    // Several commits for each flush, as the pooler does.
    data.deferred = true;
    for (let i = 0; i < 1 + (id % 4); i++, id++) {
      await engine.command(`begin; insert into payment values (${id}, repeat('p', ${(id * 37) % 900}));
        insert into entry select ${id}, g, repeat('e', ${(id * 101) % 1500}) from generate_series(1, 3) g;
        update payment set note = 'seen' where id = ${id} - 5; commit`);
      if (id % 9 === 0) await engine.command('create table scratch as select g from generate_series(1, 5000) g; drop table scratch');
      if (id % 23 === 0) await engine.command('vacuum payment');
      if (id % 31 === 0) await engine.command('checkpoint');
    }
    data.settle();
    acknowledged = id - 1;
  }
  await engine.close();
  return found;
}

async function survives(crash: Crash): Promise<void> {
  const volume = Volume.mount(ordered(crash.files));
  volume.check();
  const engine = await Engine.start(new PgData(volume));
  const [row] = await engine.command('select count(*), coalesce(max(id), 0), (select count(*) from entry) from payment');
  const [count = 0, max = 0, entries] = (row ?? []).map(Number);
  assert.equal(count, max, 'a transaction in the middle is missing');
  assert.equal(entries, count * 3, 'a transaction is incomplete');
  assert.ok(max >= crash.acknowledged, `lost ${crash.acknowledged - max} acknowledged transactions`);
  const [byIndex] = await engine.command('set enable_seqscan = off; select count(*) from entry where payment > 0');
  assert.equal(Number(byIndex?.[0]), entries);
  await engine.command("insert into payment values (0, 'alive')");
  await engine.command('vacuum');
  await engine.close();
}

test('acknowledged commits survive', { timeout: 600_000 }, async (t) => {
  const found = await crashes((random) => 1 + Math.floor(random() * 60));
  for (const crash of found) await t.test(crash.at, () => survives(crash));
});

test('a first boot that was interrupted starts over', async () => {
  const { seed, blob } = await image;
  const copies: Files[] = [];
  let calls = 0;
  const files = new FaultyFiles(() => {
    if (++calls % 97 === 0) copies.push(files.afterKill());
  });
  new PgData(Volume.mount(ordered(files))).create(seed, blob);
  assert.ok(copies.length > 5);
  for (const copy of copies) {
    const data = new PgData(Volume.mount(ordered(copy)));
    if (!data.exists) data.create(seed, blob);
    const engine = await Engine.start(data);
    assert.deepEqual(await engine.command('select 1 from pg_database'), [['1']]);
    await engine.close();
  }
});

test('a flush that fails once is an error, and the last one', async () => {
  const { seed, blob } = await image;
  let failing = false;
  const files = new FaultyFiles((call) => {
    if (!failing || call !== 'flush') return;
    failing = false;
    throw new DOMException('no room for a moment', 'QuotaExceededError');
  });
  const data = new PgData(Volume.mount(ordered(files)));
  data.create(seed, blob);
  const engine = await Engine.start(data, undefined, { shared_buffers: '512kB' });
  // Larger than the cache, so the update writes pages, and each one waits for the log.
  await engine.command("create table big as select g as id, 0 as v, repeat('x', 100) as note from generate_series(1, 5000) g");
  await engine.command('checkpoint');
  data.deferred = true;
  failing = true;
  await assert.rejects(engine.command('update big set v = 1'), /No space left on device/);
  assert.equal(failing, false);
  for (let i = 0; i < 2; i++) assert.throws(() => data.settle(), /no room for a moment/);

  const left = files.afterKill();
  await engine.close();
  const next = await Engine.start(new PgData(Volume.mount(ordered(left))));
  assert.deepEqual(await next.command('select v, count(*) from big group by v'), [['0', '5000']]);
  await next.close();
});

test('a crash is reported with its cause and the last words of Postgres', async () => {
  const { seed, blob } = await image;
  const data = new PgData(Volume.memory(new MemoryDevice()));
  data.create(seed, blob);
  const engine = await Engine.start(data);
  await assert.rejects(engine.command('select nope'), /column "nope" does not exist/);
  // Postgres ends its process when a Sync is this long.
  const crash = new EngineCrash('Program terminated with exit(99); LOG:  invalid message length');
  await assert.rejects(engine.run(message('S', new Uint8Array(10_001))), { name: crash.name, message: crash.message });
  await engine.close();

  // Also when it cannot even start.
  data.truncate('/global/pg_control');
  await assert.rejects(Engine.start(data), { name: 'EngineCrash', message: /global\/pg_control/ });
});
