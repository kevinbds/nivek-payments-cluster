import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MemoryDevice } from '../../../runtime/src/memory.ts';
import { Volume } from '../../../runtime/src/volume.ts';
import { initdb } from '../build.ts';
import { Engine } from '../engine.ts';
import { Maintenance } from '../maintenance.ts';
import { PgData } from '../pgdata.ts';
import { Pooler } from '../pooler.ts';
import { Client } from './client.ts';

/** Updates the same rows until the log has `mebibytes` more. Returns the bytes in use at the end. */
async function churn(maintained: boolean, mebibytes: number): Promise<number> {
  const { seed, blob } = await image;
  const data = new PgData(Volume.memory(new MemoryDevice()));
  data.create(seed, blob);
  const engine = await Engine.start(data);
  const pooler = new Pooler(engine, data);
  const maintenance = new Maintenance(engine, data, pooler, { walBytes: 4 << 20, vacuumMs: 0 });
  const client = await Client.connect(pooler);
  await client.query("create table hot as select id, repeat('x', 500) as note from generate_series(1, 200) id");
  for (const end = data.stats.walBytes + (mebibytes << 20); data.stats.walBytes < end; ) {
    const a = await client.query("update hot set note = md5(note) || repeat('y', 470)");
    assert.equal(a.code, undefined);
    if (maintained) await maintenance.run();
  }
  if (maintained) assert.ok(maintenance.stats.checkpoints > 2 && maintenance.stats.vacuums > 2, JSON.stringify(maintenance.stats));
  assert.deepEqual((await client.query('select count(*) from hot')).rows, [['200']]);
  await pooler.close();
  await engine.close();
  return data.usedBytes();
}

const image = initdb();

test('the disk stops growing, and without maintenance it does not', async () => {
  const [short, long] = [await churn(true, 15), await churn(true, 45)];
  assert.ok(long < short * 1.3, `${short} bytes, then ${long}`);
  const without = await churn(false, 45);
  assert.ok(without > long * 1.5, `${without} bytes without maintenance, ${long} with it`);
});

test('a table that cannot be analyzed does not stop the others', async () => {
  const { seed, blob } = await image;
  const data = new PgData(Volume.memory(new MemoryDevice()));
  data.create(seed, blob);
  const engine = await Engine.start(data);
  const pooler = new Pooler(engine, data);
  const maintenance = new Maintenance(engine, data, pooler, { vacuumMs: 0 });
  for (const name of ['first', 'broken', 'last']) await engine.command(`create table ${name} as select i from generate_series(1, 2000) i`);
  await engine.command("create function f(i int) returns int immutable language plpgsql as 'begin return i; end'; create index on broken (f(i))");
  await engine.command("create or replace function f(i int) returns int immutable language plpgsql as $$ begin raise 'no f anymore'; end $$");
  await assert.rejects(maintenance.run(), /public\.broken: no f anymore$/);
  const analyzed = await engine.command("select relname from pg_stat_user_tables where last_vacuum is not null and last_analyze is not null order by 1");
  assert.deepEqual(analyzed, [['first'], ['last']]);
  await pooler.close();
  await engine.close();
});
