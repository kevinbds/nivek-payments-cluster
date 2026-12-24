// The pooler in front of the real Postgres of the image, spoken to in raw
// protocol. The disk is in memory; crash.test.ts covers the durability.

import assert from 'node:assert/strict';
import { after, before, test } from 'node:test';
import { MemoryDevice } from '../../../runtime/src/memory.ts';
import { Volume } from '../../../runtime/src/volume.ts';
import { initdb } from '../build.ts';
import { Engine, EngineCrash } from '../engine.ts';
import { PgData } from '../pgdata.ts';
import { type Flushable, Pooler, type PoolerOptions, type Session } from '../pooler.ts';
import * as pg from '../protocol.ts';
import { Client, frame } from './client.ts';

let data: PgData;
let engine: Engine;
/** Every input Postgres got, for tests about what must not reach it. */
const seen: string[] = [];
const session: Session = {
  get parameters() {
    return engine.parameters;
  },
  run(input) {
    seen.push(Buffer.from(input).toString('latin1'));
    return engine.run(input);
  },
};

before(async () => {
  const { seed, blob } = await initdb();
  data = new PgData(Volume.memory(new MemoryDevice()));
  data.create(seed, blob);
  engine = await Engine.start(data);
  await engine.command('create table t(id int primary key, v int not null); create table account(id int primary key, balance int not null)');
});
after(() => engine.close());

/** The engine is shared, one pooler at a time: every test ends with nothing open. */
function pooler(options: Partial<PoolerOptions> = {}): Pooler {
  return new Pooler(session, data, options);
}

async function until(condition: () => boolean, what: string): Promise<void> {
  const deadline = performance.now() + 5000;
  while (!condition()) {
    if (performance.now() > deadline) assert.fail(`never happened: ${what}`);
    await new Promise((r) => setTimeout(r, 1));
  }
}

interface Metrics {
  clients: number;
  waiting: number;
  active: { pid: number; status: string } | null;
  transactions: number;
  rollbacksForced: number;
  refused: number;
}
const metrics = (p: Pooler): Metrics => p.metrics() as unknown as Metrics;

const special = (code: number, ...rest: number[]): Uint8Array => {
  const out = new Uint8Array(8 + rest.length * 4);
  const view = new DataView(out.buffer);
  [out.length, code, ...rest].forEach((n, i) => view.setInt32(i * 4, n));
  return out;
};

test('startup: refuses SSL and GSS encryption, then accepts', async () => {
  const p = pooler();
  const c = new Client(p);
  for (const code of [pg.SSL_REQUEST, pg.GSS_REQUEST]) {
    c.send(special(code));
    assert.deepEqual(await c.stream.read(), Uint8Array.of(0x4e));
  }
  c.send(pg.startup({ user: 'postgres', database: 'postgres', application_name: 'x' }));
  const hello = await c.answer();
  assert.ok(hello.log.includes('S application_name=x'), hello.log.join());
  assert.ok(hello.log.some((l) => l.startsWith('S server_version=')));
  assert.ok(hello.log.includes('S client_encoding=UTF8'));
  assert.equal(hello.status, 'I');
  assert.deepEqual((await c.query('select 1')).rows, [['1']]);
});

test('startup: errors have the code Postgres uses', async () => {
  const p = pooler();
  const cases: [Uint8Array, string][] = [
    [pg.startup({ user: 'postgres', database: 'shop' }), '3D000'],
    [pg.startup({ user: 'mallory', database: 'postgres' }), '28000'],
    [pg.startup({ database: 'postgres' }), '28000'],
    [pg.startup({ user: 'postgres', database: 'postgres', no_such_setting: '1' }), '42704'],
    [pg.startup({ user: 'postgres', database: 'postgres', options: 'nonsense' }), '42601'],
    [Uint8Array.of(0, 0, 0, 9, 0, 2, 0, 0, 0), '0A000'],
    [Uint8Array.of(0x47, 0x45, 0x54, 0x20, 0x2f, 0x20, 0x48, 0x54), '08P01'],
  ];
  for (const [bytes, code] of cases) {
    const c = new Client(p);
    c.send(bytes);
    const a = await c.answer();
    assert.equal(a.code, code, a.log.join());
    assert.equal(a.log.at(-1), 'closed');
    await c.served;
  }
  assert.equal(metrics(p).clients, 0);
  assert.equal(metrics(p).active, null);
});

test('startup: a newer minor version is negotiated down', async () => {
  const c = new Client(pooler());
  const hello = pg.startup({ user: 'postgres', database: 'postgres', '_pq_.new_thing': '1' });
  hello[7] = 2;
  c.send(hello);
  const first = await c.next();
  assert.equal(first?.type, 'v');
  assert.deepEqual([...(first?.body.subarray(0, 8) ?? [])], [0, 3, 0, 0, 0, 0, 0, 1]);
  assert.equal(pg.cstrings(first?.body.subarray(8) ?? new Uint8Array(), 1)[0], '_pq_.new_thing');
  assert.equal((await c.answer()).status, 'I');
});

test('messages split at every byte, and all in one chunk, give the same answers', async () => {
  const p = pooler();
  const input = pg.concat([
    pg.startup({ user: 'postgres', database: 'postgres' }),
    pg.query("select 'a;b' as x; select 2"),
    Client.extended('select $1::int + 1', '41'),
    pg.sync,
    pg.query('select nope'),
    Client.extended('select 3'),
    pg.sync,
  ]);
  const run = async (chunks: Uint8Array[]): Promise<string[]> => {
    const c = new Client(p);
    for (const chunk of chunks) c.send(chunk);
    const log: string[] = [];
    for (let i = 0; i < 5; i++) log.push(...(await c.answer()).log.filter((l) => !l.startsWith('S ')));
    c.send(frame('X'));
    await c.served;
    return log;
  };
  const whole = await run([input]);
  assert.deepEqual(whole.filter((l) => /^[DEZ]/.test(l)), ['Z I', 'D a;b', 'D 2', 'Z I', 'D 42', 'Z I', 'E ERROR 42703 column "nope" does not exist', 'Z I', 'D 3', 'Z I']);
  assert.deepEqual(await run(Array.from(input, (b) => Uint8Array.of(b))), whole);
});

test('a value and an answer larger than the credit window', async () => {
  const c = await Client.connect(pooler());
  const big = 'x'.repeat(3 << 20);
  const a = await c.exec('select $1::text', big);
  assert.equal(a.rows[0]?.[0]?.length, big.length);
});

test('a transaction keeps the session, and others wait for it', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  assert.equal((await a.query('begin')).status, 'T');
  await a.query('insert into t values (1, 10)');
  let answered = false;
  const waiting = b.query('select count(*) from t').then((r) => {
    answered = true;
    return r;
  });
  await until(() => metrics(p).waiting === 1, 'b waits');
  assert.equal(metrics(p).active?.pid, a.pid);
  await a.query('insert into t values (2, 20)');
  assert.equal(answered, false);
  await a.query('commit');
  assert.deepEqual((await waiting).rows, [['2']]);
});

test('a transaction opened together with its settings, as pgxx.InTx does', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  const trace = "select coalesce(current_setting('cluster.traceparent', true), ''), current_setting('transaction_isolation')";
  for (const end of ['commit', 'rollback']) {
    const begin = await a.query("begin isolation level serializable; set local cluster.traceparent = '00-ab-cd-01'");
    assert.deepEqual(begin.log, ['C BEGIN', 'C SET', 'Z T']);
    const waiting = b.query(trace);
    assert.deepEqual((await a.exec(trace)).rows, [['00-ab-cd-01', 'serializable']]);
    assert.equal((await a.query(end)).status, 'I');
    for (const after of [await waiting, await a.query(trace)]) assert.deepEqual(after.rows, [['', 'read committed']], end);
  }
});

test('waiting clients are served in order of arrival, one transaction each', async () => {
  const p = pooler();
  const holder = await Client.connect(p);
  await holder.query('begin');
  const clients = await Promise.all([1, 2, 3].map(() => Client.connect(p)));
  const order: number[] = [];
  const work = clients.map(async (c, i) => {
    for (let round = 0; round < 3; round++) {
      await c.query('select 1');
      order.push(i);
    }
  });
  await until(() => metrics(p).waiting === 3, 'all wait');
  await holder.query('commit');
  await Promise.all(work);
  // Nobody is served twice while another one waits.
  for (let i = 0; i < 9; i += 3) assert.deepEqual(new Set(order.slice(i, i + 3)), new Set([0, 1, 2]), order.join());
});

test('a client that dies in a transaction leaves nothing behind', async () => {
  const p = pooler();
  for (const how of ['close', 'reset', 'terminate'] as const) {
    const [a, b] = [await Client.connect(p), await Client.connect(p)];
    await a.query('begin');
    await a.query('insert into t values (100, 1)');
    const waiting = b.query('select count(*) from t where id = 100');
    if (how === 'terminate') a.send(frame('X'));
    else if (how === 'reset') a.conn.reset();
    else a.stream.close();
    assert.deepEqual((await waiting).rows, [['0']], how);
  }
  assert.equal(metrics(p).rollbacksForced, 3);
});

test('a pipeline that lost its client before Sync is not committed', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  // Flush asks for the answers so far, while the implicit transaction stays open.
  a.send(Client.extended('insert into t values (200, 1)'), frame('H'));
  assert.match((await a.answer('C')).log.at(-1) ?? '', /INSERT/);
  a.stream.close();
  assert.deepEqual((await b.query('select count(*) from t where id = 200')).rows, [['0']]);
  assert.equal(metrics(p).rollbacksForced, 1);
});

test('a client that idles in a transaction is rolled back and disconnected', async () => {
  const p = pooler({ idleInTransactionMs: 60 });
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await a.query('begin');
  await a.query('insert into t values (300, 1)');
  assert.deepEqual((await b.query('select count(*) from t where id = 300')).rows, [['0']]);
  const end = await a.answer();
  assert.deepEqual(end.log, ['E FATAL 25P03 terminating connection due to idle-in-transaction timeout', 'closed']);
});

test('a transaction that never ends is stopped even when it is busy', async () => {
  const p = pooler({ idleInTransactionMs: 1000, transactionMs: 80 });
  const a = await Client.connect(p);
  await a.query('begin');
  let last = await a.query('select 1');
  for (let i = 0; i < 10_000 && !last.code; i++) {
    last = await a.query('select 1');
    await new Promise((r) => setTimeout(r, 1));
  }
  assert.equal(last.code, '25P04', last.log.join());
});

test('nothing of a session reaches the next client', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await a.query('begin');
  await a.query("set search_path = pg_catalog; set work_mem = '3MB'");
  await a.query('create temp table secret(x int); insert into secret values (1)');
  await a.query('select pg_advisory_lock(42)');
  await a.query('commit');
  assert.deepEqual((await b.query("select current_setting('search_path'), current_setting('work_mem')")).rows, [['public', '2MB']]);
  assert.equal((await b.query('select * from secret')).code, '42P01');
  assert.deepEqual((await b.query("select count(*) from pg_locks where locktype = 'advisory'")).rows, [['0']]);
  // The unnamed statement of the first client must not run for the second.
  await a.exec("select 'mine'");
  b.send(pg.concat([frame('B', '\0\0', [0, 0], [0, 0], [0, 0]), frame('E', '\0', [0, 0, 0, 0]), pg.sync]));
  assert.equal((await b.answer()).code, '26000');
});

test('startup parameters hold in every transaction of their client only', async () => {
  const p = pooler();
  const a = await Client.connect(p, { application_name: 'ledger', options: "-c work_mem=4MB --search_path=pg_catalog,\\ public" });
  const b = await Client.connect(p, { application_name: 'api' });
  const show = "select current_setting('application_name'), current_setting('work_mem'), current_setting('search_path')";
  for (let i = 0; i < 2; i++) {
    assert.deepEqual((await a.query(show)).rows, [['ledger', '4MB', 'pg_catalog, public']]);
    assert.deepEqual((await b.query(show)).rows, [['api', '2MB', 'public']]);
  }
  // The client hears that its change is gone.
  await a.query('begin');
  assert.ok((await a.query("set application_name = 'other'")).log.includes('S application_name=other'));
  assert.deepEqual((await a.query('commit')).log, ['C COMMIT', 'S application_name=ledger', 'Z I']);
  assert.deepEqual((await a.query('select 1')).log, ['T', 'D 1', 'C SELECT 1', 'Z I']);
});

test('what would silently do nothing is refused before it runs', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  const refused = [
    'listen payments',
    'PREPARE q as select 1',
    'copy t from stdin',
    'select 1; /* ; */ copy t (id, v) from stdin with (format csv)',
    'set work_mem = 1000',
    'create temp table x(i int)',
    'select pg_advisory_lock(1)',
  ];
  for (const sql of refused) {
    seen.length = 0;
    const a = await c.query(sql);
    assert.equal(a.code, '0A000', `${sql}: ${a.log.join()}`);
    assert.equal(a.status, 'I');
    assert.deepEqual(seen, [], sql);
  }
  c.send(pg.concat([frame('P', 'named\0select 1\0', [0, 0]), pg.sync]));
  assert.deepEqual((await c.answer()).code, '0A000');
  const allowed = [
    "select 'listen; prepare x' as copy",
    'set transaction isolation level serializable',
    "begin; set local work_mem = '1MB'; commit",
    "set work_mem = '1MB'; select 1",
    'begin; select pg_advisory_xact_lock(1); commit',
    'copy (select 1) to stdout',
    'select $$;copy t from stdin$$',
  ];
  for (const sql of allowed) assert.equal((await c.query(sql)).code, undefined, sql);
});

test('a refusal inside a transaction aborts it, like any other error', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  await c.query('begin');
  await c.query('insert into t values (400, 1)');
  const a = await c.query('copy t from stdin');
  assert.deepEqual(a.log.map((l) => l.slice(0, 13)), ['E ERROR 0A000', 'Z E']);
  assert.equal((await c.query('select 1')).code, '25P02');
  assert.ok((await c.query('commit')).log.includes('C ROLLBACK'));
  assert.deepEqual((await c.query('select count(*) from t where id = 400')).rows, [['0']]);
});

test('after an error in a pipeline everything is skipped until Sync', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  c.send(frame('P', 'named\0select 1\0', [0, 0]), frame('H'));
  assert.equal((await c.answer('E')).code, '0A000');
  c.send(Client.extended('insert into t values (500, 1)'), pg.sync, pg.query('select count(*) from t where id = 500'));
  assert.deepEqual((await c.answer()).log, ['Z I']);
  assert.deepEqual((await c.answer()).rows, [['0']]);
});

test('COPY from the client in a disguise the pooler does not see fails cleanly', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  // The body of a function is a literal, which the pooler does not read.
  await c.query("create or replace function sneaky() returns void language plpgsql as $$ begin execute 'copy t from ' || 'stdin'; end $$");
  const a = await c.query('select sneaky()');
  assert.ok(a.code, a.log.join());
  assert.deepEqual((await c.query('select 1')).rows, [['1']]);
});

test('too many waiting clients and too many connections get 53300', async () => {
  const p = pooler({ maxWaiting: 1, maxClients: 3 });
  const [a, b, c] = [await Client.connect(p), await Client.connect(p), await Client.connect(p)];
  const extra = new Client(p);
  extra.send(pg.startup({ user: 'postgres', database: 'postgres' }));
  assert.deepEqual((await extra.answer()).log, ['E FATAL 53300 sorry, too many clients already', 'closed']);
  await a.query('begin');
  const waiting = b.query('select 1');
  await until(() => metrics(p).waiting === 1, 'b waits');
  const refused = await c.query('select 1');
  assert.equal(refused.code, '53300');
  assert.equal(refused.status, 'I');
  await a.query('commit');
  assert.deepEqual((await waiting).rows, [['1']]);
  // The client that was refused can go on.
  assert.deepEqual((await c.query('select 7')).rows, [['7']]);
});

test('CancelRequest stops a client that waits, and only with its secret', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await a.query('begin');
  const waiting = b.query('insert into t values (600, 1)');
  await until(() => metrics(p).waiting === 1, 'b waits');
  const wrong = new Client(p);
  wrong.send(special(pg.CANCEL_REQUEST, b.pid, b.secret ^ 1));
  await wrong.served;
  assert.equal(metrics(p).waiting, 1);
  const right = new Client(p);
  right.send(special(pg.CANCEL_REQUEST, b.pid, b.secret));
  await right.served;
  const answer = await waiting;
  assert.equal(answer.code, '57014');
  assert.equal(answer.status, 'I');
  await a.query('commit');
  assert.deepEqual((await b.query('select count(*) from t where id = 600')).rows, [['0']]);
});

test('garbage and huge messages end only their own connection', async () => {
  const p = pooler({ maxMessageBytes: 1000 });
  const good = await Client.connect(p);
  for (const [bytes, code] of [
    [Uint8Array.of(0x51, 0xff, 0xff, 0xff, 0xff), '08P01'],
    [frame('Q', 'x'.repeat(2000) + '\0'), '08P01'],
    [frame('?', 'x'), '08P01'],
    [pg.concat(Array.from({ length: 40 }, () => Client.extended('select 1'))), '54000'],
  ] as const) {
    const bad = await Client.connect(p);
    bad.send(bytes);
    const a = await bad.answer();
    assert.equal(a.code, code);
    assert.equal(a.log.at(-1), 'closed');
  }
  assert.deepEqual((await good.query('select 1')).rows, [['1']]);
  assert.equal(metrics(p).clients, 1);
});

test('answers never mix: many clients, each checks its own', async () => {
  const p = pooler();
  await Promise.all(
    Array.from({ length: 20 }, async (_, i) => {
      const c = await Client.connect(p);
      for (let n = 0; n < 20; n++) {
        const a = await (n % 2 ? c.query(`select ${i}, ${n}`) : c.exec('select $1::int, $2::int', `${i}`, `${n}`));
        assert.deepEqual(a.rows, [[`${i}`, `${n}`]]);
      }
    }),
  );
});

test('commits share flushes, and no answer leaves before its flush', async () => {
  let written: number[] = [];
  const durable = new Set<number>();
  const disk: Flushable = {
    get deferred() {
      return data.deferred;
    },
    set deferred(value) {
      data.deferred = value;
    },
    get owesFlush() {
      return data.owesFlush;
    },
    settle() {
      data.settle();
      for (const id of written) durable.add(id);
      written = [];
    },
  };
  const watched: Session = {
    parameters: engine.parameters,
    async run(input) {
      const out = await engine.run(input);
      const id = /values \((\d+)/.exec(Buffer.from(input).toString('latin1'))?.[1];
      if (id) written.push(Number(id));
      return out;
    },
  };
  const p = new Pooler(watched, disk);
  const clients = await Promise.all(Array.from({ length: 10 }, () => Client.connect(p)));
  const before = data.stats.flushes;
  await Promise.all(
    clients.map(async (c, i) => {
      for (let n = 0; n < 10; n++) {
        const id = 1000 + i * 100 + n;
        const a = await c.query(`insert into t values (${id}, 0)`);
        assert.equal(a.code, undefined);
        assert.ok(durable.has(id), `commit of ${id} was acknowledged before its flush`);
      }
    }),
  );
  const flushes = data.stats.flushes - before;
  assert.ok(flushes < 50, `${flushes} flushes for 100 commits`);
  assert.equal(data.owesFlush, false);
});

test('read, decide, write: naive loses debits, a row lock does not', async () => {
  const p = pooler();
  const [root, ...clients] = await Promise.all(Array.from({ length: 5 }, () => Client.connect(p)));
  const debit: Record<string, (c: Client) => Promise<void>> = {
    async naive(c) {
      const { rows } = await c.exec('select balance from account where id = 1');
      await c.exec('update account set balance = $1::int where id = 1', String(Number(rows[0]?.[0]) - 1));
    },
    async locked(c) {
      await c.query('begin');
      const { rows } = await c.exec('select balance from account where id = 1 for update');
      await c.exec('update account set balance = $1::int where id = 1', String(Number(rows[0]?.[0]) - 1));
      await c.query('commit');
    },
    async atomic(c) {
      await c.query('update account set balance = balance - 1 where id = 1');
    },
  };
  const left: Record<string, number> = {};
  for (const [name, once] of Object.entries(debit)) {
    await root?.query('insert into account values (1, 1000) on conflict (id) do update set balance = 1000');
    await Promise.all(
      clients.map(async (c) => {
        for (let i = 0; i < 50; i++) await once(c);
      }),
    );
    left[name] = Number((await root?.query('select balance from account'))?.rows[0]?.[0]);
  }
  assert.equal(left['locked'], 800);
  assert.equal(left['atomic'], 800);
  assert.ok((left['naive'] ?? 0) > 800, `naive ended with ${left['naive']}`);
});

test('exclusive work waits for transactions and blocks them', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  await c.query('begin');
  const steps: string[] = [];
  const job = p.exclusive(async () => {
    steps.push('job');
    await engine.command('checkpoint');
  });
  await c.query('select 1');
  steps.push('commit');
  await c.query('commit');
  await job;
  assert.deepEqual(steps, ['commit', 'job']);
  await assert.rejects(p.exclusive(async () => assert.fail('broken job')), /broken job/);
  assert.deepEqual((await c.query('select 1')).rows, [['1']]);
});

test('when Postgres dies every client hears it and nothing unflushed is acknowledged', async () => {
  let alive = 3;
  const dying: Session = {
    parameters: engine.parameters,
    run: async (input) => {
      if (Buffer.from(input).includes('insert') && --alive === 0) throw new EngineCrash('test');
      return engine.run(input);
    },
  };
  const p = new Pooler(dying, data);
  const crashed = assert.rejects(p.crashed, EngineCrash);
  const clients = await Promise.all([1, 2, 3, 4].map(() => Client.connect(p)));
  const answers = await Promise.all(clients.map((c, i) => c.query(`insert into t values (${700 + i}, 0)`)));
  await crashed;
  const acknowledged = answers.filter((a) => !a.code).length;
  assert.ok(answers.filter((a) => a.code === '57P02').length >= 2, JSON.stringify(answers.map((a) => a.log)));
  assert.ok(acknowledged <= 2);
  assert.deepEqual((await new Client(p).answer()).log, ['closed']);
});
