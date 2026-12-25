// The pooler in front of the real Postgres of the image, spoken to in raw
// protocol. The disk is in memory; crash.test.ts covers the durability.

import assert from 'node:assert/strict';
import { after, afterEach, before, test } from 'node:test';
import { MemoryDevice } from '../../../runtime/src/memory.ts';
import { Volume } from '../../../runtime/src/volume.ts';
import { initdb } from '../build.ts';
import { Engine, EngineCrash } from '../engine.ts';
import { PgData } from '../pgdata.ts';
import { type Flushable, Pooler, type PoolerOptions, type Session } from '../pooler.ts';
import * as pg from '../protocol.ts';
import { inspect } from '../sql.ts';
import { Client, frame, pair } from './client.ts';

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
  return closed(new Pooler(session, data, options));
}

const open: Pooler[] = [];
function closed(p: Pooler): Pooler {
  open.push(p);
  return p;
}
afterEach(async () => {
  for (const p of open.splice(0)) await p.close();
});

/** Opens a transaction that has the session. BEGIN alone does not take it. */
async function take(c: Client): Promise<void> {
  await c.query('begin');
  await c.query('select 1');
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

test('startup: a login waits in line like a query, for as long as it takes', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const p = pooler({ idleInTransactionMs: 60_000, transactionMs: 60_000 });
  const a = await Client.connect(p);
  await take(a);
  const login = Client.connect(p, { application_name: 'patient' });
  while (metrics(p).waiting === 0) await new Promise(setImmediate);
  t.mock.timers.tick(30_000);
  await a.query('commit');
  assert.deepEqual((await (await login).query('show application_name')).rows, [['patient']]);
});

test('startup: logins that wait for the session count, until they give up', async () => {
  const p = pooler({ maxClients: 3 });
  const a = await Client.connect(p);
  await take(a);
  const hello = pg.startup({ user: 'postgres', database: 'postgres', application_name: 'waits' });
  for (let i = 0; i < 6; i++) {
    const c = new Client(p);
    c.send(hello);
    await until(() => metrics(p).waiting === 1, 'the login waits');
    c.stream.close();
    await c.served;
  }
  // This one left before anybody read its first packet.
  const [ours, theirs] = pair();
  ours.send(hello);
  ours.close();
  await new Promise(setImmediate);
  await p.accept(theirs, 'test');
  assert.equal(metrics(p).clients, 1);
  const logins = Array.from({ length: 10 }, () => new Client(p));
  for (const c of logins) c.send(hello);
  await until(() => metrics(p).waiting === 2, 'two logins wait');
  await a.query('commit');
  const answers = await Promise.all(logins.map((c) => c.answer()));
  assert.deepEqual(answers.map((x) => x.status ?? x.code).sort(), [...Array.from({ length: 8 }, () => '53300'), 'I', 'I']);
  assert.equal(metrics(p).clients, 3);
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
  await take(holder);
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

test('the rest of a transaction does not run after its client left', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  for (const sql of ['begin', 'insert into t values (250, 1)', "select repeat('x', 3000000)", 'insert into t values (251, 1)', 'commit']) a.send(pg.query(sql));
  for (let i = 0; i < 2; i++) await a.answer();
  // This answer is larger than the window: the pooler waits for the client to read the rest.
  assert.equal((await a.next())?.type, 'T');
  a.stream.closeWrite();
  await until(() => metrics(p).rollbacksForced === 1, 'the rollback');
  while (await a.next());
  await a.served;
  assert.deepEqual((await b.query('select count(*) from t where id in (250, 251)')).rows, [['0']]);
});

test('a client that leaves while its first statement fails does not touch the next transaction', async () => {
  // Slower than the network, so that the end of the connection arrives in the middle.
  const slow: Session = {
    parameters: engine.parameters,
    run: async (input) => {
      const out = await engine.run(input);
      for (let i = 0; i < 4; i++) await new Promise(setImmediate);
      return out;
    },
  };
  const p = closed(new Pooler(slow, data));
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await a.query("begin; set local user.id = '7'");
  a.send(pg.query('select 1'));
  a.stream.close();
  await b.query('begin');
  for (const id of [260, 261]) {
    assert.equal((await b.query(`insert into t values (${id}, 1)`)).status, 'T');
    // Also after b did nothing for a moment, which is when something else could run.
    for (let i = 0; i < 40; i++) await new Promise(setImmediate);
  }
  assert.deepEqual((await b.query('commit')).log, ['C COMMIT', 'Z I']);
  await a.served;
  assert.deepEqual((await b.query('select count(*) from t where id in (260, 261)')).rows, [['2']]);
});

test('every connection ends, also when statements were still on their way', async () => {
  const p = pooler();
  for (let i = 0; i < 40; i++) {
    const c = await Client.connect(p);
    await take(c);
    c.send(...Array.from({ length: 8 }, () => pg.query('select 1')));
    // Another moment each time, so that some leave while a statement waits for its turn.
    for (let n = 0; n < i % 8; n++) await new Promise(setImmediate);
    c.stream.close();
    await c.served;
  }
  assert.equal(metrics(p).clients, 0);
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

test('a client that sends ahead cannot escape the limit of a transaction', async () => {
  const p = pooler({ transactionMs: 200 });
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await take(a);
  const waiting = b.query('select 1');
  const sent = 20_000;
  a.send(pg.concat(Array.from({ length: sent }, () => pg.query('select 1'))));
  let answered = 0;
  let last = await a.answer();
  for (; last.status === 'T'; last = await a.answer()) answered++;
  assert.deepEqual(last.log, ['E FATAL 25P04 terminating connection due to transaction timeout', 'closed']);
  assert.ok(answered < sent, 'every statement ran');
  assert.deepEqual((await waiting).rows, [['1']]);
});

test('limits of a transaction that are longer than any timer', async () => {
  const p = pooler({ idleInTransactionMs: 1e11, transactionMs: 1e11 });
  const a = await Client.connect(p);
  await take(a);
  await new Promise((r) => setTimeout(r, 20));
  assert.equal((await a.query('commit')).code, undefined);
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

test('a client whose startup parameters stopped being valid is disconnected', async () => {
  const p = pooler();
  const a = await Client.connect(p);
  await a.query('create role app');
  const b = await Client.connect(p, { options: '-c role=app' });
  assert.deepEqual((await b.query('select current_user')).rows, [['app']]);
  await a.query('drop role app');
  assert.deepEqual((await b.query('select current_user')).log, ['E FATAL 22023 role "app" does not exist', 'closed']);
  assert.deepEqual((await a.query('select current_user')).rows, [['postgres']]);
});

test('what would silently do nothing is refused before it runs', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  const refused = [
    'listen payments',
    'PREPARE q as select 1',
    'copy t from stdin',
    'select 1; /* ; */ copy t (id, v) from stdin with (format csv)',
    'select 1 as a$b$; copy t from stdin',
    'select 1; -- note\rcopy t from stdin',
    "select e'it\\'s'\n 'it\\'s'; copy t from stdin",
    "select e'a' -- b\n -- c\n 'it\\'s'; copy t from stdin; select 'x'",
    "select 1 as re, 'x\\'; copy t from stdin",
    "select 'it''s'; copy t from stdin",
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
    "select e'\\';copy t from stdin'",
    "select e'a' -- b\n '\\';copy t from stdin'",
    'select $a$;$b$;copy t from stdin$a$',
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

test('an error in a pipeline and then a Query, without Sync, is the problem of one client', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  const query = pg.query('insert into t values (550, 1)');
  for (const wrong of [[pg.parse('select nope'), query], [pg.parse('select nope'), frame('H'), query], [Client.extended('select 1 / 0'), frame('F', [0, 0, 0, 0])]]) {
    a.send(...wrong);
    assert.match((await a.answer('E')).code ?? '', /^(42703|22012)$/);
    const waiting = b.query('select 1');
    a.send(pg.sync, pg.query('select 2'));
    assert.deepEqual((await a.answer()).log, ['Z I']);
    assert.deepEqual((await a.answer()).rows, [['2']]);
    assert.deepEqual((await waiting).rows, [['1']]);
  }
  // In a transaction, which then has failed.
  await a.query('begin');
  await a.query('insert into t values (551, 1)');
  a.send(pg.parse('select nope'), query, pg.sync);
  assert.deepEqual((await a.answer()).log.map((l) => l.slice(0, 13)), ['E ERROR 42703', 'Z E']);
  assert.deepEqual((await a.query('commit')).log, ['C ROLLBACK', 'Z I']);
  assert.deepEqual((await b.query('select count(*) from t where id in (550, 551)')).rows, [['0']]);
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
  await take(a);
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
  await take(a);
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

test('CancelRequest and a pipeline with Flush: one ReadyForQuery for each Sync', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  const cancel = async (): Promise<void> => {
    const c = new Client(p);
    c.send(special(pg.CANCEL_REQUEST, b.pid, b.secret));
    await c.served;
  };
  for (const [begin, status] of [[false, 'I'], [true, 'E']] as const) {
    await take(a);
    if (begin) await b.query('begin');
    b.send(Client.extended('insert into t values (610, 1)'), frame('H'));
    await until(() => metrics(p).waiting === 1, 'b waits');
    await cancel();
    assert.deepEqual((await b.answer('E')).log, ['E ERROR 57014 canceling statement due to user request']);
    b.send(pg.sync);
    if (begin) {
      // The transaction that has to fail waits too, and a second request leaves it alone.
      await until(() => metrics(p).waiting === 1, 'b waits again');
      await cancel();
      assert.equal(metrics(p).waiting, 1);
    }
    await a.query('commit');
    assert.deepEqual((await b.answer()).log, [`Z ${status}`]);
    if (begin) await b.query('rollback');
    assert.deepEqual((await b.query('select count(*) from t where id = 610')).rows, [['0']]);
  }
  assert.equal(metrics(p).refused, 0);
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

  // Postgres has a limit of its own for the messages that are short, and ends when one is not.
  await p.close();
  const roomy = pooler();
  const other = await Client.connect(roomy);
  for (const type of ['S', 'H', 'E', 'D', 'C']) {
    const bad = await Client.connect(roomy);
    bad.send(frame(type, 'S' + 'x'.repeat(10_000)));
    assert.equal((await bad.answer()).code, '08P01', type);
  }
  assert.deepEqual((await other.query('select 1')).rows, [['1']]);
});

test('a literal of many megabytes', async () => {
  const c = await Client.connect(pooler());
  const [many, some] = [16 << 20, 1 << 18];
  assert.deepEqual((await c.query(`select length('${'x'.repeat(many)}${"''".repeat(some)}')`)).rows, [[`${many + some}`]]);
});

test('a failure of the pooler itself is not silent', async (t) => {
  const log = t.mock.method(console, 'error', () => {});
  const broken: Session = {
    get parameters(): never {
      throw new Error('a bug');
    },
    run: (input) => engine.run(input),
  };
  const c = new Client(closed(new Pooler(broken, data)));
  c.send(pg.startup({ user: 'postgres', database: 'postgres' }));
  assert.deepEqual((await c.answer()).log, ['E FATAL XX000 the pooler failed: Error: a bug', 'closed']);
  assert.equal(log.mock.callCount(), 1);
});

test('recursion without end and very long expressions fail alone', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await a.query('create function deeper(i int) returns int language plpgsql as $$ begin return case i when 0 then 0 else deeper(i - 1) end; end $$');
  assert.deepEqual((await a.query('select deeper(50)')).rows, [['0']]);
  for (const sql of ['select deeper(-1)', `select ${'1+'.repeat(1000)}1`]) assert.equal((await a.query(sql)).code, '54001');
  assert.deepEqual((await b.query('select 1')).rows, [['1']]);
  await a.query('drop function deeper');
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
  const p = closed(new Pooler(watched, disk));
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
  await take(c);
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

test('a plain BEGIN does not take the session, the first statement does', async () => {
  const p = pooler({ maxWaiting: 1 });
  const [a, b, c] = [await Client.connect(p), await Client.connect(p), await Client.connect(p)];
  for (const [sql, log] of [
    ['begin', ['C BEGIN', 'Z T']],
    ['BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY;', ['C BEGIN', 'Z T']],
    ['begin read write ,not deferrable isolation level serializable', ['C BEGIN', 'Z T']],
  ] as const) {
    assert.deepEqual((await a.query(sql)).log, log);
    assert.equal(metrics(p).active, null);
    assert.equal((await b.query('select 1')).status, 'I');
    assert.deepEqual((await a.query('commit')).log, ['C COMMIT', 'Z I']);
  }
  // What is not plain goes to Postgres, which knows better.
  assert.equal((await a.query('begin; set local work_mem = 1')).code, '22023');
  await a.query('rollback');
  assert.deepEqual((await a.query('begin read writedeferrable')).log.at(-1), 'Z I');

  // It looks plain, but this name is a keyword. The error comes with the first statement, which must not run.
  for (const last of [pg.sync, frame('H')]) {
    assert.equal((await a.query("begin; set local user.id = '7'")).status, 'T');
    a.send(Client.extended('insert into t values (640, 1)'), last);
    if (last !== pg.sync) a.send(pg.sync);
    assert.deepEqual((await a.answer()).log, ['E ERROR 42601 syntax error at or near "user"', 'Z E']);
    assert.equal((await a.query('select 1')).code, '25P02');
    assert.deepEqual((await a.query('commit')).log, ['C ROLLBACK', 'Z I']);
  }
  assert.deepEqual((await a.query('select count(*) from t where id = 640')).rows, [['0']]);
  // The same when the first statement is one that never reaches Postgres.
  await a.query("begin; set local user.id = '7'");
  assert.deepEqual((await a.query('listen x')).log.map((l) => l.slice(0, 13)), ['E ERROR 0A000', 'Z E']);
  assert.deepEqual((await a.query('commit')).log, ['C ROLLBACK', 'Z I']);

  // There is one thread for everybody, and it must not spend seconds to see that this is not plain.
  const start = performance.now();
  for (const sql of ['begin read only', "begin; set local a.b = 'x'"]) assert.equal((await a.query(`${sql}${' '.repeat(50_000)}y`)).code, '42601');
  assert.ok(performance.now() - start < 1000, `${performance.now() - start} ms`);

  await a.query('begin isolation level serializable read only');
  assert.deepEqual((await a.query('show transaction_isolation')).rows, [['serializable']]);
  assert.equal(metrics(p).active?.pid, a.pid);
  assert.equal((await a.query('delete from t')).code, '25006');
  assert.equal((await a.query('select 1')).code, '25P02');
  await a.query('rollback');

  // A refusal by the pooler fails the transaction, although Postgres never saw it.
  await a.query('begin');
  assert.deepEqual([(await a.query('listen x')).status, (await a.query('select 1')).code], ['E', '25P02']);
  await a.query('rollback');

  // So does a cancel while it waits for its first statement.
  await take(b);
  await a.query('begin');
  const waiting = a.query('insert into t values (650, 1)');
  await until(() => metrics(p).waiting === 1, 'a waits');
  await c.query('begin');
  assert.deepEqual((await c.query('select 1')).log, ['E FATAL 53300 too many clients are waiting for the database session', 'closed']);
  const cancel = new Client(p);
  cancel.send(special(pg.CANCEL_REQUEST, a.pid, a.secret));
  await cancel.served;
  await b.query('commit');
  assert.deepEqual((await waiting).log, ['E ERROR 57014 canceling statement due to user request', 'Z E']);
  assert.equal((await a.query('select 1')).code, '25P02');
  assert.deepEqual((await a.query('commit')).log, ['C ROLLBACK', 'Z I']);
  assert.deepEqual((await a.query('select count(*) from t where id = 650')).rows, [['0']]);
});

test('what a statement changes, and when in doubt everything', () => {
  const cases: Record<string, string[]> = {
    nothing: [
      '',
      '-- create table x()',
      'with a as (insert into t values (1, 2) returning id) select * from a',
      'merge into t using u on true when matched then delete',
      "select 'create table x', \"into\" from t",
      "select e'\\' into x', ';create table x()'",
      "begin; set local cluster.traceparent = 'x'",
      "select set_config('cluster.traceparent', $1, true)",
      "set application_name = 'x'; set local statement_timeout = 5",
      'commit',
    ],
    settings: ["set local search_path = 'x'", 'select 1; reset all', "select set_config('datestyle', 'dmy', true)", "select set_config('a.b', '', true), set_config($1, $2, true)", 'set role x'],
    schema: ['create table x()', 'select 1; drop table x', 'select * into x from t', 'with a as (select 1) select * into x from a', 'explain analyze create table x as select 1', '(select 1)', 'call x()', 'do $$ begin end $$', 'set search_path = x; alter table x add y int', '-- x\rdrop table t', 'select 1 as a$b$; drop table t'],
  };
  for (const [expected, all] of Object.entries(cases)) for (const sql of all) assert.equal(inspect(sql).changes ?? 'nothing', expected, sql);
});

const plans = (p: Pooler): { kept: number; reused: number; forgotten: number } => (p.metrics() as { plans: ReturnType<typeof plans> }).plans;

test('a statement is planned once for all clients, who see no difference', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p, { application_name: 'a' }), await Client.connect(p, { application_name: 'b' })];
  const sql = 'select $1::int + 1 as n';
  const first = await a.exec(sql, '1');
  assert.equal(plans(p).reused, 0);
  const second = await b.exec(sql, '1');
  assert.equal(plans(p).reused, 1);
  assert.deepEqual(second.log, first.log);
  // Several in one pipeline, old and new.
  b.send(Client.extended(sql, '5'), Client.extended('select 8'), Client.extended(sql, '6'), pg.sync);
  assert.deepEqual((await b.answer()).rows, [['6'], ['8'], ['7']]);
  assert.equal(plans(p).reused, 3);
  // An error in the middle: what came after it was never parsed, and must not count as kept.
  for (let i = 0; i < 2; i++) {
    b.send(Client.extended('select 1 / 0'), Client.extended('select 9'), pg.sync);
    assert.equal((await b.answer()).code, '22012');
  }
  assert.deepEqual((await a.exec('select 9')).rows, [['9']]);
  for (let i = 0; i < 2; i++) assert.equal((await a.exec('select * from nothing')).code, '42P01');
  // The unnamed statement ends with the transaction, as before.
  a.send(Client.extended('select 1').subarray(pg.parse('select 1').length), pg.sync);
  assert.equal((await a.answer()).code, '26000');
});

test('kept statements notice every change of the schema', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  const all = 'select * from changing';
  await a.query('create table changing(x int); insert into changing values (1)');
  for (const c of [a, b]) assert.deepEqual((await c.exec(all)).rows, [['1']]);
  await b.query('alter table changing add y int default 2');
  assert.deepEqual((await a.exec(all)).rows, [['1', '2']]);

  // In the middle of a transaction, which then goes away.
  await a.query('begin');
  await a.exec(all);
  await a.exec('alter table changing drop x');
  assert.deepEqual((await a.exec(all)).rows, [['2']]);
  await a.query('rollback');
  for (const c of [a, b]) assert.deepEqual((await c.exec(all)).rows, [['1', '2']]);

  // A temporary table hides the real one from its transaction only.
  await a.query('begin');
  await a.exec('create temp table changing(z text)');
  assert.deepEqual((await a.exec(all)).rows, []);
  await a.query('commit');
  assert.deepEqual((await b.exec(all)).rows, [['1', '2']]);

  // Hidden in a function: one error, as with prepared statements of a normal connection, and it works again.
  await a.query("create function hidden_change() returns int language plpgsql as $$ begin alter table changing add w int; return 1; end $$");
  await a.exec(all);
  await a.exec('select hidden_change()');
  assert.equal((await b.exec(all)).code, '0A000');
  assert.deepEqual((await b.exec(all)).rows, [['1', '2', '']]);
  await a.query('drop table changing; drop function hidden_change');
});

test('kept statements respect the settings of each client', async () => {
  const p = pooler();
  const root = await Client.connect(p);
  await root.query("create schema one; create schema two; create table one.place as select 'one' as p; create table two.place as select 'two' as p, 2 as n");
  const [one, two] = [await Client.connect(p, { search_path: 'one' }), await Client.connect(p, { search_path: 'two', DateStyle: 'ISO, DMY' })];
  const where = 'select * from place';
  const date = "select '01/02/2020'::date::text";
  for (let i = 0; i < 2; i++) {
    assert.deepEqual((await one.exec(where)).rows, [['one']]);
    assert.deepEqual((await two.exec(where)).rows, [['two', '2']]);
    assert.deepEqual((await one.exec(date)).rows, [['2020-01-02']]);
    assert.deepEqual((await two.exec(date)).rows, [['2020-02-01']]);
  }
  for (const change of ['set local search_path = two; set local datestyle = dmy', "select set_config('search_path', 'two', true), set_config('DateStyle', 'dmy', true)"]) {
    await one.query('begin');
    await one.query(change);
    assert.deepEqual((await one.exec(where)).rows, [['two', '2']]);
    assert.deepEqual((await one.exec(date)).rows, [['2020-02-01']]);
    await one.query('commit');
    assert.deepEqual((await one.exec(where)).rows, [['one']]);
    assert.deepEqual((await one.exec(date)).rows, [['2020-01-02']]);
  }
  // The setting of the application that every transaction starts with changes nothing.
  const before = plans(p).reused;
  await one.query("begin; set local cluster.traceparent = 'x'");
  await one.exec(date);
  await one.query('commit');
  assert.equal(plans(p).reused, before + 1);
  await root.query('drop schema one, two cascade');
});

test('kept statements have a limit and survive a client that drops them', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  const kept = 'select count(*) from pg_prepared_statements';
  for (let i = 0; i < 400; i++) assert.deepEqual((await c.exec(`select ${i}`)).rows, [[`${i}`]]);
  const count = Number((await c.exec(kept)).rows[0]?.[0]);
  assert.ok(count > 100 && count < 170, `${count} statements`);
  assert.equal(plans(p).kept, 150);
  await c.query('deallocate all');
  assert.deepEqual((await c.exec('select 399')).rows, [['399']]);
  assert.deepEqual((await c.exec('select 399')).rows, [['399']]);
});

test("a statement with 'today' or 'now' is read again each time", async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  for (const literal of ["'now'::timestamptz", "'now()'::timestamptz", "' NOW'::timestamptz", "('{now()}'::timestamptz[])[1]"]) {
    const sql = `select ${literal} = now(), $1::int`;
    for (const c of [a, b, a]) assert.deepEqual((await c.exec(sql, '1')).rows, [['t', '1']], sql);
  }
  for (const day of ['today', 'yesterday', 'tomorrow', 'today12:00']) await a.exec(`select '${day}'::timestamp`);
  assert.deepEqual([plans(p).kept, plans(p).reused], [0, 0]);
  for (const c of [a, b]) await c.exec('select now(), now ()');
  assert.deepEqual([plans(p).kept, plans(p).reused], [1, 1]);
});

test('long statements are not kept', async () => {
  const p = pooler();
  const c = await Client.connect(p);
  for (let i = 0; i < 2; i++) assert.deepEqual((await c.exec(`select length('${'x'.repeat(16 << 10)}')`)).rows, [[`${16 << 10}`]]);
  assert.equal(plans(p).kept, 0);
});

test('a function that drops all prepared statements costs one error at most', async () => {
  const p = pooler();
  const [a, b] = [await Client.connect(p), await Client.connect(p)];
  await a.query("create function drop_all() returns int language plpgsql as $$ begin execute 'deallocate all'; return 1; end $$");
  // The statements of the reset do not exist yet, so nothing shows that the kept ones are gone.
  await a.query('begin');
  await a.exec('select 41');
  await a.query('select drop_all()');
  await a.query('commit');
  assert.equal((await b.exec('select 41')).code, '26000');
  assert.deepEqual((await b.exec('select 41')).rows, [['41']]);
  // Now they do.
  await a.query('select 1');
  assert.deepEqual((await b.exec('select 41')).rows, [['41']]);
  assert.deepEqual((await a.query('select drop_all()')).rows, [['1']]);
  assert.deepEqual((await b.exec('select 41')).rows, [['41']]);
  await a.query('drop function drop_all');
});

test('closing lets the transactions in line finish and says goodbye', async () => {
  const p = pooler();
  const [a, b, c] = [await Client.connect(p), await Client.connect(p), await Client.connect(p)];
  const late = new Client(p);
  await take(a);
  const waiting = b.query('insert into t values (900, 1)');
  await until(() => metrics(p).waiting === 1, 'b waits');
  const closed = p.close();
  const login = new Client(p);
  login.send(pg.startup({ user: 'postgres', database: 'postgres', application_name: 'after the end' }));
  await until(() => metrics(p).waiting === 3, 'the login waits');
  await a.query('insert into t values (901, 1)');
  assert.equal((await a.query('commit')).status, 'I');
  assert.equal((await waiting).code, undefined);
  await closed;
  assert.equal(data.owesFlush, false);
  late.send(pg.startup({ user: 'postgres', database: 'postgres' }));
  for (const x of [c, login, late]) assert.match((await x.answer()).log.join(), /^E FATAL 57P01 .*closed$/);
  assert.deepEqual((await new Client(p).answer()).log, ['closed']);
  assert.deepEqual(await engine.command('select count(*) from t where id in (900, 901)'), [['2']]);
});

// These come last, because they leave the shared session as it is.
test('when Postgres dies every client hears it and nothing unflushed is acknowledged', async () => {
  let alive = 3;
  const dying: Session = {
    parameters: engine.parameters,
    run: async (input) => {
      if (Buffer.from(input).includes('insert') && --alive === 0) throw new EngineCrash('test');
      return engine.run(input);
    },
  };
  const p = closed(new Pooler(dying, data));
  const crashed = assert.rejects(p.crashed, EngineCrash);
  const clients = await Promise.all([1, 2, 3, 4].map(() => Client.connect(p)));
  const answers = await Promise.all(clients.map((c, i) => c.query(`insert into t values (${700 + i}, 0)`)));
  await crashed;
  const acknowledged = answers.filter((a) => !a.code).length;
  assert.ok(answers.filter((a) => a.code === '57P02').length >= 2, JSON.stringify(answers.map((a) => a.log)));
  assert.ok(acknowledged <= 2);
  assert.deepEqual((await new Client(p).answer()).log, ['closed']);
});

test('closing ends too when Postgres dies before its turn', async () => {
  const dying: Session = {
    parameters: engine.parameters,
    run: async (input) => {
      if (Buffer.from(input).includes('the last one')) throw new EngineCrash('test');
      return engine.run(input);
    },
  };
  const p = new Pooler(dying, data);
  const crashed = assert.rejects(p.crashed, EngineCrash);
  const a = await Client.connect(p);
  await take(a);
  const closing = assert.rejects(p.close(), { name: 'EngineCrash', message: 'postgres crashed: test' });
  await until(() => metrics(p).waiting === 1, 'the pooler waits');
  assert.equal((await a.query("select 'the last one'")).code, '57P02');
  await Promise.all([closing, crashed]);
  await assert.rejects(p.exclusive(async () => {}), /server crashed/);
});
