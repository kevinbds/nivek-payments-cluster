// The query pod as Linux runs it, over tables that the Go writer made. A proxy
// between the two counts requests and injects faults.

import '../as-browser.ts';
import assert from 'node:assert/strict';
import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { cp, mkdir, readFile, rename } from 'node:fs/promises';
import { createServer, request as forward, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { connect, type AddressInfo } from 'node:net';
import path from 'node:path';
import { createInterface } from 'node:readline';
import { after, before, describe, test } from 'node:test';
import { promisify } from 'node:util';
import { tableFromIPC } from 'apache-arrow';
import { request } from '../../../runtime/src/http.ts';
import { Network } from '../../../runtime/src/net.ts';
import type { PodSpec } from '../../../runtime/src/types.ts';
import { run as runInBrowser } from '../index.ts';

const run = promisify(execFile);
const root = path.resolve(import.meta.dirname, '../../..');
const work = path.join(root, 'build/query-test');
const TABLE = 'bronze.payments_payments';

interface Answer {
  status: number;
  id: string;
  columns: { name: string; type: string }[];
  rows: unknown[][];
  row_count: number;
  truncated: boolean;
  tables: Record<string, { snapshot_id: string | null; at: string | null }>;
  stats: { passes: number; requests: number; bytes_read: number; elapsed_ms: number; queued_ms: number };
  error?: { code: string; message: string; position?: number; table?: string };
}

/** Prepares the files of the image and the command that serves sample tables. */
async function build(): Promise<void> {
  await mkdir(path.join(work, 'assets'), { recursive: true });
  await Promise.all([
    run('go', ['build', '-o', path.join(work, 'sample'), './internal/lake/laketest/sample'], { cwd: root }),
    run(process.execPath, [path.join(root, 'images/query/build.ts'), path.join(work, 'assets')]),
    cp(path.join(root, 'node_modules/@duckdb/duckdb-wasm/dist/duckdb-eh.wasm'), path.join(work, 'assets/duckdb.wasm')),
  ]);
}

function line(child: ChildProcess, stream: 'stdout' | 'stderr', pattern: RegExp): Promise<RegExpExecArray> {
  return new Promise((resolve, reject) => {
    const seen: string[] = [];
    const lines = createInterface({ input: child[stream]! });
    lines.on('line', (l) => {
      seen.push(l);
      const m = pattern.exec(l);
      if (m) resolve(m);
    });
    child.once('exit', (code) => reject(new Error(`exit ${code} before ${pattern}\n${seen.join('\n')}`)));
  });
}

type Fault = (req: IncomingMessage, res: ServerResponse) => boolean;

class Pod {
  /** Handles a request to the store in place of the store, when it returns true. */
  fault: Fault = () => false;
  readonly url: string;
  readonly process: ChildProcess;
  readonly #children: ChildProcess[];
  readonly #proxy: Server;

  private constructor(url: string, store: ChildProcess, node: ChildProcess, proxy: Server) {
    this.url = url;
    this.process = node;
    this.#children = [store, node];
    this.#proxy = proxy;
  }

  static async start(sample: string[], env: Record<string, string> = {}, assets = path.join(work, 'assets')): Promise<Pod> {
    const store = spawn(path.join(work, 'sample'), sample, { stdio: ['pipe', 'pipe', 'inherit'] });
    const [, target = ''] = await line(store, 'stdout', /"url":"([^"]+)"/);
    let pod: Pod | undefined;
    const proxy = createServer((req, res) => {
      if (pod?.fault(req, res)) return;
      const headers = { ...req.headers };
      const out = forward(target + (req.url ?? ''), { method: req.method, headers }, (from) => {
        res.writeHead(from.statusCode ?? 502, from.headers);
        from.pipe(res);
      });
      out.on('error', () => res.destroy());
      req.pipe(out);
    });
    await new Promise<void>((resolve) => proxy.listen(0, '127.0.0.1', resolve));
    const node = spawn(process.execPath, [path.join(root, 'images/query/node.ts'), assets], {
      stdio: ['ignore', 'ignore', 'pipe'],
      env: { ...process.env, AWS_ACCESS_KEY_ID: '', AWS_SECRET_ACCESS_KEY: '', S3_ENDPOINT: `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`, PORT: '0', ...env },
    });
    const ready = line(node, 'stderr', /^ready$/);
    const [, port] = await line(node, 'stderr', /^listening on (\d+)$/);
    await ready;
    pod = new Pod(`http://127.0.0.1:${port}`, store, node, proxy);
    return pod;
  }

  async query(sql: string, options: Record<string, unknown> = {}, signal?: AbortSignal): Promise<Answer> {
    const res = await fetch(`${this.url}/v1/query`, { method: 'POST', body: JSON.stringify({ sql, ...options }), signal: signal ?? null });
    return { ...((await res.json()) as Answer), status: res.status };
  }

  /** The rows, or an error when there are none. */
  async rows(sql: string, options: Record<string, unknown> = {}): Promise<unknown[][]> {
    const a = await this.query(sql, options);
    assert.equal(a.status, 200, JSON.stringify(a.error));
    return a.rows;
  }

  async get(target: string): Promise<{ status: number; body: Record<string, any> }> {
    const res = await fetch(this.url + target);
    return { status: res.status, body: (await res.json()) as Record<string, any> };
  }

  /** Waits for a metric, asking again between slices of the query in progress. */
  async until(what: (m: Record<string, number>) => boolean): Promise<void> {
    for (const end = Date.now() + 10_000; ; ) {
      if (what((await this.get('/metrics.json')).body as Record<string, number>)) return;
      if (Date.now() > end) throw new Error('it did not happen');
    }
  }

  /** The code that the process ends with. */
  exit(): Promise<number | null> {
    if (this.process.exitCode !== null) return Promise.resolve(this.process.exitCode);
    return new Promise((resolve) => this.process.once('exit', resolve));
  }

  async close(): Promise<void> {
    await Promise.all(
      this.#children.map((c) => {
        if (c.exitCode !== null) return;
        const gone = new Promise((resolve) => c.once('exit', resolve));
        c.kill();
        return gone;
      }),
    );
    this.#proxy.closeAllConnections();
    this.#proxy.close();
  }
}

// Overflows the stack in the middle of the engine.
const DEEP = "select json_structure(repeat('[', 100000) || repeat(']', 100000))";
// Without a join: one would fill the memory first, or not let go of the thread for seconds.
const ENDLESS = 'select count(*) from range(100000000000) where hash(range) = 0';

describe('query', () => {
  let pod: Pod;
  before(async () => {
    await build();
    pod = await Pod.start(['-rows', '10000', '-files', '8', '-days', '4']);
  });
  after(() => pod?.close());

  test('sums, groups and filters over the files of a table', async () => {
    const n = 10_000;
    assert.deepEqual(await pod.rows(`select count(*), sum(amount), min(id), count(distinct merchant_id) from ${TABLE}`), [[n, (n * (n - 1)) / 2, 'p0', 7]]);
    assert.deepEqual(await pod.rows(`select status, count(*) from ${TABLE} group by 1 order by 1`), [['captured', 5000], ['declined', 5000]]);
    assert.deepEqual(await pod.rows(`select _ts::date d, count(*) from ${TABLE} group by 1 order by 1`), [
      ['2024-10-04', 2500],
      ['2024-10-05', 2500],
      ['2024-10-06', 2500],
      ['2024-10-07', 2500],
    ]);
    // The column exists since the last commit, and older files answer null.
    assert.deepEqual(await pod.rows(`select note, count(*) from ${TABLE} group by 1 order by 1 nulls first`), [[null, 8750], ['late', 1250]]);
  });

  test('a query that is repeated reads nothing again', async () => {
    const sql = `select max(_lsn) from ${TABLE}`;
    await pod.query(sql);
    const { rows, stats } = await pod.query(sql);
    assert.deepEqual(rows, [[10_000]]);
    assert.deepEqual([stats.passes, stats.requests, stats.bytes_read], [1, 0, 0]);
  });

  test('values arrive exact', async () => {
    const { columns, rows } = await pod.query(`select
      1::tinyint, 9007199254740991, 9007199254740992, -9007199254740993, 18446744073709551615::ubigint, sum(x), -1.50::decimal(9,2), 0.05::decimal(4,2),
      date '2024-02-29', date '0099-01-02', timestamp '2024-02-03 04:05:06.123456', timestamptz '1924-02-03 04:05:06.12Z', time '01:02:03.5',
      interval '1 month 2 days 3.5 seconds', interval '0 days', [1, 2, null], {a: 1, b: 'x', c: date '2024-02-03'}, 'xyz'::blob, map {'k': 1}, true, null,
      1.5::float, 'nan'::double, '-inf'::double, [[1], [2, 3]], '', 'ação', [{d: date '2024-02-03', n: 9007199254740993}], infinity from range(3) r(x), (select 'infinity'::timestamp as infinity) group by all`);
    assert.deepEqual(rows, [
      [
        1, 9007199254740991, '9007199254740992', '-9007199254740993', '18446744073709551615', 3, '-1.50', '0.05',
        '2024-02-29', '0099-01-02', '2024-02-03T04:05:06.123456', '1924-02-03T04:05:06.12Z', '01:02:03.5',
        'P1M2DT3.5S', 'PT0S', [1, 2, null], { a: 1, b: 'x', c: '2024-02-03' }, 'eHl6', { k: 1 }, true, null,
        1.5, 'NaN', '-Infinity', [[1], [2, 3]], '', 'ação', [{ d: '2024-02-03', n: '9007199254740993' }], 'infinity',
      ],
    ]);
    assert.deepEqual(
      columns.map((c) => c.type).slice(0, 13),
      ['TINYINT', 'BIGINT', 'BIGINT', 'BIGINT', 'UBIGINT', 'DECIMAL(38,0)', 'DECIMAL(9,2)', 'DECIMAL(4,2)', 'DATE', 'DATE', 'TIMESTAMP', 'TIMESTAMP WITH TIME ZONE', 'TIME'],
    );
  });

  test('values inside lists and maps arrive exact in every row', async () => {
    const rows = await pod.rows(`select
      [1.50::decimal(9,2) + i, null], [date '2026-01-01' + i::int], [timestamp '2026-01-01 10:00:00.123456' + interval (i) hour], [interval (i) day],
      [{d: date '2024-02-03' + i::int, n: 9007199254740993 + i}], [[i], [i + 0.5]], list_value('x'::blob, null), if(i = 1, null, range(i)),
      map {'k': 1.5::decimal(9,2) + i}, map {date '2024-02-03' + i::int: [1.5::decimal(9,2)]}, {l: [0.05::decimal(4,2) * i]}
      from range(3) t(i) order by i`);
    assert.deepEqual(rows, [0, 1, 2].map((i) => [
      [`${1 + i}.50`, null], [`2026-01-0${1 + i}`], [`2026-01-01T1${i}:00:00.123456`], [i ? `P${i}D` : 'PT0S'],
      [{ d: `2024-02-0${3 + i}`, n: String(9007199254740993n + BigInt(i)) }], [[`${i}.0`], [`${i}.5`]], ['eA==', null], [[], null, [0, 1]][i],
      { k: `${1 + i}.50` }, { [`2024-02-0${3 + i}`]: ['1.50'] }, { l: [['0.00', '0.05', '0.10'][i]] },
    ]));
    const [[one, two]] = (await pod.rows('select list(x order by x), list({v: x} order by x) from (select (i / 4)::decimal(9,2) as x from range(6) t(i))')) as [unknown[][]];
    const values = ['0.00', '0.25', '0.50', '0.75', '1.00', '1.25'];
    assert.deepEqual([one, two], [values, values.map((v) => ({ v }))]);
  });

  test('dates outside of four digit years', async () => {
    assert.deepEqual(await pod.rows(`select 'infinity'::date, '-infinity'::date, date '10000-01-01', date '0044-03-15 (BC)', date '0099-01-02'`), [
      ['infinity', '-infinity', '10000-01-01', '-000043-03-15', '0099-01-02'],
    ]);
  });

  test('intervals are right after the cut, and refused in Arrow', async () => {
    const cut = await pod.rows('select interval (i) day, {s: interval (i) second} from range(1500) t(i)', { max_rows: 1000 });
    assert.deepEqual(cut, Array.from({ length: 1000 }, (_, i) => [i ? `P${i}D` : 'PT0S', { s: `PT${i}S` }]));
    for (const sql of ['select interval 1 day as i', 'select [{i: interval 1 day}] as i']) {
      const res = await fetch(`${pod.url}/v1/query`, { method: 'POST', headers: { accept: 'application/vnd.apache.arrow.stream' }, body: JSON.stringify({ sql }) });
      const { error } = (await res.json()) as Answer;
      assert.deepEqual([res.status, error?.code], [400, 'sql']);
      assert.match(error?.message ?? '', /column i: INTERVAL .*VARCHAR/);
    }
  });

  test('the history of a table can be read by time and by snapshot', async () => {
    const { body } = await pod.get(`/v1/tables/${TABLE}`);
    assert.equal(body['snapshots'].length, 8);
    const third = body['snapshots'][5] as { id: string; at: string; rows: number };
    assert.equal(third.rows, 3750);
    const count = `select count(*), max(amount) from ${TABLE}`;
    const a = await pod.query(count, { snapshots: { [TABLE]: third.id } });
    assert.deepEqual(a.rows, [[3750, 3749]]);
    assert.equal(a.tables[TABLE]?.snapshot_id, third.id);
    assert.deepEqual(await pod.rows(count, { as_of: third.at }), [[3750, 3749]]);
    // The newest one again: the past must not stick.
    assert.deepEqual(await pod.rows(count), [[10_000, 9999]]);

    const early = await pod.query(count, { as_of: '2020-01-01T00:00:00Z' });
    assert.deepEqual([early.status, early.error?.code], [404, 'not_found']);
    const unknown = await pod.query(count, { snapshots: { [TABLE]: '1' } });
    assert.deepEqual([unknown.status, unknown.error?.code], [404, 'not_found']);
    // At the old snapshot the column was not there yet.
    const column = await pod.query(`select note from ${TABLE}`, { snapshots: { [TABLE]: third.id } });
    assert.equal(column.error?.code, 'sql');
  });

  test('the catalogue lists the tables', async () => {
    const { body } = await pod.get('/v1/tables');
    assert.equal(body['tables'].length, 1);
    const [t] = body['tables'];
    assert.deepEqual([t.name, t.rows, t.files, t.partitioning], [TABLE, 10_000, 8, ['day(_ts)']]);
    assert.deepEqual(t.columns.at(-1), { name: 'note', type: 'VARCHAR' });
    assert.equal((await pod.get('/v1/tables/bronze.nope')).status, 404);
    assert.equal((await pod.get('/v1/tables/..%2F..%2Fx')).status, 404);
  });

  test('only one SELECT gets through', async () => {
    const refused = async (sql: string, message: RegExp, code = 'sql') => {
      const a = await pod.query(sql);
      assert.equal(a.error?.code, code, sql);
      assert.match(a.error?.message ?? '', message, sql);
      return a;
    };
    for (const sql of [
      "copy (select 1) to 's3://lake/x.csv'",
      'create table x as select 1',
      `drop view ${TABLE}`,
      'set memory_limit = 0',
      "attach 'x.db'",
      'install httpfs',
      'pragma database_list',
    ]) {
      await refused(sql, /only a SELECT/);
    }
    await refused('select 1; select 2', /one statement/);
    assert.equal((await refused(`select 1 from from x`, /syntax error/)).error?.position, 14);
    assert.equal((await refused('select * from bronze.nope', /bronze\.nope does not exist/, 'not_found')).error?.table, 'bronze.nope');
    // Created, but nothing was committed yet: not the same as a table without rows.
    const created = 'bronze.payments_created';
    assert.equal((await refused(`select * from ${created}`, /does not exist/, 'not_found')).error?.table, created);
    assert.equal((await pod.get(`/v1/tables/${created}`)).body['error'].table, created);
    assert.deepEqual((await pod.get('/v1/tables')).body['tables'].map((t: { name: string }) => t.name), [TABLE]);
    assert.deepEqual(await pod.rows(`select id from ${created}`, { sources: { [created]: { columns: { id: 'VARCHAR' } } } }), []);
    await refused(`select nope from ${TABLE}`, /nope/);
    await refused("select * from read_csv('/etc/passwd')", /./);
    await refused("select * from read_csv('https://example.com/x.csv')", /./);
    await refused("select * from read_text('s3://lake/nope.txt')", /./, 'object_store');
    const { body } = await pod.get(`/v1/tables/${TABLE}`);
    await refused(`select * from (select * from iceberg_scan('s3://lake/${body['name']}'))`, /name the table/);
    assert.deepEqual(await pod.rows('select 1'), [[1]]);
  });

  test('functions that hide SQL or change the engine are refused', async () => {
    for (const call of [
      `query('select * from ${TABLE}')`,
      `query_table('${TABLE}')`,
      "json_execute_serialized_sql(json_serialize_sql('select 1'))",
      `histogram_values('${TABLE}', amount)`,
      `histogram(${TABLE}, amount)`,
      `pragma_table_info('${TABLE}')`,
      `pragma_show('${TABLE}')`,
      "enable_logging('QueryLog')",
      'disable_logging()',
      'truncate_duckdb_logs()',
      'enable_profiling()',
      'disable_profiling()',
      'checkpoint()',
      'force_checkpoint()',
      "iceberg_scan('s3://lake/x')",
      "set_iceberg_schema_properties('x', map {})",
      `system.main."QUERY_table"('${TABLE}')`,
    ]) {
      for (const sql of [`select * from ${call}`, `with t as (select 1 where exists (select * from ${call})) select * from t`]) {
        const a = await pod.query(sql);
        assert.deepEqual([a.status, a.error?.code], [400, 'sql'], sql);
        assert.match(a.error?.message ?? '', /cannot be called/, sql);
      }
    }
    assert.match((await pod.query(`select json_serialize_plan('from ${TABLE}')`)).error?.message ?? '', /cannot be called/);
    // The same names stand for other things in most statements.
    assert.deepEqual(await pod.rows('select histogram(i) from range(2) t(i)'), [[{ 0: 1, 1: 1 }]]);
    const names = "with query as (select 'query_table(1)' as checkpoint, {function_name: 'iceberg_scan'} as iceberg_scan) select query.*, 1 as query_table from query";
    assert.deepEqual(await pod.rows(names), [['query_table(1)', { function_name: 'iceberg_scan' }, 1]]);
  });

  test('nothing outside of the lake can be read', async () => {
    const seen: string[] = [];
    pod.fault = (req) => (seen.push(req.url ?? ''), false);
    // Where an object store and a URL read the same name in two ways, the pod must not ask at all.
    for (const outside of ['s3:///127.0.0.1/x.parquet', 's3://other/x.parquet', 's3://lake/../other/x.parquet', 's3://lake/./x.parquet', 's3://lakes/x.parquet']) {
      for (const sql of [`select * from read_text('${outside}')`, `select * from '${outside}'`, `select * from parquet_metadata(['${outside}'])`]) {
        const a = await pod.query(sql);
        assert.deepEqual([a.status, a.error?.code], [400, 'sql'], JSON.stringify([sql, a]));
      }
      const files = [{ path: outside, bytes: 100 }];
      const a = await pod.query(`select * from ${TABLE}`, { sources: { [TABLE]: { files } } });
      assert.deepEqual([a.status, a.error?.code], [400, 'bad_request'], JSON.stringify([outside, a]));
    }
    assert.equal((await pod.query('select * from bronze."../../other/x"')).status, 404);
    pod.fault = () => false;
    assert.deepEqual(seen, []);
  });

  test('objects that are not there cost no memory', async () => {
    const before = (await pod.get('/metrics.json')).body['memoryBytes'] as number;
    for (let i = 0; i < 40; i++) {
      const a = await pod.query(`select * from read_text('s3://lake/none/${i}')`);
      assert.deepEqual([a.status, a.error?.code], [502, 'object_store'], JSON.stringify(a));
    }
    const after = (await pod.get('/metrics.json')).body['memoryBytes'] as number;
    assert.ok(after - before < 32 << 20, `${before} to ${after}`);
  });

  test('a bad request says which field is wrong', async () => {
    for (const [body, message] of [
      ['{', /JSON object/],
      ['{}', /sql/],
      ['{"sql":"select 1","max_rows":0}', /max_rows/],
      ['{"sql":"select 1","timeout_ms":1e9}', /timeout_ms/],
      ['{"sql":"select 1","as_of":"yesterday"}', /as_of/],
      ['{"sql":"select 1","snapshots":{"bronze.x":5}}', /snapshots/],
      ['{"sql":"select 1","limit":5}', /unknown field limit/],
      ['{"sql":"select 1","id":"a b"}', /id/],
    ] as const) {
      const res = await fetch(`${pod.url}/v1/query`, { method: 'POST', body });
      const { error } = (await res.json()) as Answer;
      assert.equal(res.status, 400, body);
      assert.match(error?.message ?? '', message);
    }
    assert.equal((await fetch(`${pod.url}/v1/query`)).status, 405);
    assert.equal((await fetch(`${pod.url}/v1/query/%`, { method: 'DELETE' })).status, 400);
    assert.equal((await pod.get('/v1/tables/%zz')).body['error'].code, 'bad_request');
    const long = JSON.stringify({ sql: `select 1 --${' '.repeat(5 << 20)}` });
    for (const route of ['query', 'build', 'lineage']) {
      const res = await fetch(`${pod.url}/v1/${route}`, { method: 'POST', body: long });
      const { error } = (await res.json()) as Answer;
      assert.deepEqual([res.status, error?.code, error?.message], [400, 'bad_request', 'the body is larger than 4 MiB'], route);
    }
    assert.deepEqual(await pod.rows(`select 1 --${' '.repeat(3 << 20)}`), [[1]]);
  });

  test('a result stops at max_rows and says so', async () => {
    const some = await pod.query(`select amount from ${TABLE} order by amount`, { max_rows: 5000 });
    assert.deepEqual([some.row_count, some.rows.length, some.truncated], [5000, 5000, true]);
    assert.deepEqual(some.rows[4999], [4999]);
    const all = await pod.query(`select amount from ${TABLE}`, { max_rows: 10_000 });
    assert.deepEqual([all.row_count, all.truncated], [10_000, false]);
    const none = await pod.query(`select amount from ${TABLE} where amount < 0`);
    assert.deepEqual([none.rows, none.columns, none.truncated], [[], [{ name: 'amount', type: 'BIGINT' }], false]);
    // Without a limit this one would take the memory of the pod.
    assert.deepEqual((await pod.query('select * from range(1000000000)', { max_rows: 3 })).rows, [[0], [1], [2]]);
    assert.deepEqual(await pod.rows('select 1'), [[1]]);
  });

  test('a result stops at 32 MiB, also in the middle of a batch', async () => {
    const long = await pod.query("select repeat('x', 60000) || i as long, [i] from range(2048) t(i)", { max_rows: 5000 });
    assert.deepEqual([long.status, long.truncated, long.row_count], [200, true, Math.floor((32 << 20) / 60_011)], JSON.stringify(long.error));
    assert.deepEqual([long.rows.length, long.rows[500]?.[0]], [long.row_count, 'x'.repeat(60_000) + '500']);
    // The rows before a very long one still arrive.
    const uneven = await pod.query("select if(i = 3, repeat('x', 40000000), 'y') from range(10) t(i)");
    assert.deepEqual([uneven.rows, uneven.truncated], [[['y'], ['y'], ['y']], true]);
    const single = await pod.query("select [repeat('x', 40000000)]");
    assert.deepEqual([single.status, single.error?.code], [413, 'out_of_memory']);
    // An array of a fixed length only has a form in Arrow.
    const sql = 'select range(i, i + 1000)::bigint[1000] from range(5000) t(i)';
    const res = await fetch(`${pod.url}/v1/query`, { method: 'POST', headers: { accept: 'application/vnd.apache.arrow.stream' }, body: JSON.stringify({ sql, max_rows: 5000 }) });
    assert.equal(tableFromIPC(await res.arrayBuffer()).numRows, Math.floor((32 << 20) / 8000));
  });

  test('Arrow has the same rows', async () => {
    const sql = `select amount, status from ${TABLE} order by amount`;
    const res = await fetch(`${pod.url}/v1/query`, { method: 'POST', headers: { accept: 'application/vnd.apache.arrow.stream' }, body: JSON.stringify({ sql, max_rows: 3000 }) });
    assert.equal(res.status, 200);
    const about = JSON.parse(res.headers.get('x-query') ?? '') as Answer;
    assert.deepEqual([about.row_count, about.truncated], [3000, true]);
    const table = tableFromIPC(await res.arrayBuffer());
    assert.equal(table.numRows, 3000);
    assert.deepEqual([table.getChild('amount')?.get(2999), table.getChild('status')?.get(2999)], [2999n, 'declined']);
  });

  test('a query ends by time, by its id and when the client goes away', async () => {
    const late = await pod.query(ENDLESS, { timeout_ms: 200 });
    assert.deepEqual([late.status, late.error?.code], [504, 'timeout']);

    const before = (await pod.get('/metrics.json')).body['queries'] as number;
    const running = pod.query(ENDLESS, { id: 'mine' });
    await pod.until((m) => (m['queries'] ?? 0) > before);
    const twin = await pod.query('select 1', { id: 'mine' });
    assert.equal(twin.error?.code, 'bad_request');
    assert.equal((await fetch(`${pod.url}/v1/query/mine`, { method: 'DELETE' })).status, 204);
    assert.deepEqual([(await running).status, (await running).error?.code], [409, 'cancelled']);
    assert.equal((await fetch(`${pod.url}/v1/query/mine`, { method: 'DELETE' })).status, 404);

    const client = new AbortController();
    const gone = pod.query(ENDLESS, {}, client.signal);
    await pod.until((m) => (m['queries'] ?? 0) > before + 1);
    client.abort();
    await assert.rejects(gone);
    // Answers only when the abandoned query left the engine.
    assert.deepEqual(await pod.rows('select 1', { timeout_ms: 5000 }), [[1]]);
  });

  test('queries wait in order, and too many are refused', async () => {
    const before = (await pod.get('/metrics.json')).body['queries'] as number;
    const first = pod.query(ENDLESS, { id: 'first' });
    await pod.until((m) => (m['queries'] ?? 0) > before);
    const waiting = Array.from({ length: 8 }, (_, i) => pod.query(`select ${i}`));
    await pod.until((m) => m['waiting'] === 8);
    const extra = await pod.query('select 9');
    assert.deepEqual([extra.status, extra.error?.code], [429, 'busy']);
    await fetch(`${pod.url}/v1/query/first`, { method: 'DELETE' });
    assert.equal((await first).status, 409);
    assert.deepEqual((await Promise.all(waiting)).map((a) => a.rows), Array.from({ length: 8 }, (_, i) => [[i]]));
  });

  test('a waiting query can be cancelled without stopping the one in progress', async () => {
    const before = (await pod.get('/metrics.json')).body['queries'] as number;
    const first = pod.query(ENDLESS, { id: 'first' });
    await pod.until((m) => (m['queries'] ?? 0) > before);
    const second = pod.query('select 2', { id: 'second' });
    await pod.until((m) => m['waiting'] === 1);
    const third = pod.query('select 3');
    await pod.until((m) => m['waiting'] === 2);
    await fetch(`${pod.url}/v1/query/second`, { method: 'DELETE' });
    assert.equal((await second).status, 409);
    // If the third one had started with the first still in the engine, it would have an answer by now.
    await pod.until((m) => m['waiting'] === 1);
    assert.equal((await pod.get('/metrics.json')).body['queries'], before + 1);
    await fetch(`${pod.url}/v1/query/first`, { method: 'DELETE' });
    assert.equal((await first).status, 409);
    assert.deepEqual((await third).rows, [[3]]);
  });
});

describe('query with files and an object store that fail', () => {
  const assets = path.join(work, 'assets-of-the-failures');
  let pod: Pod;
  before(async () => {
    await cp(path.join(work, 'assets'), assets, { recursive: true });
    pod = await Pod.start(['-rows', '12000', '-files', '12', '-days', '12'], { SHUTDOWN_DELAY: '1.5s500ms' }, assets);
  });
  after(() => pod?.close());

  // The first one here: later queries need the time zones too.
  test('time zones that did not load once are loaded by the next query', async () => {
    const file = path.join(assets, 'icu.duckdb_extension.wasm');
    const sql = "select '2024-10-04 10:00:00Z'::timestamptz::date";
    await rename(file, `${file}.gone`);
    assert.equal((await pod.query(sql)).status, 500);
    await rename(`${file}.gone`, file);
    assert.deepEqual(await pod.rows(sql), [['2024-10-04']]);
  });

  for (const [name, fault] of Object.entries<Fault>({
    'an error': (_req, res) => (res.writeHead(503).end('<Error><Code>SlowDown</Code></Error>'), true),
    'a connection that breaks': (req) => (req.socket.destroy(), true),
    'the wrong range': (_req, res) => (res.writeHead(206, { 'content-range': 'bytes 0-1/2', 'content-length': '3' }).end('abc'), true),
  })) {
    test(`${name} reaches the client, and the next query is right`, async () => {
      // Each fault gets the file of another day, far enough from what was read ahead for the others.
      const day = ['an error', 'a connection that breaks', 'the wrong range'].indexOf(name) * 4;
      const sql = `select count(*), sum(amount) from ${TABLE} where _ts >= timestamptz '2024-10-04' + interval ${day} days and _ts < timestamptz '2024-10-05' + interval ${day} days`;
      let hits = 0;
      pod.fault = (req, res) => /\.parquet$/.test(req.url ?? '') && hits++ === 0 && fault(req, res);
      const bad = await pod.query(sql);
      assert.deepEqual([bad.status, bad.error?.code, hits > 0], [502, 'object_store', true], JSON.stringify(bad));
      pod.fault = () => false;
      const first = day * 1000;
      assert.deepEqual(await pod.rows(sql), [[1000, 1000 * first + 499_500]]);
    });
  }

  test('a store that does not answer does not hold a query past its time', async () => {
    const held: ServerResponse[] = [];
    pod.fault = (_req, res) => (held.push(res), true);
    const a = await pod.query(`select max(status) from ${TABLE}`, { timeout_ms: 300 });
    assert.ok(held.length > 0);
    assert.deepEqual([a.status, a.error?.code], [504, 'timeout']);
    pod.fault = () => false;
    for (const res of held) res.destroy();
    assert.deepEqual(await pod.rows(`select max(status) from ${TABLE}`), [['declined']]);
  });

  // The last one here: the pod is gone after it.
  test('a pod that is asked to stop is not ready and still answers for a while', async () => {
    const exit = pod.exit();
    pod.process.kill('SIGTERM');
    for (const end = Date.now() + 900; (await fetch(`${pod.url}/readyz`)).status !== 503; ) assert.ok(Date.now() < end);
    assert.deepEqual(await pod.rows('select 1'), [[1]]);
    assert.equal(await exit, 0);
    const wrong = run(process.execPath, [path.join(root, 'images/query/node.ts'), assets], { env: { ...process.env, SHUTDOWN_DELAY: 'soon' } });
    await assert.rejects(wrong, /SHUTDOWN_DELAY must be a time/);
  });
});

describe('what the builder of the models uses', () => {
  let pod: Pod;
  before(async () => void (pod = await Pod.start(['-rows', '3000', '-files', '3', '-days', '3', '-signed'], { AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'secret' })));
  after(() => pod.close());
  const post = async (route: string, body: Record<string, unknown>): Promise<{ status: number; body: Record<string, any> }> => {
    const res = await fetch(`${pod.url}/v1/${route}`, { method: 'POST', body: JSON.stringify(body) });
    return { status: res.status, body: (await res.json()) as Record<string, any> };
  };
  const folder = 's3://lake/silver/copy/data';

  test('a SELECT becomes one Parquet file per partition, which a query can read', async () => {
    const built = await post('build', {
      sql: `select id, amount, _ts from ${TABLE} where amount >= 500`,
      folder,
      field_ids: { id: 7, amount: 3, _ts: 9 },
      partition_by: 'epoch_us(_ts) // 86400000000',
    });
    assert.equal(built.status, 200, JSON.stringify(built.body));
    const files = built.body['files'] as { path: string; bytes: number; rows: number; partition: string }[];
    assert.deepEqual(files.map((f) => [f.partition, f.rows]), [['20000', 500], ['20001', 1000], ['20002', 1000]]);
    const read = (list: typeof files): Record<string, unknown> => ({ sources: { 'silver.copy': { files: list.map(({ path, bytes }) => ({ path, bytes })) } } });
    assert.deepEqual(await pod.rows('select count(*), min(amount), max(id) from silver.copy', read(files)), [[2500, 500, 'p999']]);
    assert.deepEqual(await pod.rows('select min(amount) from silver.copy', read(files.slice(1))), [[1000]]);
    const ids = await pod.rows(`select name, field_id from parquet_schema('${files[0]?.path}') where field_id is not null order by 2`);
    assert.deepEqual(ids, [['amount', 3], ['id', 7], ['_ts', 9]]);
    // The name still means nothing without the files.
    assert.equal((await pod.query('select 1 from silver.copy')).status, 404);
  });

  test('a declared column is there with its type, whatever the table has', async () => {
    const columns = { amount: 'VARCHAR', refunded: 'BOOLEAN', id: 'VARCHAR' };
    const a = await pod.query(`select amount, refunded, id from ${TABLE} order by _lsn limit 1`, { sources: { [TABLE]: { columns } } });
    assert.deepEqual([a.columns.map((c) => c.type), a.rows], [['VARCHAR', 'BOOLEAN', 'VARCHAR'], [['0', null, 'p0']]], JSON.stringify(a));
    for (const source of [{ columns }, { files: [], columns }]) {
      const empty = await pod.query('select * from bronze.nothing', { sources: { 'bronze.nothing': source } });
      assert.deepEqual([empty.columns.map((c) => c.name), empty.rows], [['amount', 'refunded', 'id'], []], JSON.stringify(empty));
    }
    // The next query sees the table as it is.
    assert.deepEqual(await pod.rows(`select amount from ${TABLE} order by _lsn limit 1`), [[0]]);
  });

  test('lineage has what a value depends on and nothing else', async () => {
    const { status, body } = await post('lineage', {
      sql: `with t as (select id, amount * rate as total, note from silver.a join silver.b using (currency) where kind = 'x')
            select id, max(total) as total, 1 as one from t group by id`,
      sources: {
        'silver.a': { columns: { id: 'VARCHAR', amount: 'BIGINT', currency: 'VARCHAR', note: 'VARCHAR', kind: 'VARCHAR' } },
        'silver.b': { columns: { currency: 'VARCHAR', rate: 'DOUBLE', at: 'DATE' } },
      },
    });
    assert.equal(status, 200, JSON.stringify(body));
    const rows = ['silver.a.currency', 'silver.a.id', 'silver.a.kind', 'silver.b.currency'];
    assert.deepEqual(body['columns'], { id: rows, total: [...rows, 'silver.a.amount', 'silver.b.rate'].sort(), one: rows });
    assert.deepEqual(body['rows'], rows);
    assert.deepEqual(await pod.rows(`select count(*) from ${TABLE} where amount < 10`), [[10]]);
  });

  test('bad requests write nothing', async () => {
    const good = { sql: `select id from ${TABLE}`, folder, field_ids: { id: 1 } };
    let written = 0;
    pod.fault = (req) => (written += Number(req.method === 'PUT'), false);
    for (const [change, status, code] of [
      [{ folder: 's3://lake/silver/copy/metadata' }, 400, 'bad_request'],
      [{ folder: 's3://lake/silver/../x/data' }, 400, 'bad_request'],
      [{ folder: 's3://other/silver/copy/data' }, 400, 'bad_request'],
      [{ folder: 's3://../silver/copy/data' }, 400, 'bad_request'],
      [{ field_ids: {} }, 400, 'bad_request'],
      [{ field_ids: { other: 1 } }, 400, 'sql'],
      [{ partition_by: '1) as x from y; drop table z; --' }, 400, 'sql'],
      [{ partition_by: `(select count(*) from query_table('${TABLE}'))` }, 400, 'sql'],
      [{ partition_by: '(select count(*) from silver.none)' }, 404, 'not_found'],
      [{ sql: "copy (select 1) to 's3://lake/x.parquet'" }, 400, 'sql'],
      [{ sql: `select id from ${TABLE}) union all (select 'x', null` }, 400, 'sql'],
      [{ sql: 'select id from silver.none' }, 404, 'not_found'],
      [{ sources: { [TABLE]: { files: [{ path: 's3://lake/a.csv', bytes: 1 }] } } }, 400, 'bad_request'],
      [{ sources: { [TABLE]: { files: [], snapshot: '1' } } }, 400, 'bad_request'],
      [{ sources: { [TABLE]: { files: [] } } }, 400, 'bad_request'],
    ] as const) {
      const got = await post('build', { ...good, ...change });
      assert.deepEqual([got.status, got.body['error']?.code], [status, code], JSON.stringify([change, got.body]));
    }
    assert.equal(written, 0);
    pod.fault = (req, res) => req.method === 'PUT' && (res.writeHead(503).end(), true);
    const refused = await post('build', good);
    assert.deepEqual([refused.status, refused.body['error']?.code], [502, 'object_store']);
    pod.fault = () => false;
    assert.equal((await post('build', good)).status, 200);
  });

  test('today needs no time zones', async () => {
    const a = await pod.query('select current_date = today(), current_date::varchar');
    // Loading them would show as a second pass.
    assert.deepEqual([a.rows, a.stats.passes], [[[true, new Date().toISOString().slice(0, 10)]], 1]);
  });

  // The last one here: the pod is gone after it.
  test('a pod whose engine broke says so and ends', { timeout: 60_000 }, async () => {
    const exit = pod.exit();
    // A client that never sends the rest of its request does not hold it.
    const slow = connect(Number(new URL(pod.url).port), '127.0.0.1').on('error', () => {});
    slow.write('POST /v1/query HTTP/1.1\r\nhost: query\r\ncontent-length: 9\r\n\r\n{');
    const first = pod.query(ENDLESS, { id: 'first' });
    await pod.until((m) => m['waiting'] === 0);
    const answers = [DEEP, 'select 1', `select count(*) from ${TABLE}`].map((sql) => pod.query(sql));
    await pod.until((m) => m['waiting'] === 3);
    await fetch(`${pod.url}/v1/query/first`, { method: 'DELETE' });
    assert.equal((await first).status, 409);
    for (const a of await Promise.all(answers)) assert.deepEqual([a.status, a.error?.code], [503, 'starting'], JSON.stringify(a));
    assert.equal(await exit, 1);
  });
});

test('a table can have hundreds of commits', async () => {
  // Their manifest is longer than 16 KiB, which is how much DuckDB-Wasm reads at a time.
  const pod = await Pod.start(['-rows', '2000', '-files', '200', '-days', '4']);
  try {
    let metadata = '';
    pod.fault = (req) => (/\.metadata\.json$/.test(req.url ?? '') && (metadata = `s3:/${req.url}`), false);
    const count = `select count(*), max(amount) from ${TABLE}`;
    assert.deepEqual(await pod.rows(count), [[2000, 1999]]);
    // Cut while it still has the metadata open, which the next query drops.
    const lines = `read_csv(repeat(['${metadata}'], 10), delim = '~', quote = '', header = false, columns = {line: 'VARCHAR'})`;
    const cut = await pod.query(`select length(line) from ${lines}, (select count(*) from ${TABLE})`, { max_rows: 1 });
    assert.deepEqual([cut.status, cut.truncated], [200, true], JSON.stringify(cut.error));
    const { body } = await pod.get(`/v1/tables/${TABLE}`);
    const snapshots = body['snapshots'] as { id: string; rows: number }[];
    assert.equal(snapshots.length, 200);
    for (const { id, rows } of [snapshots[1]!, snapshots[100]!, snapshots[199]!]) {
      assert.deepEqual(await pod.rows(count, { snapshots: { [TABLE]: id } }), [[rows, rows - 1]]);
    }
  } finally {
    await pod.close();
  }
});

test('a query reads no more than the cache holds', async () => {
  const pod = await Pod.start(['-rows', '4000000', '-files', '2'], { QUERY_CACHE_MIB: '1', QUERY_MEMORY_MIB: '32' });
  try {
    const big = await pod.query(`select max(id), max(amount), max(_lsn), max(_ts) from ${TABLE}`);
    assert.deepEqual([big.status, big.error?.code], [413, 'too_much_data'], JSON.stringify(big));
    assert.deepEqual(await pod.rows(`select count(*) from ${TABLE}`), [[4_000_000]]);
    const heavy = await pod.query('select list(range) from range(30000000)');
    assert.deepEqual([heavy.status, heavy.error?.code], [413, 'out_of_memory'], JSON.stringify(heavy));
    assert.deepEqual(await pod.rows('select 1'), [[1]]);
  } finally {
    await pod.close();
  }
});

test('requests are signed when there are credentials', async () => {
  const keys = { AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'secret', AWS_REGION: 'us-east-1' };
  const pod = await Pod.start(['-rows', '100', '-signed'], keys);
  try {
    assert.deepEqual(await pod.rows(`select count(*) from ${TABLE}`), [[100]]);
    assert.equal((await pod.get('/v1/tables')).body['tables'].length, 1);
  } finally {
    await pod.close();
  }
  const wrong = await Pod.start(['-rows', '100', '-signed'], { ...keys, AWS_SECRET_ACCESS_KEY: 'other' });
  try {
    assert.equal((await wrong.query(`select count(*) from ${TABLE}`)).status, 502);
  } finally {
    await wrong.close();
  }
});

test('in a browser the last answers leave before the pod ends', async () => {
  const nets: { page: Network; pod: Network } = {
    page: new Network('page', (m) => m.t === 'dial' && nets.pod.handle({ t: 'conn', id: m.id, port: m.port, from: 'page', via: m.via })),
    pod: new Network('pod', () => {}),
  };
  const ready = Promise.withResolvers<void>();
  const stopping = new AbortController().signal;
  const pod: PodSpec = { name: 'query', image: 'query', args: [], env: {}, memoryMiB: 384, labels: {} };
  const ended = runInBrowser({
    pod,
    net: nets.pod,
    stopping,
    log: (l) => void (l.startsWith('ready') && ready.resolve()),
    asset: String,
    fetchAsset: async (name) => new Response(await readFile(path.join(work, 'assets', name)), { headers: { 'content-type': 'application/wasm' } }),
  }).finally(() => nets.pod.close());
  await Promise.race([ready.promise, ended]);
  const ask = (sql: string) => request(nets.page, 'query', '/v1/query', { method: 'POST', body: JSON.stringify({ sql }) });
  const answers = Promise.all([DEEP, 'select 1'].map(async (sql) => ((await (await ask(sql)).json()) as Answer).error?.code));
  await assert.rejects(ended, /the engine stopped/);
  assert.deepEqual(await answers, ['starting', 'starting']);
});
