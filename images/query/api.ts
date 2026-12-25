// The HTTP API of the query pod, without its transport. docs/contracts.md
// describes the routes.

import { BadStatement, Busy, Cancelled, ObjectError, TimedOut, toArrow, type Engine, type Result } from './engine.ts';
import { EngineDied, SqlError } from './duckdb.ts';
import { columns, NoSuchTable, partitioning, snapshots, version, type Table } from './lake.ts';
import { TooMuchData } from './pages.ts';
import { BadRequest, parseBuild, parseLineage, parseQuery } from './requests.ts';
import { appendRows, resultColumns, UnsupportedType } from './result.ts';

/** What the transport hands over. A request of runtime/src/http.ts fits. */
export interface ApiRequest {
  method: string;
  url: URL;
  headers: Headers;
  /** Fails with BadRequest when the body is too long to read. */
  json(): Promise<unknown>;
  signal: AbortSignal;
}

const ARROW = 'application/vnd.apache.arrow.stream';

/** Answers requests from the start; the ones that need the engine get 503 until it is ready. */
export function api(engine: () => Engine | null): (req: ApiRequest) => Promise<Response> {
  const running = new Map<string, AbortController>();

  async function query(req: ApiRequest, e: Engine): Promise<Response> {
    const q = parseQuery(await body(req), e.lake.bucket);
    if (running.has(q.id)) throw new BadRequest(`a query with the id ${q.id} is running`);
    const cancel = new AbortController();
    running.set(q.id, cancel);
    try {
      const signal = AbortSignal.any([cancel.signal, req.signal]);
      const result = await e.query({ ...q, signal, trace: req.headers.get('traceparent') ?? undefined });
      return (req.headers.get('accept') ?? '').includes(ARROW) ? arrow(q.id, result) : Response.json(json(q.id, result));
    } finally {
      running.delete(q.id);
    }
  }

  return async (req) => {
    const { method, url } = req;
    const path = url.pathname;
    const e = engine();
    try {
      const allow = (...methods: string[]): void => {
        if (!methods.includes(method)) throw new MethodNotAllowed(methods.join(', '));
      };
      if (path === '/healthz') return new Response('ok\n');
      if (path === '/readyz') return e ? new Response('ok\n') : new Response('starting\n', { status: 503 });
      if (!e) return problem(503, 'starting', 'the engine is starting', { 'retry-after': '1' });
      if (path === '/metrics.json') return Response.json(e.metrics());
      if (path === '/v1/query') {
        allow('POST');
        return await query(req, e);
      }
      if (path === '/v1/build' || path === '/v1/lineage') {
        allow('POST');
        const fields = await body(req);
        const more = { signal: req.signal, trace: req.headers.get('traceparent') ?? undefined };
        const { bucket } = e.lake;
        return Response.json(await (path === '/v1/build' ? e.build({ ...parseBuild(fields, bucket), ...more }) : e.lineage({ ...parseLineage(fields, bucket), ...more })));
      }
      const running_ = /^\/v1\/query\/([^/]+)$/.exec(path);
      if (running_) {
        allow('DELETE');
        const id = decodeURIComponent(running_[1] ?? '');
        const cancel = running.get(id);
        if (!cancel) return problem(404, 'not_found', `no query ${id} is running`);
        cancel.abort();
        return new Response(null, { status: 204 });
      }
      const trace = req.headers.get('traceparent') ?? undefined;
      if (path === '/v1/tables') {
        allow('GET', 'HEAD');
        const names = await e.lake.names(req.signal, trace);
        const tables = await Promise.all(names.map((n) => e.lake.open(n, req.signal, trace)));
        return Response.json({ tables: tables.filter(exists).map(describe) });
      }
      const one = /^\/v1\/tables\/([^/]+)$/.exec(path);
      if (one) {
        allow('GET', 'HEAD');
        const name = decodeURIComponent(one[1] ?? '');
        const table = await e.lake.open(name, req.signal, trace);
        if (!exists(table)) throw new NoSuchTable(`table ${name} does not exist`, name);
        return Response.json({ ...describe(table), snapshots: snapshots(table) });
      }
      return problem(404, 'not_found', `no route ${path}`);
    } catch (err) {
      return failure(err);
    }
  };
}

/** The body of a request, or null when it is not JSON. */
async function body(req: ApiRequest): Promise<unknown> {
  try {
    return await req.json();
  } catch (err) {
    if (err instanceof BadRequest) throw err;
    return null;
  }
}

/** Without a pointer, or without a first version, a table is still being created. */
function exists(table: Table | null): table is Table {
  return table !== null && version(table, {}).snapshot !== null;
}

class MethodNotAllowed extends Error {}

function problem(status: number, code: string, message: string, headers: Record<string, string> = {}, extra: Record<string, unknown> = {}): Response {
  return Response.json({ error: { code, message, ...extra } }, { status, headers });
}

function failure(err: unknown): Response {
  const message = err instanceof Error ? err.message : String(err);
  if (err instanceof MethodNotAllowed) return problem(405, 'method_not_allowed', `use ${message}`, { allow: message });
  if (err instanceof BadRequest || err instanceof URIError) return problem(400, 'bad_request', message);
  if (err instanceof BadStatement) return problem(400, 'sql', message, {}, err.position === undefined ? {} : { position: err.position });
  if (err instanceof UnsupportedType) return problem(400, 'sql', message);
  if (err instanceof NoSuchTable) return problem(404, 'not_found', message, {}, err.table === undefined ? {} : { table: err.table });
  if (err instanceof Cancelled) return problem(409, 'cancelled', message);
  if (err instanceof TooMuchData) return problem(413, 'too_much_data', message);
  if (err instanceof Busy) return problem(429, 'busy', message, { 'retry-after': '1' });
  if (err instanceof EngineDied) return problem(503, 'starting', message, { 'retry-after': '1' });
  if (err instanceof TimedOut) return problem(504, 'timeout', message);
  if (err instanceof ObjectError) return problem(502, 'object_store', message);
  if (err instanceof SqlError) return err.kind === 'Out of Memory' ? problem(413, 'out_of_memory', message) : problem(400, 'sql', message);
  return problem(500, 'internal', message);
}

function json(id: string, r: Result): Record<string, unknown> {
  const rows: unknown[][] = [];
  const names = resultColumns(r.schema);
  for (const batch of r.batches) {
    const vectors = r.schema.fields.map((_, k) => batch.getChildAt(k)).filter((v) => v !== null);
    appendRows(rows, vectors, batch.numRows);
  }
  return { id, columns: names, rows, row_count: r.rows, truncated: r.truncated, tables: r.tables, stats: r.stats };
}

/** The same answer with the rows in Arrow, and the rest in a header. */
function arrow(id: string, r: Result): Response {
  const about = { id, row_count: r.rows, truncated: r.truncated, tables: r.tables, stats: r.stats };
  return new Response(toArrow(r).slice(), { headers: { 'content-type': ARROW, 'x-query': JSON.stringify(about) } });
}

function describe(table: Table): Record<string, unknown> {
  const { snapshot } = version(table, {});
  const total = (key: string): number => Number(snapshot?.summary?.[key] ?? 0);
  return {
    name: table.name,
    columns: columns(table),
    partitioning: partitioning(table),
    rows: total('total-records'),
    files: total('total-data-files'),
    bytes: total('total-files-size'),
    snapshot_id: snapshot?.['snapshot-id'] ?? null,
    updated_at: snapshot ? new Date(snapshot['timestamp-ms']).toISOString() : null,
  };
}
