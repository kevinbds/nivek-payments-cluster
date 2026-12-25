// The bodies of the requests, checked. docs/contracts.md describes the fields.

import type { Build, File, Query, Source } from './engine.ts';
import { inBucket } from './objects.ts';

const DEFAULT_ROWS = 1000;
const MAX_ROWS = 100_000;
const DEFAULT_TIMEOUT_MS = 30_000;
const MAX_TIMEOUT_MS = 120_000;

export class BadRequest extends Error {}

type Fields = Record<string, unknown>;
/** What the body says. The transport adds the rest. */
type Body<T> = Omit<T, 'signal' | 'trace'>;

export function parseQuery(body: unknown, bucket: string): Body<Query> & { id: string } {
  const { id, max_rows, as_of, snapshots, ...rest } = fields('the body', body);
  const common = parseCommon(rest, bucket);
  if (id !== undefined && (typeof id !== 'string' || !/^[\w.-]{1,100}$/.test(id))) throw new BadRequest('id must have 1 to 100 letters, digits, dots, dashes or underscores');
  let asOf: number | undefined;
  if (as_of !== undefined) {
    asOf = typeof as_of === 'string' && /^\d{4}-\d\d-\d\dT.*(Z|[+-]\d\d:\d\d)$/.test(as_of) ? Date.parse(as_of) : NaN;
    if (Number.isNaN(asOf)) throw new BadRequest('as_of must be a time such as 2026-01-31T10:00:00Z');
  }
  const { sources } = common;
  for (const [name, id] of Object.entries(fields('snapshots', snapshots ?? {}))) sources[name] = { ...sources[name], snapshot: snapshotId(`snapshots.${name}`, id) };
  return { ...common, id: id ?? crypto.randomUUID(), maxRows: limited('max_rows', max_rows, DEFAULT_ROWS, MAX_ROWS), asOf };
}

export function parseBuild(body: unknown, bucket: string): Body<Build> {
  const { folder, field_ids, partition_by, ...rest } = fields('the body', body);
  const common = parseCommon(rest, bucket);
  if (typeof folder !== 'string' || !inBucket(bucket, folder) || !/^s3:\/\/[\w.-]+\/\w+\/\w+\/data$/.test(folder)) throw new BadRequest('folder must be the data folder of a table, such as s3://lake/gold/daily/data');
  if (partition_by !== undefined && typeof partition_by !== 'string') throw new BadRequest('partition_by must be an expression');
  const ids = Object.entries(fields('field_ids', field_ids)).map(([name, id]): [string, number] => {
    if (typeof id !== 'number' || !Number.isInteger(id) || id < 1) throw new BadRequest(`field_ids.${name} must be a positive integer`);
    return [name, id];
  });
  if (ids.length === 0) throw new BadRequest('field_ids must name the columns to write');
  return { ...common, folder, fieldIds: Object.fromEntries(ids), partitionBy: partition_by };
}

export function parseLineage(body: unknown, bucket: string): ReturnType<typeof parseCommon> {
  return parseCommon(fields('the body', body), bucket);
}

function parseCommon({ sql, timeout_ms, sources, ...rest }: Fields, bucket: string): { sql: string; timeoutMs: number; sources: Record<string, Source> } {
  known('', rest);
  if (typeof sql !== 'string' || sql.trim() === '') throw new BadRequest('sql must be a text');
  const all = Object.entries(fields('sources', sources ?? {})).map(([name, source]) => [name, parseSource(`sources.${name}`, source, bucket)]);
  return { sql, timeoutMs: limited('timeout_ms', timeout_ms, DEFAULT_TIMEOUT_MS, MAX_TIMEOUT_MS), sources: Object.fromEntries(all) as Record<string, Source> };
}

function parseSource(field: string, value: unknown, bucket: string): Source {
  const { snapshot, files, columns, ...rest } = fields(field, value);
  known(`${field}.`, rest);
  if (snapshot !== undefined && files !== undefined) throw new BadRequest(`${field} has a snapshot and files: choose one`);
  const typed = Object.entries(fields(`${field}.columns`, columns ?? {})).map(([column, type]): [string, string] => {
    if (typeof type !== 'string' || !/^[A-Z][A-Z ]*(\(\d+, ?\d+\))?$/.test(type)) throw new BadRequest(`${field}.columns.${column} must be a type such as BIGINT`);
    return [column, type];
  });
  if (files !== undefined && !Array.isArray(files)) throw new BadRequest(`${field}.files must be a list`);
  if (files?.length === 0 && typed.length === 0) throw new BadRequest(`${field} has no files, so it has to declare its columns`);
  return {
    snapshot: snapshot === undefined ? undefined : snapshotId(`${field}.snapshot`, snapshot),
    files: files?.map((file: unknown, i): File => {
      const { path, bytes, ...rest } = fields(`${field}.files[${i}]`, file);
      known(`${field}.files[${i}].`, rest);
      if (typeof path !== 'string' || !inBucket(bucket, path) || !path.endsWith('.parquet')) throw new BadRequest(`${field}.files[${i}].path must be a Parquet file of the lake`);
      if (typeof bytes !== 'number' || !Number.isInteger(bytes) || bytes < 1) throw new BadRequest(`${field}.files[${i}].bytes must be the size of the file`);
      return { path, bytes };
    }),
    columns: typed.length ? Object.fromEntries(typed) : undefined,
  };
}

function known(prefix: string, rest: Fields): void {
  const [unknown] = Object.keys(rest);
  if (unknown !== undefined) throw new BadRequest(`unknown field ${prefix}${unknown}`);
}

function fields(name: string, value: unknown): Fields {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) throw new BadRequest(`${name} must be a JSON object`);
  return value as Fields;
}

function limited(name: string, value: unknown, standard: number, most: number): number {
  if (value === undefined) return standard;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > most) throw new BadRequest(`${name} must be an integer from 1 to ${most}`);
  return value;
}

function snapshotId(field: string, value: unknown): string {
  if (typeof value !== 'string' || !/^\d+$/.test(value)) throw new BadRequest(`${field} must be the id of a snapshot, as text`);
  return value;
}
