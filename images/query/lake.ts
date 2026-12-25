// The catalogue: the Iceberg tables in s3://<bucket>/<namespace>/<name>, each
// one named by its pointer object. See the Lake section of docs/contracts.md.

import type { Objects } from './objects.ts';

export const NAMESPACES = ['bronze', 'silver', 'gold'];

interface Field {
  id: number;
  name: string;
  required: boolean;
  type: unknown;
  doc?: string;
}

interface RawSnapshot {
  'snapshot-id': string;
  'timestamp-ms': number;
  'manifest-list': string;
  'schema-id'?: number;
  summary?: Record<string, string>;
}

interface Metadata {
  'current-snapshot-id'?: string | null;
  'current-schema-id': number;
  'last-updated-ms': number;
  schemas: { 'schema-id': number; fields: Field[] }[];
  snapshots?: RawSnapshot[];
  'snapshot-log'?: { 'snapshot-id': string; 'timestamp-ms': number }[];
  'partition-specs': { 'spec-id': number; fields: { name: string; transform: string; 'source-id': number }[] }[];
  'default-spec-id': number;
}

export interface Column {
  name: string;
  type: string;
  doc?: string;
}

export interface Snapshot {
  id: string;
  at: string;
  operation: string;
  rows: number;
  files: number;
  bytes: number;
}

export interface Table {
  name: string;
  /** The metadata file that the pointer names. */
  location: string;
  metadata: Metadata;
}

/** What a query reads of a table. */
export interface Version {
  table: Table;
  /** Null for a table that nothing was written to. */
  snapshot: RawSnapshot | null;
}

export class NoSuchTable extends Error {
  /** The table, when it is missing as a whole and not only one of its snapshots. */
  readonly table: string | undefined;

  constructor(message: string, table?: string) {
    super(message);
    this.name = 'NoSuchTable';
    this.table = table;
  }
}

export class Lake {
  readonly bucket: string;
  readonly #objects: Objects;
  /** Metadata files never change, so the last one of each table is kept. */
  readonly #tables = new Map<string, Table>();

  constructor(objects: Objects, bucket: string) {
    this.#objects = objects;
    this.bucket = bucket;
  }

  async names(signal: AbortSignal, trace?: string): Promise<string[]> {
    const lists = await Promise.all(NAMESPACES.map((ns) => this.#objects.folders(this.bucket, `${ns}/`, signal, trace)));
    return lists.flatMap((names, i) => names.map((name) => `${NAMESPACES[i]}.${name}`));
  }

  /** The current state of a table, or null when it does not exist. */
  async open(name: string, signal: AbortSignal, trace?: string): Promise<Table | null> {
    // The name becomes a path, and a quoted one can have anything in it.
    if (!/^\w+\.\w+$/.test(name)) return null;
    const base = `s3://${this.bucket}/${name.replace('.', '/')}/metadata`;
    const pointer = await this.#objects.text(`${base}/version-hint.text`, signal, trace);
    if (pointer === null) return null;
    const location = `${base}/${pointer.trim()}.metadata.json`;
    const known = this.#tables.get(name);
    if (known?.location === location) return known;
    const text = await this.#objects.text(location, signal, trace);
    if (text === null) throw new Error(`${name}: ${location} does not exist`);
    const table = { name, location, metadata: parse(text) };
    this.#tables.set(name, table);
    return table;
  }
}

/** Ids of snapshots use all 64 bits, more than a number can hold, so they become text. */
function parse(text: string): Metadata {
  return JSON.parse(text.replace(/"((?:current-|parent-)?snapshot-id)"\s*:\s*(-?\d+)/g, '"$1":"$2"')) as Metadata;
}

/** The current version, the one at a time, or the one with an id. */
export function version(table: Table, at: { asOf?: number | undefined; id?: string | undefined }): Version {
  const all = table.metadata.snapshots ?? [];
  const find = (id: string | null | undefined): RawSnapshot | undefined => all.find((s) => s['snapshot-id'] === id);
  if (at.id !== undefined) {
    const snapshot = find(at.id);
    if (!snapshot) throw new NoSuchTable(`${table.name} has no snapshot ${at.id}`);
    return { table, snapshot };
  }
  if (at.asOf !== undefined) {
    const { asOf } = at;
    // The log says what was current at a time. A snapshot alone does not.
    const entry = table.metadata['snapshot-log']?.findLast((e) => e['timestamp-ms'] <= asOf);
    const snapshot = find(entry?.['snapshot-id']);
    if (!snapshot) throw new NoSuchTable(`${table.name} has no snapshot from ${new Date(asOf).toISOString()} or before`);
    return { table, snapshot };
  }
  return { table, snapshot: find(table.metadata['current-snapshot-id']) ?? null };
}

export function columns(table: Table, schemaId = table.metadata['current-schema-id']): Column[] {
  const schema = table.metadata.schemas.find((s) => s['schema-id'] === schemaId);
  return (schema?.fields ?? []).map((f) => ({ name: f.name, type: sqlType(f.type), ...(f.doc ? { doc: f.doc } : {}) }));
}

export function snapshots(table: Table): Snapshot[] {
  const all = (table.metadata.snapshots ?? []).map((s) => {
    const n = (key: string): number => Number(s.summary?.[key] ?? 0);
    return {
      id: s['snapshot-id'],
      at: new Date(s['timestamp-ms']).toISOString(),
      operation: s.summary?.['operation'] ?? '',
      rows: n('total-records'),
      files: n('total-data-files'),
      bytes: n('total-files-size'),
    };
  });
  return all.reverse();
}

/** The partition fields as text, for example `day(_ts)`. */
export function partitioning(table: Table): string[] {
  const { metadata } = table;
  const fields = metadata.schemas.flatMap((s) => s.fields);
  const spec = metadata['partition-specs'].find((s) => s['spec-id'] === metadata['default-spec-id']);
  return (spec?.fields ?? []).map((p) => {
    const column = fields.find((f) => f.id === p['source-id'])?.name ?? p.name;
    return p.transform === 'identity' ? column : `${p.transform}(${column})`;
  });
}

const SQL_TYPES: Record<string, string> = {
  boolean: 'BOOLEAN',
  int: 'INTEGER',
  long: 'BIGINT',
  float: 'FLOAT',
  double: 'DOUBLE',
  date: 'DATE',
  time: 'TIME',
  timestamp: 'TIMESTAMP',
  timestamptz: 'TIMESTAMP WITH TIME ZONE',
  string: 'VARCHAR',
  uuid: 'UUID',
  binary: 'BLOB',
};

function sqlType(type: unknown): string {
  if (typeof type !== 'string') return 'JSON';
  return SQL_TYPES[type] ?? type.toUpperCase().replaceAll(' ', '');
}
