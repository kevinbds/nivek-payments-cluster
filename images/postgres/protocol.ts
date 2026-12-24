// The parts of the Postgres frontend/backend protocol 3.0 the pooler speaks.
// https://www.postgresql.org/docs/current/protocol-message-formats.html

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const latin = new TextDecoder('latin1');

const PROTOCOL_3_0 = 3 << 16;
export const SSL_REQUEST = 80877103;
export const GSS_REQUEST = 80877104;
export const CANCEL_REQUEST = 80877102;

export type TransactionStatus = 'I' | 'T' | 'E';

export class Message {
  readonly type: string;
  /** The whole message, with type and length. */
  readonly bytes: Uint8Array;

  constructor(type: string, bytes: Uint8Array) {
    this.type = type;
    this.bytes = bytes;
  }

  get body(): Uint8Array {
    return this.bytes.subarray(5);
  }

  /** Strings that end with a zero, as many as asked. */
  strings(count: number): string[] {
    return cstrings(this.body, count);
  }

  /** Fields of an ErrorResponse or NoticeResponse, by code. */
  fields(): Record<string, string> {
    const out: Record<string, string> = {};
    for (const s of cstrings(this.body, Infinity)) if (s) out[s[0] ?? ''] = s.slice(1);
    return out;
  }

  /** Columns of a DataRow in text format. NULL becomes an empty string. */
  row(): string[] {
    const { body } = this;
    const view = new DataView(body.buffer, body.byteOffset, body.byteLength);
    const out: string[] = [];
    for (let i = 0, at = 2; i < view.getInt16(0); i++) {
      const length = view.getInt32(at);
      at += 4;
      out.push(length < 0 ? '' : decoder.decode(body.subarray(at, at + length)));
      at += Math.max(0, length);
    }
    return out;
  }
}

/** Splits bytes that hold only complete messages. */
export function* messages(bytes: Uint8Array): Generator<Message> {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  for (let at = 0; at + 5 <= bytes.length; ) {
    const end = at + 1 + view.getInt32(at + 1);
    yield new Message(String.fromCharCode(bytes[at] ?? 0), bytes.subarray(at, end));
    at = end;
  }
}

export function cstrings(bytes: Uint8Array, count: number): string[] {
  const out: string[] = [];
  for (let at = 0; out.length < count && at < bytes.length; ) {
    const end = bytes.indexOf(0, at);
    if (end < 0) break;
    out.push(decoder.decode(bytes.subarray(at, end)));
    at = end + 1;
  }
  return out;
}

/** One character per byte: a key for a Map, not a text. */
export const latin1 = (bytes: Uint8Array): string => latin.decode(bytes);

export function concat(parts: Uint8Array[]): Uint8Array {
  if (parts.length === 1 && parts[0]) return parts[0];
  const out = new Uint8Array(parts.reduce((n, p) => n + p.length, 0));
  let at = 0;
  for (const p of parts) {
    out.set(p, at);
    at += p.length;
  }
  return out;
}

export function message(type: string, ...parts: (string | Uint8Array)[]): Uint8Array {
  const body = concat(parts.map((p) => (typeof p === 'string' ? encoder.encode(p + '\0') : p)));
  const out = new Uint8Array(body.length + 5);
  out[0] = type.charCodeAt(0);
  new DataView(out.buffer).setInt32(1, body.length + 4);
  out.set(body, 5);
  return out;
}

function int32(...values: number[]): Uint8Array {
  const out = new Uint8Array(values.length * 4);
  values.forEach((v, i) => new DataView(out.buffer).setInt32(i * 4, v));
  return out;
}

// From the frontend

export const query = (sql: string): Uint8Array => message('Q', sql);
export const parse = (sql: string, name = ''): Uint8Array => message('P', name, sql, new Uint8Array(2));
/** Without parameters. */
export const bind = (statement: string): Uint8Array => message('B', '', statement, new Uint8Array(6));
export const execute = message('E', '', new Uint8Array(4));
export const closeStatement = (name: string): Uint8Array => message('C', `S${name}`);
export const sync = message('S');

export function startup(parameters: Record<string, string>): Uint8Array {
  const body = concat([int32(PROTOCOL_3_0), ...Object.entries(parameters).map(([k, v]) => encoder.encode(`${k}\0${v}\0`)), new Uint8Array(1)]);
  return concat([int32(body.length + 4), body]);
}

// From the backend

export const authenticationOk = message('R', int32(0));
export const backendKeyData = (pid: number, secret: number): Uint8Array => message('K', int32(pid, secret));
export const readyForQuery = (status: TransactionStatus): Uint8Array => message('Z', Uint8Array.of(status.charCodeAt(0)));
export const commandComplete = (tag: string): Uint8Array => message('C', tag);
export const parameterStatus = (name: string, value: string): Uint8Array => message('S', name, value);
/** We speak 3.0; the rest is what we did not understand. The manual says "minor version", but Postgres and libpq use the whole number. */
export const negotiateProtocolVersion = (unknown: string[]): Uint8Array => message('v', int32(PROTOCOL_3_0, unknown.length), ...unknown);

export interface PgError {
  severity?: 'ERROR' | 'FATAL';
  code: string;
  message: string;
  hint?: string;
}

export function errorResponse({ severity = 'ERROR', code, message: text, hint }: PgError): Uint8Array {
  return message('E', `S${severity}`, `V${severity}`, `C${code}`, `M${text}`, ...(hint ? [`H${hint}`] : []), new Uint8Array(1));
}
