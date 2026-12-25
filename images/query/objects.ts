// Reads and creates objects in an S3 store, path style. Signed with AWS signature version 4 when
// there are credentials, like the Go client in internal/objectstore/s3.

import type { Part } from './pages.ts';

/** One request. The path is encoded already. */
export interface Outgoing {
  method: string;
  headers: Record<string, string>;
  body?: Uint8Array<ArrayBuffer>;
  signal: AbortSignal;
}

export type Send = (path: string, request: Outgoing) => Promise<Response>;

export interface Credentials {
  accessKey: string;
  secretKey: string;
  region: string;
}

export class ObjectError extends Error {
  readonly status: number;

  constructor(path: string, status: number, detail: string) {
    super(`object store: ${path}: ${status || 'no answer,'} ${detail}`.trim());
    this.name = 'ObjectError';
    this.status = status;
  }
}

const EMPTY_SHA256 = 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';
const encoder = new TextEncoder();
const hex = (b: ArrayBuffer): string => Array.from(new Uint8Array(b), (x) => x.toString(16).padStart(2, '0')).join('');
const encode = (s: string): string => encodeURIComponent(s).replace(/[!'()*]/g, (c) => '%' + c.charCodeAt(0).toString(16).toUpperCase());

/** Whether `s3://bucket/key` is in this bucket. Its dots matter: a URL resolves them, and they can lead to another one. */
export function inBucket(bucket: string, uri: string): boolean {
  return uri.startsWith(`s3://${bucket}/`) && !uri.split('/').some((part) => part === '.' || part === '..');
}

export class Objects {
  readonly #send: Send;
  readonly #host: string;
  readonly #credentials: Credentials | undefined;

  constructor(send: Send, host: string, credentials?: Credentials) {
    this.#send = send;
    this.#host = host;
    this.#credentials = credentials;
  }

  /** Bytes `from` to `to`, exclusive, of `s3://bucket/key`. A negative `from` counts from the end. */
  async range(uri: string, from: number, to: number | undefined, signal: AbortSignal, trace?: string): Promise<Part> {
    const range = from < 0 ? `bytes=${from}` : `bytes=${from}-${to === undefined ? '' : to - 1}`;
    const res = await this.#get(uri.slice('s3:/'.length), {}, { range }, signal, trace);
    if (res.status === 416) return { bytes: new Uint8Array(0), size: Number(/\/(\d+)$/.exec(res.headers.get('content-range') ?? '')?.[1] ?? 0) };
    const bytes = new Uint8Array(await body(res, uri, signal));
    if (res.status === 200) return { bytes: bytes.subarray(from < 0 ? Math.max(bytes.length + from, 0) : from, to), size: bytes.length };
    const m = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(res.headers.get('content-range') ?? '');
    if (!m || Number(m[2]) - Number(m[1]) + 1 !== bytes.length) throw new ObjectError(uri, res.status, 'the answer is not the range that was asked');
    return { bytes, size: Number(m[3]) };
  }

  /** A whole object, or null when it does not exist. */
  async text(uri: string, signal: AbortSignal, trace?: string): Promise<string | null> {
    const res = await this.#get(uri.slice('s3:/'.length), {}, {}, signal, trace);
    if (res.status === 404) {
      await res.body?.cancel();
      return null;
    }
    return new TextDecoder().decode(await body(res, uri, signal));
  }

  /** The names right below a prefix that have something below them. */
  async folders(bucket: string, prefix: string, signal: AbortSignal, trace?: string): Promise<string[]> {
    const names: string[] = [];
    let token: string | undefined;
    do {
      const query: Record<string, string> = { delimiter: '/', 'list-type': '2', prefix };
      if (token) query['continuation-token'] = token;
      const xml = new TextDecoder().decode(await body(await this.#get(`/${bucket}`, query, {}, signal, trace), prefix, signal));
      for (const [, name = ''] of xml.matchAll(/<CommonPrefixes>\s*<Prefix>([^<]*)<\/Prefix>/g)) names.push(name.slice(prefix.length, -1));
      token = /<NextContinuationToken>([^<]+)</.exec(xml)?.[1];
    } while (token);
    return names;
  }

  /** Creates an object. */
  async put(uri: string, bytes: Uint8Array<ArrayBuffer>, signal: AbortSignal, trace?: string): Promise<void> {
    await body(await this.#request('PUT', uri.slice('s3:/'.length), {}, {}, signal, trace, bytes), uri, signal);
  }

  #get(key: string, query: Record<string, string>, headers: Record<string, string>, signal: AbortSignal, trace?: string): Promise<Response> {
    return this.#request('GET', key, query, headers, signal, trace);
  }

  async #request(
    method: string,
    key: string,
    query: Record<string, string>,
    headers: Record<string, string>,
    signal: AbortSignal,
    trace?: string,
    content?: Uint8Array<ArrayBuffer>,
  ): Promise<Response> {
    const path = key.split('/').map(encode).join('/');
    // Sorted by name, as the signature wants it.
    const search = Object.keys(query)
      .sort()
      .map((k) => `${encode(k)}=${encode(query[k] ?? '')}`)
      .join('&');
    const all = this.#credentials ? await this.#sign(this.#credentials, method, path, search, headers, content) : { ...headers };
    if (trace) all['traceparent'] = trace;
    const request: Outgoing = { method, headers: all, signal, ...(content && { body: content }) };
    return reached(path, signal, this.#send(search ? `${path}?${search}` : path, request));
  }

  async #sign(
    c: Credentials,
    method: string,
    path: string,
    search: string,
    headers: Record<string, string>,
    content?: Uint8Array<ArrayBuffer>,
  ): Promise<Record<string, string>> {
    const digest = content ? hex(await crypto.subtle.digest('SHA-256', content)) : EMPTY_SHA256;
    const time = new Date().toISOString().replace(/[-:]|\.\d+/g, '');
    const all: Record<string, string> = { ...headers, 'x-amz-content-sha256': digest, 'x-amz-date': time };
    const signed: Record<string, string> = { ...all, host: this.#host };
    const names = Object.keys(signed).sort();
    const request = [method, path, search, ...names.map((n) => `${n}:${signed[n]}`), '', names.join(';'), digest].join('\n');
    const scope = `${time.slice(0, 8)}/${c.region}/s3/aws4_request`;
    const text = ['AWS4-HMAC-SHA256', time, scope, hex(await crypto.subtle.digest('SHA-256', encoder.encode(request)))].join('\n');
    let key: BufferSource = encoder.encode('AWS4' + c.secretKey);
    for (const part of [...scope.split('/'), text]) {
      const k: CryptoKey = await crypto.subtle.importKey('raw', key, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
      key = await crypto.subtle.sign('HMAC', k, encoder.encode(part));
    }
    all['authorization'] = `AWS4-HMAC-SHA256 Credential=${c.accessKey}/${scope}, SignedHeaders=${names.join(';')}, Signature=${hex(key as ArrayBuffer)}`;
    return all;
  }
}

/** Names the store in the error of a connection that failed. */
function reached<T>(what: string, signal: AbortSignal, work: Promise<T>): Promise<T> {
  return work.catch((err: unknown) => {
    signal.throwIfAborted();
    throw new ObjectError(what, 0, err instanceof Error ? err.message : String(err));
  });
}

async function body(res: Response, what: string, signal: AbortSignal): Promise<ArrayBuffer> {
  const bytes = await reached(what, signal, res.arrayBuffer());
  if (res.ok) return bytes;
  throw new ObjectError(what, res.status, /<Code>([^<]*)</.exec(new TextDecoder().decode(bytes))?.[1] ?? '');
}
