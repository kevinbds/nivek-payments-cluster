// HTTP/1.1 over the pod network. The client backs Cluster.fetch and the calls
// between pods; the server is what JavaScript images listen with.
//
//   const res = await request(ctx.net, 'object-store:8080', '/lake/file.parquet', { headers: { range: 'bytes=0-99' } });
//   const server = serve(ctx.net, 8080, (req) => new Response('hello ' + req.url.pathname));
//
// Bodies stream in both directions and nothing is read ahead of the consumer,
// so the credit window of the connection is the only buffer.

import { ConnReset, Stream } from './stream.ts';
import type { PodNet } from './types.ts';

const MAX_HEAD = 64 << 10;
const NO_BODY = new Set([204, 205, 304]);
/** What a status is called when the handler does not say. An unknown one goes without a name, which HTTP/1.1 allows. */
const REASONS: Readonly<Record<number, string>> = {
  200: 'OK',
  201: 'Created',
  202: 'Accepted',
  204: 'No Content',
  206: 'Partial Content',
  304: 'Not Modified',
  400: 'Bad Request',
  403: 'Forbidden',
  404: 'Not Found',
  405: 'Method Not Allowed',
  408: 'Request Timeout',
  409: 'Conflict',
  413: 'Content Too Large',
  422: 'Unprocessable Content',
  429: 'Too Many Requests',
  431: 'Request Header Fields Too Large',
  500: 'Internal Server Error',
  501: 'Not Implemented',
  502: 'Bad Gateway',
  503: 'Service Unavailable',
  504: 'Gateway Timeout',
};
const encoder = new TextEncoder();
const decoder = new TextDecoder();
/**
 * Ends the exchange of a body that the program dropped before its end: the other
 * side may be waiting for room. It watches the source of the stream, which lives
 * as long as anybody can read. The object of the stream does not: Chromium throws
 * it away while a reader or a Response still uses the stream, and makes another
 * when somebody asks for it.
 */
const dropped = new FinalizationRegistry<() => void>((end) => end());

export interface RequestOptions {
  method?: string;
  headers?: HeadersInit;
  body?: BodyInit | null;
  signal?: AbortSignal | null;
}

/** What a handler receives. Reading the body is optional: the server drains what is left. */
export interface ServerRequest {
  method: string;
  /** The host comes from the Host header and is only good for parsing. */
  url: URL;
  headers: Headers;
  /** Name of the pod on the other side, or "page". */
  from: string;
  body: ReadableStream<Uint8Array>;
  text(): Promise<string>;
  json(): Promise<unknown>;
  bytes(): Promise<Uint8Array>;
  /** Aborts when the client goes away before the response ends. */
  signal: AbortSignal;
}

export type Handler = (req: ServerRequest) => Response | Promise<Response>;

export interface Server {
  /** Stops accepting connections. Requests in progress continue. */
  close(): void;
}

/** A peer that does not speak HTTP/1.1 correctly. */
export class ProtocolError extends Error {
  readonly status: number;

  constructor(message: string, status = 400) {
    super(message);
    this.name = 'ProtocolError';
    this.status = status;
  }
}

/** Sends one request over a new connection. `target` is a service name with an optional port, 8080 by default. */
export async function request(net: PodNet, target: string, path: string, options: RequestOptions = {}): Promise<Response> {
  const { signal } = options;
  signal?.throwIfAborted();
  const [host = '', port = '8080'] = target.split(':');
  const method = (options.method ?? 'GET').toUpperCase();
  if (!/^[!#$%&'*+.^_`|~\w-]+$/.test(method)) throw new TypeError(`invalid method ${JSON.stringify(method)}`);
  if (!/^\/[^\s#]*$/.test(path)) throw new TypeError(`invalid path ${JSON.stringify(path)}`);
  const headers = new Headers(options.headers);
  if (!headers.has('host')) headers.set('host', `${host}:${port}`);
  headers.set('connection', 'close');
  let stream: Stream | undefined;
  let onabort = (): void => {};
  // The signal may outlive many requests, so it must not keep anything of one that is over.
  const end = (): void => {
    signal?.removeEventListener('abort', onabort);
    stream?.close();
  };
  try {
    const connected = await new Promise<Stream>((resolve, reject) => {
      onabort = () => (stream ? stream.close(signal?.reason) : reject(signal?.reason));
      signal?.addEventListener('abort', onabort);
      net.dial(host, Number(port)).then((conn) => {
        if (signal?.aborted) return conn.close(); // The kernel may still answer an abandoned dial.
        resolve((stream = new Stream(conn)));
      }, reject);
    });
    return await exchange(connected, method, path, headers, options, end);
  } catch (err) {
    end();
    throw err;
  }
}

/** Calls `end` when the body of the answer was read, failed or was dropped. */
async function exchange(stream: Stream, method: string, path: string, headers: Headers, options: RequestOptions, end: () => void): Promise<Response> {
  const { body: content = null, signal } = options;
  const body = await outgoing(content, headers, method === 'POST' || method === 'PUT' || method === 'PATCH');
  await stream.write(encodeHead(`${method} ${path} HTTP/1.1`, headers));
  // The server may answer before it reads the whole body, so both sides run together.
  const sent = body ? sendBody(stream, body) : Promise.resolve();
  sent.catch(() => {});

  const reader = new Reader(stream);
  for (;;) {
    const head = await reader.head();
    if (!head) throw new ProtocolError('connection closed before the response');
    const m = /^HTTP\/1\.[01] (\d{3})(?: (.*))?$/.exec(head.start);
    if (!m) throw new ProtocolError(`bad status line ${JSON.stringify(head.start)}`);
    const status = Number(m[1]);
    if (status < 200) continue;
    const init = { status, statusText: m[2] ?? '', headers: head.headers };
    if (method === 'HEAD' || NO_BODY.has(status)) {
      end();
      return new Response(null, init);
    }
    // A small answer comes together with its head. An abort must reach it there too.
    return new Response(reader.body(framing(head.headers, 'until-close'), end, async () => signal?.throwIfAborted()), init);
  }
}

/** Serves a port. Throws when the port is taken. */
export function serve(net: PodNet, port: number, handler: Handler): Server {
  const problem = net.listen(port, (conn, from) => {
    const stream = new Stream(conn);
    serveConnection(stream, from, handler)
      .catch(() => {}) // Nobody is left to tell, and what broke in here is in the log.
      .finally(() => stream.close());
  });
  if (problem !== undefined) throw new Error(problem);
  return { close: () => net.unlisten(port) };
}

async function serveConnection(stream: Stream, from: string, handler: Handler): Promise<void> {
  const reader = new Reader(stream);
  const gone = new AbortController();
  stream.onEnd(() => gone.abort(new Error('client went away')));
  for (;;) {
    let head: Head | null;
    let parsed: { method: string; url: URL; framing: Framing };
    try {
      head = await reader.head();
      if (!head) return;
      parsed = parseRequest(head);
    } catch (err) {
      if (err instanceof ProtocolError) await respond(stream, 'GET', new Response(err.message + '\n', { status: err.status }), false);
      return;
    }
    const { method, url } = parsed;
    let reading = false;
    const expects = head.headers.get('expect')?.toLowerCase() === '100-continue';
    const start = async (): Promise<void> => {
      if (reading) return;
      reading = true;
      if (expects) await stream.write(encoder.encode('HTTP/1.1 100 Continue\r\n\r\n'));
    };
    const body = reader.body(parsed.framing, () => {}, start);
    const read = () => new Response(body);
    const req: ServerRequest = {
      method,
      url,
      headers: head.headers,
      from,
      body,
      text: () => read().text(),
      json: () => read().json() as Promise<unknown>,
      bytes: async () => new Uint8Array(await read().arrayBuffer()),
      signal: gone.signal,
    };
    let res: Response;
    try {
      res = await handler(req);
      if (!(res instanceof Response)) throw new TypeError('the handler did not return a Response');
    } catch (err) {
      console.error(`${method} ${url.pathname} failed:`, err);
      res = new Response('internal error\n', { status: 500 });
    }
    let drained = reader.idle;
    // The answer may be made of the request. A body that is passed on as it is has no reader yet.
    if (!drained && (body.locked || res.body === body)) await start();
    // A body nobody asked for never arrives when the client waits for 100 Continue.
    else if (!drained && (reading || !expects)) drained = await reader.drain();
    const keep = drained && head.headers.get('connection')?.toLowerCase() !== 'close' && head.start.endsWith('1.1');
    try {
      await respond(stream, method, res, keep);
    } catch (err) {
      // A client may leave at any time. Whatever else ends an answer went wrong in here.
      if (!(err instanceof ConnReset) && err !== gone.signal.reason) console.error(`${method} ${url.pathname} failed while answering:`, err);
      throw err;
    }
    if (!keep) return;
  }
}

function parseRequest(head: Head): { method: string; url: URL; framing: Framing } {
  const m = /^([!#$%&'*+.^_`|~\w-]+) (\S+) HTTP\/1\.[01]$/.exec(head.start);
  if (!m) throw new ProtocolError('bad request line');
  const target = m[2] ?? '';
  let url: URL;
  try {
    const base = new URL(`http://${head.headers.get('host') ?? 'localhost'}`);
    // Joined as text, because "//a/b" as a relative address would name the host a.
    url = target.startsWith('/') ? new URL(base.origin + target) : new URL(target, base);
  } catch {
    throw new ProtocolError('bad request target');
  }
  return { method: m[1] ?? '', url, framing: framing(head.headers, 'empty') };
}

async function respond(stream: Stream, method: string, res: Response, keep: boolean): Promise<void> {
  const headers = new Headers(res.headers);
  headers.set('connection', keep ? 'keep-alive' : 'close');
  const empty = res.body === null || method === 'HEAD' || NO_BODY.has(res.status);
  if (!headers.has('content-length') && !NO_BODY.has(res.status)) {
    if (res.body === null) headers.set('content-length', '0');
    else headers.set('transfer-encoding', 'chunked');
  }
  await stream.write(encodeHead(`HTTP/1.1 ${res.status} ${res.statusText || (REASONS[res.status] ?? '')}`, headers));
  if (empty || !res.body) {
    await res.body?.cancel();
  } else {
    await sendBody(stream, { data: res.body, chunked: headers.has('transfer-encoding') });
  }
  if (!keep) stream.closeWrite();
}

interface Outgoing {
  data: ReadableStream<Uint8Array> | Uint8Array;
  chunked: boolean;
}

/** Turns any body the platform accepts into bytes and sets the headers that frame it. */
async function outgoing(body: BodyInit | null, headers: Headers, usuallyHasBody: boolean): Promise<Outgoing | null> {
  headers.delete('content-length');
  headers.delete('transfer-encoding');
  if (body === null) {
    if (usuallyHasBody) headers.set('content-length', '0');
    return null;
  }
  if (body instanceof ReadableStream) {
    headers.set('transfer-encoding', 'chunked');
    return { data: body, chunked: true };
  }
  if (body instanceof Blob) {
    // It may be a file of any size, so it is never whole in memory.
    if (body.type && !headers.has('content-type')) headers.set('content-type', body.type);
    headers.set('content-length', String(body.size));
    return { data: body.stream(), chunked: false };
  }
  const plain = new Response(body);
  const type = plain.headers.get('content-type');
  if (type && !headers.has('content-type')) headers.set('content-type', type);
  const data = new Uint8Array(await plain.arrayBuffer());
  headers.set('content-length', String(data.byteLength));
  return { data, chunked: false };
}

async function sendBody(stream: Stream, body: Outgoing): Promise<void> {
  if (body.data instanceof Uint8Array) return stream.write(body.data);
  const source = body.data.getReader();
  for (;;) {
    const { done, value } = await source.read().catch((err: unknown) => {
      // The other side must not take a truncated body for a complete one.
      stream.close(err);
      throw err;
    });
    try {
      if (done) {
        if (body.chunked) await stream.write(encoder.encode('0\r\n\r\n'));
        return;
      }
      if (value.byteLength === 0) continue; // An empty chunk would end the body.
      await stream.write(body.chunked ? encodeChunk(value) : value);
    } catch (err) {
      await source.cancel(err).catch(() => {});
      throw err;
    }
  }
}

/** One buffer, so a chunk is one message for the other pod and not three. */
function encodeChunk(data: Uint8Array): Uint8Array {
  const size = encoder.encode(data.byteLength.toString(16) + '\r\n');
  const out = new Uint8Array(size.byteLength + data.byteLength + 2);
  out.set(size);
  out.set(data, size.byteLength);
  out.set([13, 10], out.byteLength - 2);
  return out;
}

function encodeHead(start: string, headers: Headers): Uint8Array {
  let text = start + '\r\n';
  headers.forEach((value, name) => (text += `${name}: ${value}\r\n`));
  return encoder.encode(text + '\r\n');
}

interface Head {
  start: string;
  headers: Headers;
}

/** How the end of a body is found: a byte count, chunks, or the end of the connection. */
type Framing = number | 'chunked' | 'until-close';

function framing(headers: Headers, missing: 'empty' | 'until-close'): Framing {
  const encoding = headers.get('transfer-encoding');
  const length = headers.get('content-length');
  if (encoding !== null) {
    // Accepting both headers is how request smuggling starts.
    if (length !== null) throw new ProtocolError('both content-length and transfer-encoding');
    if (encoding.toLowerCase() !== 'chunked') throw new ProtocolError(`unsupported transfer-encoding ${encoding}`, 501);
    return 'chunked';
  }
  if (length === null) return missing === 'empty' ? 0 : missing;
  if (!/^\d{1,15}$/.test(length)) throw new ProtocolError('bad content-length');
  return Number(length);
}

/** Pulls heads and bodies out of the byte stream, asking the network only for what is needed. */
class Reader {
  readonly #stream: Stream;
  #buffer: Uint8Array = new Uint8Array(0);
  #next: (() => Promise<Uint8Array | null>) | null = null;

  constructor(stream: Stream) {
    this.#stream = stream;
  }

  /** True when the last body was read to the end. */
  get idle(): boolean {
    return this.#next === null;
  }

  /** Null when the peer closed between messages. */
  async head(): Promise<Head | null> {
    let from = 0;
    for (;;) {
      const end = indexOf(this.#buffer, '\r\n\r\n', from);
      if ((end < 0 ? this.#buffer.byteLength : end) > MAX_HEAD) throw new ProtocolError('header too large', 431);
      if (end >= 0) {
        const lines = decoder.decode(this.#take(end + 4)).split('\r\n');
        return { start: lines[0] ?? '', headers: parseHeaders(lines.slice(1, -2)) };
      }
      from = Math.max(0, this.#buffer.byteLength - 3);
      if (!(await this.#fill())) {
        if (this.#buffer.byteLength === 0) return null;
        throw new ProtocolError('connection closed inside a header');
      }
    }
  }

  /** `onfinish` runs when the body was read, failed or was dropped, and `onstart` before each read. */
  body(how: Framing, onfinish: () => void, onstart: () => Promise<void>): ReadableStream<Uint8Array> {
    const next = how === 'chunked' ? this.#chunks() : how === 'until-close' ? () => this.#any() : this.#counted(how);
    this.#next = how === 0 ? null : next;
    const settle = (then: (() => Promise<never>) | null): void => {
      // A handler may read its body after the answer, when the connection is already at another one.
      if (this.#next === next) this.#next = then;
      onfinish();
    };
    const source: UnderlyingDefaultSource<Uint8Array> = {
      pull: async (out) => {
        let chunk: Uint8Array | null;
        try {
          await onstart();
          chunk = await next();
        } catch (err) {
          // Nobody can tell where the next message starts, and what is missing may never come.
          // Cancelling a stream that failed does nothing, so the reader has no way to close.
          settle(() => Promise.reject(err));
          throw err;
        }
        if (chunk) return out.enqueue(chunk);
        settle(null);
        out.close();
      },
      cancel: () => onfinish(),
    };
    dropped.register(source, onfinish);
    return new ReadableStream(source, { highWaterMark: 0 });
  }

  /** Reads what the handler left. False when it is too much to be worth it, or when it is malformed. */
  async drain(): Promise<boolean> {
    let left = WORTH_DRAINING;
    while (this.#next) {
      let chunk: Uint8Array | null;
      try {
        chunk = await this.#next();
      } catch {
        return false;
      }
      if (!chunk) {
        this.#next = null;
        break;
      }
      left -= chunk.byteLength;
      if (left < 0) return false;
    }
    return true;
  }

  #counted(length: number): () => Promise<Uint8Array | null> {
    let left = length;
    return async () => {
      if (left === 0) return null;
      const chunk = await this.#some(left);
      left -= chunk.byteLength;
      return chunk;
    };
  }

  #chunks(): () => Promise<Uint8Array | null> {
    let left = 0;
    let first = true;
    let done = false;
    return async () => {
      if (done) return null;
      if (left === 0) {
        if (!first && (await this.#line()) !== '') throw new ProtocolError('chunk without an end');
        first = false;
        const size = ((await this.#line()).split(';')[0] ?? '').trim();
        if (!/^[0-9a-fA-F]{1,12}$/.test(size)) throw new ProtocolError('bad chunk size');
        left = parseInt(size, 16);
        if (left === 0) {
          while ((await this.#line()) !== ''); // Trailers are allowed and ignored.
          done = true;
          return null;
        }
      }
      const chunk = await this.#some(left);
      left -= chunk.byteLength;
      return chunk;
    };
  }

  async #any(): Promise<Uint8Array | null> {
    if (this.#buffer.byteLength === 0 && !(await this.#fill())) return null;
    return this.#take(this.#buffer.byteLength);
  }

  /** Between 1 and max bytes. */
  async #some(max: number): Promise<Uint8Array> {
    if (this.#buffer.byteLength === 0 && !(await this.#fill())) throw new ProtocolError('connection closed inside a body');
    return this.#take(Math.min(max, this.#buffer.byteLength));
  }

  async #line(): Promise<string> {
    for (;;) {
      const end = indexOf(this.#buffer, '\r\n', 0);
      if (end >= 0) return decoder.decode(this.#take(end + 2).subarray(0, end));
      if (this.#buffer.byteLength > MAX_HEAD) throw new ProtocolError('line too long');
      if (!(await this.#fill())) throw new ProtocolError('connection closed inside a body');
    }
  }

  #take(n: number): Uint8Array {
    const out = this.#buffer.subarray(0, n);
    this.#buffer = this.#buffer.subarray(n);
    return out;
  }

  async #fill(): Promise<boolean> {
    const chunk = await this.#stream.read();
    if (!chunk) return false;
    if (this.#buffer.byteLength === 0) {
      this.#buffer = chunk;
    } else {
      const joined = new Uint8Array(this.#buffer.byteLength + chunk.byteLength);
      joined.set(this.#buffer);
      joined.set(chunk, this.#buffer.byteLength);
      this.#buffer = joined;
    }
    return true;
  }
}

const WORTH_DRAINING = 256 << 10;

function parseHeaders(lines: string[]): Headers {
  const headers = new Headers();
  for (const line of lines) {
    const colon = line.indexOf(':');
    // A space before the colon and folded lines are both refused, as RFC 9112 asks.
    if (colon <= 0 || /\s/.test(line.slice(0, colon))) throw new ProtocolError('bad header line');
    try {
      headers.append(line.slice(0, colon), line.slice(colon + 1).trim());
    } catch {
      throw new ProtocolError('bad header line'); // A character that no header may have.
    }
  }
  return headers;
}

function indexOf(haystack: Uint8Array, needle: string, from: number): number {
  const last = haystack.byteLength - needle.length;
  outer: for (let i = haystack.indexOf(13, from); i >= 0 && i <= last; i = haystack.indexOf(13, i + 1)) {
    for (let j = 1; j < needle.length; j++) if (haystack[i + j] !== needle.charCodeAt(j)) continue outer;
    return i;
  }
  return -1;
}
