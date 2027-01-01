// A small NATS client for pages and tests: requests and their answers, headers
// included, over a connection of the pod network. It is what the JetStream API
// needs. Programs inside pods use the clients of NATS.

import { Stream } from './stream.ts';
import type { PodConn } from './types.ts';

/** What came back. NATS puts statuses in headers, with the numbers of HTTP. */
export interface Reply {
  /** 200 when the answer has no status of its own. 503 means that nobody listens to the subject: the message reached no one. */
  status: number;
  /** What the server wrote after the status. */
  reason: string;
  /** Names in lower case. */
  headers: Record<string, string>;
  data: Uint8Array;
}

export interface RequestInfo {
  headers?: Record<string, string>;
  /** The request fails with a TimeoutError after this. It may still have been done. */
  timeoutMs?: number;
}

interface Waiting {
  one: boolean;
  replies: Reply[];
  resolve(replies: Reply[]): void;
  reject(reason: unknown): void;
  timer: ReturnType<typeof setTimeout>;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const TIMEOUT = 5_000;
const INBOX = '_INBOX.page';
const LF = 10;

/** One connection. Everything that waits fails when it breaks, and the owner opens another. */
export class Nats {
  readonly #stream: Stream;
  readonly #waiting = new Map<string, Waiting>();
  #asked = 0;
  #rest = new Uint8Array();
  #broken: unknown = null;

  constructor(conn: PodConn) {
    this.#stream = new Stream(conn);
    // Without `no_responders` a request that nobody can answer would wait for its timeout.
    const options = { verbose: false, pedantic: false, lang: 'page', version: '1', protocol: 1, headers: true, no_responders: true };
    this.#write(encoder.encode(`CONNECT ${JSON.stringify(options)}\r\nSUB ${INBOX}.* 1\r\n`));
    void this.#read();
  }

  /** True when the connection ended and no request can work anymore. */
  get broken(): boolean {
    return this.#broken !== null;
  }

  /** Publishes and waits for the first answer. */
  async request(subject: string, body: Uint8Array | string = '', options: RequestInfo = {}): Promise<Reply> {
    const [reply] = await this.#ask(subject, body, options, true);
    if (!reply) throw new Error('no answer');
    return reply;
  }

  /** The same for a request with many answers. The last one is a message with a status, and it is left out unless it is an error. */
  requestMany(subject: string, body: Uint8Array | string = '', options: RequestInfo = {}): Promise<Reply[]> {
    return this.#ask(subject, body, options, false);
  }

  close(reason: unknown = new Error('connection closed')): void {
    if (this.#broken !== null) return;
    this.#broken = reason;
    this.#stream.close(reason);
    for (const w of this.#waiting.values()) {
      clearTimeout(w.timer);
      w.reject(reason);
    }
    this.#waiting.clear();
  }

  #ask(subject: string, body: Uint8Array | string, { headers, timeoutMs = TIMEOUT }: RequestInfo, one: boolean): Promise<Reply[]> {
    if (this.#broken !== null) return Promise.reject(this.#broken);
    if (/[\s\0]/.test(subject) || subject === '') return Promise.reject(new TypeError(`invalid subject ${JSON.stringify(subject)}`));
    const inbox = `${INBOX}.${++this.#asked}`;
    const data = typeof body === 'string' ? encoder.encode(body) : body;
    let head = new Uint8Array();
    let command = `PUB ${subject} ${inbox} ${data.byteLength}\r\n`;
    if (headers) {
      const lines = Object.entries(headers).map(([name, value]) => `${line(name)}: ${line(value)}\r\n`);
      head = encoder.encode(`NATS/1.0\r\n${lines.join('')}\r\n`);
      command = `HPUB ${subject} ${inbox} ${head.byteLength} ${head.byteLength + data.byteLength}\r\n`;
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.#waiting.delete(inbox);
        reject(new DOMException(`no answer to ${subject} in ${timeoutMs} ms`, 'TimeoutError'));
      }, timeoutMs);
      this.#waiting.set(inbox, { one, replies: [], resolve, reject, timer });
      this.#write(joined(encoder.encode(command), head, data, encoder.encode('\r\n')));
    });
  }

  #write(bytes: Uint8Array): void {
    this.#stream.write(bytes).catch((err: unknown) => this.close(err));
  }

  async #read(): Promise<void> {
    try {
      for (;;) {
        const chunk = await this.#stream.read();
        if (!chunk) throw new Error('the server ended the connection');
        this.#rest = this.#rest.byteLength > 0 ? joined(this.#rest, chunk) : chunk.slice();
        while (this.#next());
      }
    } catch (err) {
      this.close(err);
    }
  }

  /** Takes one command of the server, when all of it is here. */
  #next(): boolean {
    const end = this.#rest.indexOf(LF);
    if (end < 0) return false;
    const command = decoder.decode(this.#rest.subarray(0, end)).trimEnd();
    const words = command.split(' ');
    switch (words[0]) {
      case 'MSG':
      case 'HMSG': {
        // MSG subject sid [reply] size, and HMSG with the size of the headers before the total.
        const size = Number(words.at(-1));
        const head = words[0] === 'HMSG' ? Number(words.at(-2)) : 0;
        const from = end + 1;
        if (this.#rest.byteLength < from + size + 2) return false;
        const body = this.#rest.slice(from, from + size);
        this.#rest = this.#rest.slice(from + size + 2);
        this.#deliver(words[1] ?? '', parse(body, head));
        return true;
      }
      case 'PING':
        this.#write(encoder.encode('PONG\r\n'));
        break;
      case '-ERR':
        throw new Error(`the server said ${command.slice(5)}`);
    }
    this.#rest = this.#rest.slice(end + 1);
    return true;
  }

  #deliver(inbox: string, reply: Reply): void {
    const w = this.#waiting.get(inbox);
    if (!w) return; // It came after its timeout.
    const last = w.one || reply.status !== 200;
    if (w.one || reply.status === 200 || reply.status >= 400) w.replies.push(reply);
    if (!last) return;
    clearTimeout(w.timer);
    this.#waiting.delete(inbox);
    w.resolve(w.replies);
  }
}

function parse(body: Uint8Array, head: number): Reply {
  const reply: Reply = { status: 200, reason: '', headers: {}, data: body.subarray(head) };
  if (head === 0) return reply;
  const [first = '', ...lines] = decoder.decode(body.subarray(0, head)).split('\r\n');
  const status = /^NATS\/1\.0 (\d{3}) ?(.*)$/.exec(first);
  if (status) [reply.status, reply.reason] = [Number(status[1]), status[2] ?? ''];
  for (const l of lines) {
    const colon = l.indexOf(':');
    if (colon > 0) reply.headers[l.slice(0, colon).trim().toLowerCase()] = l.slice(colon + 1).trim();
  }
  return reply;
}

/** A header in one line, or it would be two. */
function line(text: string): string {
  if (/[\r\n]/.test(text)) throw new TypeError('a header with more than one line');
  return text;
}

function joined(...parts: Uint8Array[]): Uint8Array<ArrayBuffer> {
  const all = new Uint8Array(parts.reduce((n, p) => n + p.byteLength, 0));
  let at = 0;
  for (const p of parts) {
    all.set(p, at);
    at += p.byteLength;
  }
  return all;
}
