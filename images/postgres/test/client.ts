// A raw protocol client over a pair of fake pod connections. Tests decide
// exactly which bytes go in which chunk.

import { Stream } from '../../../runtime/src/stream.ts';
import type { PodConn } from '../../../runtime/src/types.ts';
import type { Pooler } from '../pooler.ts';
import * as pg from '../protocol.ts';

/** Two connected ends. Like the real one, data waits for `bind` and never arrives in the same task. */
export function pair(): [End, End] {
  const a = new End();
  const b = new End();
  a.peer = b;
  b.peer = a;
  return [a, b];
}

type Event = { data: Uint8Array } | { credit: number } | { end: boolean };

export class End implements PodConn {
  peer: End | null = null;
  #handlers: Parameters<PodConn['bind']> | null = null;
  #waiting: Event[] = [];
  #closed = false;

  bind(...handlers: Parameters<PodConn['bind']>): void {
    this.#handlers = handlers;
    for (const e of this.#waiting.splice(0)) this.deliver(e);
  }
  send(b: Uint8Array): void {
    this.#post({ data: b });
  }
  credit(n: number): void {
    this.#post({ credit: n });
  }
  closeWrite(): void {
    this.#post({ end: false });
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#post({ end: false });
  }
  /** What the kernel does when the pod on this side dies. */
  reset(): void {
    this.#closed = true;
    this.#post({ end: true });
  }

  #post(e: Event): void {
    const { peer } = this;
    setImmediate(() => peer?.deliver(e));
  }
  deliver(e: Event): void {
    if (this.#closed) return;
    if (!this.#handlers) {
      this.#waiting.push(e);
      return;
    }
    const [ondata, oncredit, onclose] = this.#handlers;
    if ('data' in e) ondata(e.data);
    else if ('credit' in e) oncredit(e.credit);
    else onclose(e.end);
  }
}

export interface Answer {
  /** One string per message, such as "C INSERT 0 1", "D 1|x", "E 40001 message", "Z I". */
  log: string[];
  rows: string[][];
  /** SQLSTATE of the first error. */
  code: string | undefined;
  status: string | undefined;
}

export class Client {
  readonly conn: End;
  readonly served: Promise<void>;
  readonly stream: Stream;
  pid = 0;
  secret = 0;
  readonly #inbox: pg.Message[] = [];
  #rest: Uint8Array = new Uint8Array(0);

  constructor(pooler: Pooler, from = 'test') {
    const [ours, theirs] = pair();
    this.conn = ours;
    this.stream = new Stream(ours);
    this.served = pooler.accept(theirs, from);
  }

  static async connect(pooler: Pooler, parameters: Record<string, string> = {}): Promise<Client> {
    const client = new Client(pooler);
    client.send(pg.startup({ user: 'postgres', database: 'postgres', ...parameters }));
    const answer = await client.answer();
    if (answer.status !== 'I') throw new Error(`no session: ${answer.log.join(', ')}`);
    return client;
  }

  send(...parts: Uint8Array[]): void {
    void this.stream.write(pg.concat(parts)).catch(() => {});
  }

  /** The next message, or null at the end of the connection. */
  async next(): Promise<pg.Message | null> {
    while (this.#inbox.length === 0) {
      const chunk = await this.stream.read().catch(() => null);
      if (!chunk) return null;
      const bytes = pg.concat([this.#rest, chunk]);
      let at = 0;
      while (at + 5 <= bytes.length) {
        const end = at + 1 + new DataView(bytes.buffer, bytes.byteOffset).getInt32(at + 1);
        if (end > bytes.length) break;
        const m = new pg.Message(String.fromCharCode(bytes[at] ?? 0), bytes.slice(at, end));
        if (m.type === 'K') {
          const view = new DataView(m.bytes.buffer);
          this.pid = view.getInt32(5);
          this.secret = view.getInt32(9);
        }
        this.#inbox.push(m);
        at = end;
      }
      this.#rest = bytes.slice(at);
    }
    return this.#inbox.shift() ?? null;
  }

  /** Reads up to ReadyForQuery, or the end of the connection. */
  async answer(until = 'Z'): Promise<Answer> {
    const answer: Answer = { log: [], rows: [], code: undefined, status: undefined };
    for (let m = await this.next(); m; m = await this.next()) {
      let text = m.type;
      if (m.type === 'D') {
        answer.rows.push(m.row());
        text += ` ${m.row().join('|')}`;
      } else if (m.type === 'E' || m.type === 'N') {
        const f = m.fields();
        if (m.type === 'E') answer.code ??= f['C'];
        text += ` ${f['S']} ${f['C']} ${f['M']}`;
      } else if (m.type === 'C') text += ` ${m.strings(1)[0]}`;
      else if (m.type === 'S') text += ` ${m.strings(2).join('=')}`;
      else if (m.type === 'Z') {
        answer.status = String.fromCharCode(m.bytes[5] ?? 0);
        text += ` ${answer.status}`;
      }
      answer.log.push(text);
      if (m.type === until) return answer;
    }
    answer.log.push('closed');
    return answer;
  }

  query(sql: string): Promise<Answer> {
    this.send(pg.query(sql));
    return this.answer();
  }

  /** Parse, Bind, Describe, Execute of the unnamed statement, without Sync: what pgx sends for each query of a batch. */
  static extended(sql: string, ...values: string[]): Uint8Array {
    return pg.concat([pg.parse(sql), bind(values), describe, execute]);
  }

  exec(sql: string, ...values: string[]): Promise<Answer> {
    this.send(Client.extended(sql, ...values), pg.sync);
    return this.answer();
  }
}

const encoder = new TextEncoder();

export function frame(type: string, ...body: (string | number[])[]): Uint8Array {
  const bytes = body.flatMap((b) => (typeof b === 'string' ? [...encoder.encode(b)] : b));
  const out = new Uint8Array(5 + bytes.length);
  out[0] = type.charCodeAt(0);
  new DataView(out.buffer).setInt32(1, 4 + bytes.length);
  out.set(bytes, 5);
  return out;
}

const int16 = (n: number): number[] => [(n >> 8) & 255, n & 255];
const int32 = (n: number): number[] => [...int16(n >>> 16), ...int16(n & 0xffff)];

function bind(values: string[]): Uint8Array {
  const parameters = values.flatMap((v) => [int32(encoder.encode(v).length), v]);
  return frame('B', '\0\0', int16(0), int16(values.length), ...parameters, int16(0));
}

const describe = frame('D', 'P\0');
const execute = frame('E', '\0', int32(0));
