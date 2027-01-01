// The connections of a node over one channel. Inside a device a connection is a
// MessagePort of its own. Between two devices all of them share the one channel
// that joins the two, whatever it is made of: it only has to carry messages of
// up to MAX_FRAME bytes, whole and in order.
//
// A frame is its kind, the number of the connection and a body:
//
//   kind  1 byte
//   link  4 bytes, big endian. Zero for a control message that opens nothing
//   body  the rest
//
// The other device may be anybody who got hold of an invitation, or a friend
// whose page was changed. What it sends is checked here, before it reaches a pod:
// a frame that a correct peer never sends throws Violation, and the owner ends
// the whole channel.

import type { Frame } from './net.ts';
import { isObject } from './spec.ts';
import { WINDOW } from './stream.ts';

export class Violation extends Error {}

/** What every channel can carry, WebRTC included. */
export const MAX_FRAME = 64 << 10;
/** Small enough for a heartbeat to pass between two pieces of a large transfer. */
const PIECE = 32 << 10;
/** Connections open at the same time. Each one may hold WINDOW bytes of memory here. */
const MAX_LINKS = 128;
/** Messages a second, over time, and how many may come at once. Data is not counted: its window limits it. */
const RATE = 2_000;
const BURST = 10_000;
/** Frames that were on their way when a pod died still arrive after the word about it. */
const LINGER = 1_000;
const MAX_REASON = 300;

const HEAD = 5;
const Kind = { control: 0, data: 1, credit: 2, accepted: 3, fin: 4, close: 5, refused: 6 } as const;

interface Link {
  readonly port: MessagePort;
  readonly owner: string;
  readonly name: string;
  /** This device opened the connection, so the other one answers. */
  readonly ours: boolean;
  accepted: boolean;
  /** The other side said that it sends no more. */
  finished: boolean;
  /** Bytes that crossed and were not given back yet, in each direction. */
  out: number;
  in: number;
}

/** A control message. One that opens a connection says which pod holds it and what it is called. */
export interface Control {
  t: string;
  pod?: string;
  id?: string;
}

export interface MuxOptions {
  /** The two ends number their connections apart: one has the odd numbers, the other the even ones. */
  side: 'kernel' | 'node';
  send: (frame: Uint8Array<ArrayBuffer>) => void;
  /** `via` is the local end of the connection that the message opened. */
  control: (m: Record<string, unknown>, via: MessagePort | null) => void;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

export class Mux {
  readonly #send: MuxOptions['send'];
  readonly #control: MuxOptions['control'];
  readonly #links = new Map<number, Link>();
  /**
   * By who opened them here. Two pods of one device may talk to each other: their connection goes out and
   * comes back through the same channel, with one name.
   */
  readonly #names = { ours: new Map<string, number>(), theirs: new Map<string, number>() };
  #next: number;
  /** The last connection that the other side opened. Numbers only grow, so a late frame is told from a made up one. */
  #theirs: number;
  #allowance = BURST;
  #counted = performance.now();
  #closed = false;

  constructor({ side, send, control }: MuxOptions) {
    this.#send = send;
    this.#control = control;
    this.#next = side === 'kernel' ? 2 : 1;
    this.#theirs = side === 'kernel' ? -1 : 0;
  }

  /** Connections that are open now. */
  get size(): number {
    return this.#links.size;
  }

  /** Sends a control message. With a port, it also opens a connection, which ends here as that port. */
  tell<T extends Control>(m: T, via?: MessagePort): void {
    if (this.#closed) return;
    const body = encoder.encode(JSON.stringify(m));
    if (HEAD + body.byteLength > MAX_FRAME) throw new RangeError(`a message ${m.t} of ${body.byteLength} bytes does not fit in a frame`);
    let link = 0;
    if (via) {
      link = this.#next;
      this.#next += 2;
      this.#hold(link, via, m, true);
    }
    this.#frame(Kind.control, link, body);
  }

  /** Takes one message of the channel. Throws Violation when a correct peer would not have sent it. */
  receive(data: unknown): void {
    if (this.#closed) return;
    if (!(data instanceof Uint8Array) || data.byteLength < HEAD || data.byteLength > MAX_FRAME) throw new Violation('a message that is not a frame');
    const number = new DataView(data.buffer, data.byteOffset).getUint32(1);
    const body = data.subarray(HEAD);
    if (data[0] !== Kind.data) this.#count();
    if (data[0] === Kind.control) return this.#receiveControl(number, body);
    const link = this.#links.get(number);
    if (link) return this.#receiveFrame(data[0], number, link, body);
    // This side may have let go of it while the frame was on its way.
    const known = number % 2 === this.#next % 2 ? number < this.#next : number <= this.#theirs;
    if (number === 0 || !known) throw new Violation(`a frame for connection ${number}, which nobody opened`);
  }

  /** The side of the connection that this pod does not hold is dead. What it had sent may still be on its way to here. */
  end(owner: string, name: string): void {
    for (const names of [this.#names.ours, this.#names.theirs]) {
      const number = names.get(name);
      if (number !== undefined && this.#links.get(number)?.owner === owner) this.#releaseLater(number);
    }
  }

  /** The same for everything that a pod had open. */
  endAll(owner: string): void {
    for (const [number, link] of this.#links) if (link.owner === owner) this.#releaseLater(number);
  }

  close(): void {
    this.#closed = true;
    for (const number of [...this.#links.keys()]) this.#release(number);
  }

  #hold(number: number, port: MessagePort, { pod, id }: Control, ours: boolean): void {
    if (pod === undefined || id === undefined) throw new Error('a connection without a pod or a name');
    this.#links.set(number, { port, owner: pod, name: id, ours, accepted: false, finished: false, out: 0, in: 0 });
    (ours ? this.#names.ours : this.#names.theirs).set(id, number);
    port.onmessage = ({ data }: MessageEvent<Frame>) => this.#forward(number, data);
  }

  #releaseLater(number: number): void {
    setTimeout(() => this.#release(number), LINGER);
  }

  #release(number: number): void {
    const link = this.#links.get(number);
    if (!link) return;
    this.#links.delete(number);
    (link.ours ? this.#names.ours : this.#names.theirs).delete(link.name);
    link.port.onmessage = null;
    link.port.close();
  }

  /** From a pod of this device to the other one. */
  #forward(number: number, frame: Frame): void {
    const link = this.#links.get(number);
    if (!link) return;
    if (frame instanceof Uint8Array) {
      link.out += frame.byteLength;
      for (let at = 0; at < frame.byteLength; at += PIECE) this.#frame(Kind.data, number, frame.subarray(at, at + PIECE));
    } else if (typeof frame === 'number') {
      link.in -= frame;
      const body = new Uint8Array(4);
      new DataView(body.buffer).setUint32(0, frame);
      this.#frame(Kind.credit, number, body);
    } else if (typeof frame === 'object') {
      this.#frame(Kind.refused, number, encoder.encode(frame.refused.slice(0, MAX_REASON)));
      this.#release(number);
    } else {
      this.#frame(Kind[frame], number);
      if (frame === 'close') this.#release(number);
    }
  }

  #receiveControl(number: number, body: Uint8Array): void {
    let m: unknown;
    try {
      m = JSON.parse(decoder.decode(body));
    } catch {
      throw new Violation('a control message that is not JSON');
    }
    if (!isObject(m)) throw new Violation('a control message that is not an object');
    if (number === 0) return this.#control(m, null);
    if (number <= this.#theirs || number % 2 === this.#next % 2) throw new Violation(`connection ${number} opened out of turn`);
    if (this.#links.size >= MAX_LINKS) throw new Violation(`more than ${MAX_LINKS} connections`);
    const { pod, id } = m;
    if (typeof pod !== 'string' || typeof id !== 'string' || this.#names.theirs.has(id)) throw new Violation('a connection without a pod or a name of its own');
    this.#theirs = number;
    const { port1, port2 } = new MessageChannel();
    this.#hold(number, port1, { t: '', pod, id }, false);
    this.#control(m, port2);
  }

  /** From the other device to a pod of this one, which trusts the order of what it gets. */
  #receiveFrame(kind: number | undefined, number: number, link: Link, body: Uint8Array): void {
    switch (kind) {
      case Kind.data: {
        link.in += body.byteLength;
        if (link.in > WINDOW) throw new Violation('more data than the window allows');
        if (link.finished || (link.ours && !link.accepted) || body.byteLength === 0) throw new Violation('data out of place');
        const copy = body.slice();
        return link.port.postMessage(copy, [copy.buffer]);
      }
      case Kind.credit: {
        const n = body.byteLength === 4 ? new DataView(body.buffer, body.byteOffset).getUint32(0) : 0;
        if (n === 0 || n > link.out) throw new Violation('credit for data that was not sent');
        link.out -= n;
        return link.port.postMessage(n satisfies Frame);
      }
      case Kind.accepted:
        if (!link.ours || link.accepted) throw new Violation('an answer that nobody waits for');
        link.accepted = true;
        return link.port.postMessage('accepted' satisfies Frame);
      case Kind.fin:
        if (link.finished || (link.ours && !link.accepted)) throw new Violation('an end out of place');
        link.finished = true;
        return link.port.postMessage('fin' satisfies Frame);
      case Kind.close:
        link.port.postMessage('close' satisfies Frame);
        return this.#release(number);
      case Kind.refused:
        if (!link.ours || link.accepted) throw new Violation('a refusal out of place');
        link.port.postMessage({ refused: text(body) } satisfies Frame);
        return this.#release(number);
      default:
        throw new Violation(`a frame of kind ${kind}`);
    }
  }

  #count(): void {
    const now = performance.now();
    this.#allowance = Math.min(BURST, this.#allowance + ((now - this.#counted) * RATE) / 1000) - 1;
    this.#counted = now;
    if (this.#allowance < 0) throw new Violation('too many messages');
  }

  #frame(kind: number, link: number, body: Uint8Array = new Uint8Array()): void {
    const frame = new Uint8Array(HEAD + body.byteLength);
    frame[0] = kind;
    new DataView(frame.buffer).setUint32(1, link);
    frame.set(body, HEAD);
    this.#send(frame);
  }
}

function text(body: Uint8Array): string {
  try {
    return decoder.decode(body.subarray(0, 4 * MAX_REASON)).slice(0, MAX_REASON);
  } catch {
    return 'connection refused';
  }
}
