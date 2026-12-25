// The network as seen by one participant. The kernel is asked once per
// connection; after that the bytes go through a MessageChannel whose ends are
// held by the two pods.

import type { KernelToNet, NetToKernel } from './protocol.ts';
import { WINDOW } from './stream.ts';
import type { PodConn, PodNet } from './types.ts';

/** What travels on the channel. A number is credit for bytes already consumed. */
export type Frame = Uint8Array | number | 'accepted' | 'fin' | 'close' | { refused: string };

/** Credit travels in steps of this size: a message for each small read costs more than the data. */
const CREDIT_STEP = WINDOW / 4;
/** A pod in a busy loop never answers. It is alive, so the kernel has nothing to say about it either. */
const DIAL_TIMEOUT = 10_000;
/** Checks in a row that must find nothing new before a dead peer counts as silent, and the time between them. */
const QUIET_CHECKS = 3;
const QUIET_PAUSE = 20;

interface Handlers {
  ondata: (b: Uint8Array) => void;
  oncredit: (n: number) => void;
  onclose: (reset: boolean) => void;
}

class PortConn implements PodConn {
  readonly #port: MessagePort;
  readonly #forget: () => void;
  #handlers: Handlers | null = null;
  /** What arrived before bind. */
  #early: ((h: Handlers) => void)[] = [];
  /** Settles the dial. Null on the accepting side and after the answer. */
  #answer: ((refused: string | null) => void) | null;
  /** Frames received, to notice when they stop. */
  #frames = 0;
  /** Bytes sent that the peer did not consume yet, as far as it said. */
  #unread = 0;
  /** Bytes consumed here that the peer does not know about yet. */
  #owed = 0;
  #finished = false;
  #peerFinished = false;
  #peerGone = false;
  /** onclose(true) was the last callback. */
  #over = false;
  #closed = false;
  #left = false;

  constructor(port: MessagePort, forget: () => void, answer: ((refused: string | null) => void) | null) {
    this.#port = port;
    this.#forget = forget;
    this.#answer = answer;
    port.onmessage = (e: MessageEvent<Frame>) => this.#receive(e.data);
    // Comes after the last frame when the worker on the other side ends. Not every browser has it.
    port.addEventListener('close', () => this.#died());
  }

  bind(ondata: Handlers['ondata'], oncredit: Handlers['oncredit'], onclose: Handlers['onclose']): void {
    const h = { ondata, oncredit, onclose };
    this.#handlers = h;
    for (const deliver of this.#early.splice(0)) if (!this.#closed) deliver(h);
  }

  send(b: Uint8Array): void {
    // Another goroutine may close while a write is on its way here.
    if (this.#closed || this.#finished || b.byteLength === 0) return;
    if (this.#peerGone) {
      // What TCP does with data for a closed socket. Later, because callers do not expect a callback inside send.
      queueMicrotask(() => this.#reset());
      return;
    }
    // Only a buffer that holds nothing else can be given away.
    const whole = b.buffer instanceof ArrayBuffer && b.byteLength === b.buffer.byteLength ? b : b.slice();
    this.#unread += b.byteLength;
    this.#port.postMessage(whole, [whole.buffer as ArrayBuffer]);
  }

  credit(n: number): void {
    this.#owed += n;
    if (this.#owed >= CREDIT_STEP) this.#repay();
  }

  closeWrite(): void {
    if (this.#closed || this.#finished) return;
    this.#finished = true;
    if (!this.#peerGone) this.#port.postMessage('fin' satisfies Frame);
  }

  close(): void {
    if (this.#closed) return;
    // The peer takes what is still missing for data that nobody read.
    this.#repay();
    this.#closed = true;
    this.#early = [];
    this.#handlers = null;
    if (!this.#peerGone) this.#port.postMessage('close' satisfies Frame);
    this.#leave();
  }

  /** Gives up on a dial that has no answer yet. A target that wakes up later finds the connection closed. */
  abandon(reason: string): void {
    if (this.#answer) this.#settle(reason);
  }

  /**
   * The kernel says that the pod on the other side is dead. That comes on
   * another port and can overtake what the pod sent before it died, so it
   * counts only when no more frames come.
   */
  lost(): void {
    let seen = -1;
    let quiet = 0;
    const check = (): void => {
      if (this.#closed || this.#over || this.#peerGone) return;
      quiet = this.#frames === seen ? quiet + 1 : 0;
      seen = this.#frames;
      if (quiet === QUIET_CHECKS) this.#died();
      else setTimeout(check, QUIET_PAUSE);
    };
    check();
  }

  #receive(frame: Frame): void {
    if (this.#closed || this.#over) return;
    this.#frames++;
    if (frame instanceof Uint8Array) {
      this.#deliver((h) => h.ondata(frame));
    } else if (typeof frame === 'number') {
      this.#unread -= frame;
      this.#deliver((h) => h.oncredit(frame));
    } else if (frame === 'accepted') {
      this.#settle(null);
    } else if (frame === 'fin') {
      this.#peerFinished = true;
      this.#deliver((h) => h.onclose(false));
    } else if (frame === 'close') {
      this.#peerGone = true;
      this.#leave();
      // The peer left without reading everything: the writer must know it was lost.
      if (this.#unread > 0) this.#reset();
      else if (!this.#peerFinished) this.#deliver((h) => h.onclose(false));
    } else {
      this.#settle(frame.refused);
    }
  }

  /** The channel ended. Without a goodbye, the pod on the other side died. */
  #died(): void {
    if (this.#closed || this.#peerGone) return;
    this.#peerGone = true;
    this.#leave();
    if (this.#answer) this.#settle('connection reset');
    else this.#reset();
  }

  /**
   * Nothing more can come or go. From here on only the program holds the
   * connection, so one that it dropped without closing goes away with its data.
   */
  #leave(): void {
    if (this.#left) return;
    this.#left = true;
    this.#port.close();
    this.#forget();
  }

  #reset(): void {
    if (this.#over) return;
    this.#over = true;
    this.#deliver((h) => h.onclose(true));
  }

  #settle(refused: string | null): void {
    const answer = this.#answer;
    this.#answer = null;
    if (refused !== null) this.close();
    answer?.(refused);
  }

  #repay(): void {
    if (this.#owed > 0 && !this.#closed && !this.#peerGone) this.#port.postMessage(this.#owed);
    this.#owed = 0;
  }

  #deliver(f: (h: Handlers) => void): void {
    if (this.#closed) return;
    if (this.#handlers) f(this.#handlers);
    else this.#early.push(f);
  }
}

export class Network implements PodNet {
  readonly #uid: string;
  readonly #kernel: (m: NetToKernel, transfer: Transferable[]) => void;
  readonly #listeners = new Map<number, (c: PodConn, from: string) => void>();
  readonly #conns = new Map<string, PortConn>();
  #dialed = 0;

  constructor(uid: string, kernel: (m: NetToKernel, transfer: Transferable[]) => void) {
    this.#uid = uid;
    this.#kernel = kernel;
  }

  dial(service: string, port: number): Promise<PodConn> {
    const id = `${this.#uid}/${++this.#dialed}`;
    const { port1, port2 } = new MessageChannel();
    return new Promise((resolve, reject) => {
      const conn = this.#track(id, port1, (refused) => {
        clearTimeout(timer);
        if (refused === null) resolve(conn);
        else reject(new Error(refused));
      });
      const timer = setTimeout(() => conn.abandon('connection timed out'), DIAL_TIMEOUT);
      this.#kernel({ t: 'dial', id, service, port, via: port2 }, [port2]);
    });
  }

  listen(port: number, onconn: (c: PodConn, from: string) => void): string | undefined {
    if (this.#listeners.has(port)) return 'address already in use';
    this.#listeners.set(port, onconn);
    return undefined;
  }

  unlisten(port: number): void {
    this.#listeners.delete(port);
  }

  /** Closes what the program left open, as an operating system does when a process ends. */
  close(): void {
    for (const conn of [...this.#conns.values()]) conn.close();
  }

  /** Messages of the kernel about connections. */
  handle(m: KernelToNet): void {
    if (m.t === 'reset') {
      this.#conns.get(m.id)?.lost();
      return;
    }
    const onconn = this.#listeners.get(m.port);
    if (!onconn) {
      m.via.postMessage({ refused: 'connection refused' } satisfies Frame);
      m.via.close();
      this.#kernel({ t: 'closed', id: m.id }, []);
      return;
    }
    const conn = this.#track(m.id, m.via, null);
    m.via.postMessage('accepted' satisfies Frame);
    onconn(conn, m.from);
  }

  #track(id: string, port: MessagePort, answer: ((refused: string | null) => void) | null): PortConn {
    const forget = (): void => {
      this.#conns.delete(id);
      this.#kernel({ t: 'closed', id }, []);
    };
    const conn = new PortConn(port, forget, answer);
    this.#conns.set(id, conn);
    return conn;
  }
}
