// The pod network over Unix sockets: one path for each port of each pod.

import { rmSync } from 'node:fs';
import { connect, createServer, type Server, type Socket } from 'node:net';
import path from 'node:path';
import type { PodConn, PodNet } from '../../runtime/src/types.ts';

type Handlers = Parameters<PodConn['bind']>;

class SocketConn implements PodConn {
  readonly #socket: Socket;
  #handlers: Handlers | null = null;
  #early: ((h: Handlers) => void)[] = [];
  #over = false;

  constructor(socket: Socket) {
    this.#socket = socket;
    socket.on('data', (b) => this.#deliver(([ondata]) => ondata(new Uint8Array(b))));
    socket.on('end', () => this.#deliver(([, , onclose]) => onclose(false)));
    socket.on('error', () => this.#deliver(([, , onclose]) => onclose(true)));
  }

  bind(...handlers: Handlers): void {
    this.#handlers = handlers;
    for (const deliver of this.#early.splice(0)) if (!this.#over) deliver(handlers);
  }

  send(b: Uint8Array): void {
    this.#socket.write(b, () => this.#deliver(([, oncredit]) => oncredit(b.byteLength)));
  }

  credit(): void {}

  closeWrite(): void {
    this.#socket.end();
  }

  close(): void {
    this.#over = true;
    // Not destroyed: what was written must still arrive.
    this.#socket.end();
  }

  /** The program sees the end of the connection and the other side does not. */
  cut(): void {
    this.#deliver(([, , onclose]) => onclose(true));
    this.#over = true;
    this.close = this.closeWrite = this.send = () => {};
  }

  #deliver(f: (h: Handlers) => void): void {
    if (this.#over) return;
    if (this.#handlers) f(this.#handlers);
    else this.#early.push(f);
  }
}

export interface SocketNet extends PodNet {
  /** Cuts one side of every connection that came from a pod. */
  cut(from: string): void;
}

export function socketNet(dir: string, self: string): SocketNet {
  const servers = new Map<number, Server>();
  const conns = new Map<SocketConn, string>();
  const at = (service: string, port: number): string => path.join(dir, `${service}-${port}`);
  return {
    dial(service, port) {
      return new Promise((resolve, reject) => {
        const socket = connect({ path: at(service, port), allowHalfOpen: true });
        socket.once('error', reject);
        socket.once('connect', () => {
          socket.off('error', reject);
          socket.write(`${self}\n`);
          resolve(new SocketConn(socket));
        });
      });
    },
    listen(port, onconn) {
      const server = createServer({ allowHalfOpen: true }, (socket) => {
        // The first line says who it is.
        socket.once('readable', () => {
          const name: number[] = [];
          for (let b: Buffer | null; (b = socket.read(1) as Buffer | null) && b[0] !== 10; ) name.push(b[0]!);
          const from = String.fromCharCode(...name);
          const conn = new SocketConn(socket);
          conns.set(conn, from);
          socket.once('close', () => conns.delete(conn));
          onconn(conn, from);
        });
        socket.on('error', () => {});
      });
      // A process that was killed leaves the path behind, and one that is frozen still has it.
      rmSync(at(self, port), { force: true });
      server.listen(at(self, port));
      servers.set(port, server);
      return undefined;
    },
    unlisten(port) {
      servers.get(port)?.close();
      servers.delete(port);
    },
    cut(from) {
      for (const [conn, name] of conns) if (name === from) conn.cut();
    },
  };
}
