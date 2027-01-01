// The services that take a payment from the first request to the last entry, and
// what the tests ask them.

import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import type { Browser } from './harness.ts';

/** They have a disk, or prepare one. */
export const ANCHORED = ['platform', 'nats', 'postgres', 'migrate'];
export const STATELESS = ['payments-api', 'outbox-relay', 'processor', 'ledger', 'antifraud'];

const base = path.resolve(import.meta.dirname, '../../deploy/base');
export const manifests = (names: string[]) => Promise.all(names.map((s) => readFile(path.join(base, `${s}.yaml`), 'utf8')));

interface Pod {
  name: string;
  deployment: string;
  node?: string;
  reason?: string;
  ready: boolean;
  restarts: number;
}

export class Bank {
  readonly #b: Browser;

  constructor(b: Browser) {
    this.#b = b;
  }

  async get<T>(service: string, target: string): Promise<T> {
    const { status, text } = await this.#b.fetch(service, target);
    if (status !== 200) throw new Error(`${service} ${target}: ${status} ${text}`);
    return JSON.parse(text) as T;
  }

  async poll<T>(what: string, ask: () => Promise<T | false | undefined>, ms = 60_000): Promise<T> {
    let last: unknown;
    for (const end = Date.now() + ms; Date.now() < end; await new Promise((resolve) => setTimeout(resolve, 100))) {
      try {
        const answer = await ask();
        if (answer) return answer;
      } catch (err) {
        last = err;
      }
    }
    throw new Error(`waited too long for ${what}, last error: ${last}`);
  }

  async pods(): Promise<Pod[]> {
    return (await this.get<{ items: Pod[] }>('control-plane', '/api/pods')).items;
  }

  /** Takes one payment and returns its id. */
  async pay(customer: string): Promise<string> {
    const { status, text } = await this.#b.fetch('payments-api', '/v1/payments', {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': crypto.randomUUID() },
      body: JSON.stringify({ customer_id: customer, merchant_id: 'mer_1', amount: 1250, currency: 'BRL', method: 'pix', country: 'BR', device_id: `dev_${customer}` }),
    });
    assert.equal(status, 202, text);
    return (JSON.parse(text) as { id: string }).id;
  }

  async done(id: string): Promise<boolean> {
    return ['settled', 'declined'].includes((await this.get<{ status: string }>('payments-api', `/v1/payments/${id}`)).status);
  }

  invariants(): Promise<{ ok: boolean; violations: string[] }> {
    return this.get('payments-api', '/v1/invariants');
  }
}
