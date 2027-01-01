// The broker of the browser in a process of Linux, so that a test can kill it:
// the same WebAssembly, a folder instead of a volume, and Unix sockets instead
// of message channels. What a page has and this does not is in test/browser.

import { createReadStream } from 'node:fs';
import * as fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { socketNet } from './sockets.ts';

interface GoProgram {
  argv: string[];
  env: Record<string, string>;
  importObject: WebAssembly.Imports;
  run(instance: WebAssembly.Instance): Promise<void>;
}

const { SOCKETS = '', DATA = '', WASM = '', WASM_EXEC = '', POD_NAME = '', NATS_MEMBERS = '' } = process.env;
const net = socketNet(SOCKETS, POD_NAME);
Object.assign(globalThis, { fs, path, podnet: net });
process.on('message', (from: string) => net.cut(from));
// A broker without the test that started it must not stay behind.
process.on('disconnect', () => process.exit(1));

await import(pathToFileURL(WASM_EXEC).href);
const go = new (globalThis as unknown as { Go: new () => GoProgram }).Go();
go.argv = ['broker'];
go.env = { POD_NAME, NATS_MEMBERS, NATS_STORE_DIR: DATA };
const chunks: Buffer[] = [];
for await (const chunk of createReadStream(WASM)) chunks.push(chunk as Buffer);
const { instance } = await WebAssembly.instantiate(Buffer.concat(chunks), go.importObject);
await go.run(instance);
process.exit();
