import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { after, before, test } from 'node:test';
import { described, generatedComponents, goComponents, npmComponents, render } from './notices.mjs';

const here = path.join(import.meta.dirname, 'notices');
let dir;

before(async () => (dir = await mkdtemp(path.join(tmpdir(), 'notices-'))));
after(() => rm(dir, { recursive: true, force: true }));

/** A package in a node_modules folder. */
async function install(name, files) {
  const at = path.join(dir, 'node_modules', name);
  await mkdir(at, { recursive: true });
  for (const [f, text] of Object.entries({ 'package.json': JSON.stringify({ name, version: '1.0.0' }), 'index.js': '', ...files })) await writeFile(path.join(at, f), text);
  return path.join(at, 'index.js');
}

/** A description of binaries in a folder of its own. */
async function describe(pieces, texts = {}) {
  const at = await mkdtemp(path.join(dir, 'described-'));
  await mkdir(path.join(at, 'texts'));
  await writeFile(path.join(at, 'contents.json'), JSON.stringify({ texts: Object.fromEntries(Object.keys(texts).map((t) => [t, 'https://example.com'])), pieces }));
  for (const [name, text] of Object.entries(texts)) await writeFile(path.join(at, 'texts', `${name}.txt`), text);
  return described(at);
}

/** A zip archive without compression, which is enough for the reader. */
function zip(files) {
  const local = [];
  const central = [];
  let at = 0;
  for (const [name, text] of Object.entries(files)) {
    const [n, data] = [Buffer.from(name), Buffer.from(text)];
    const head = Buffer.alloc(30);
    head.writeUInt16LE(n.length, 26);
    const entry = Buffer.alloc(46);
    entry.writeUInt32LE(data.length, 20);
    entry.writeUInt16LE(n.length, 28);
    entry.writeUInt32LE(at, 42);
    local.push(head, n, data);
    central.push(entry, n);
    at += 30 + n.length + data.length;
  }
  const end = Buffer.alloc(22);
  end.write('PK\x05\x06', 'latin1');
  end.writeUInt16LE(Object.keys(files).length, 10);
  end.writeUInt32LE(at, 16);
  return Buffer.concat([...local, ...central, end]);
}

test('every text has an address, a file and a use', async () => {
  const { texts, pieces } = JSON.parse(await readFile(path.join(here, 'contents.json'), 'utf8'));
  const files = (await readdir(path.join(here, 'texts'))).map((f) => f.replace(/\.txt$/, ''));
  const used = new Set(Object.values(pieces).flatMap((p) => p.contains.flatMap((c) => c.texts)));
  assert.deepEqual(files.sort(), Object.keys(texts).sort());
  assert.deepEqual([...used].sort(), Object.keys(texts).sort());
  for (const f of files) assert.ok((await readFile(path.join(here, 'texts', `${f}.txt`), 'utf8')).trim().length > 100, f);
});

test('a Go program brings Go, its modules and what they copied', async () => {
  const found = new Map((await goComponents('./cmd/lake-writer')).map((c) => [c.name, c.texts.join('\n')]));
  assert.match(found.get('Go') ?? '', /Copyright 2009 The Go Authors/);
  assert.match(found.get('github.com/nats-io/nats.go') ?? '', /Apache License/);
  assert.match(found.get('github.com/klauspost/compress') ?? '', /Caleb Spare/, 'the license of xxhash is next to its copy');
  assert.ok(![...found.keys()].some((n) => n.endsWith('payments-cluster')), 'our own module is not a third party');
});

test('a package without a license breaks the build', async () => {
  const known = await describe({});
  const good = await install('good', { LICENSE: 'do what you want' });
  const bad = await install('@scope/bad', {});
  assert.deepEqual((await npmComponents(known, [good, 'runtime/src/net.ts'], [])).map((c) => [c.name, c.version, c.texts]), [['good', '1.0.0', ['do what you want']]]);
  await assert.rejects(npmComponents(known, [good, bad], []), /@scope\/bad 1\.0\.0 has no license file/);
});

test('a binary needs a description of this version', async () => {
  const file = await install('binary', { LICENSE: 'the license of the package' });
  await assert.rejects(npmComponents(await describe({}), [], [file]), /nobody described what is inside the files of binary/);
  const contains = [{ name: 'libinside', texts: ['inside'] }];
  const texts = { inside: 'the license of what is inside' };
  await assert.rejects(npmComponents(await describe({ binary: { version: '0.9.0', contains } }, texts), [], [file]), /describes binary 0\.9\.0, not 1\.0\.0/);
  const found = await npmComponents(await describe({ binary: { version: '1.0.0', contains } }, texts), [], [file]);
  assert.deepEqual(found.map((c) => c.texts[0]), ['the license of the package', 'the license of what is inside']);
  await assert.rejects(npmComponents(await describe({ binary: { version: '1.0.0', contains } }), [], [file]), /does not say where the text inside comes from/);
  await assert.rejects(generatedComponents(await describe({}), 'maker', ['made.wasm']), /nobody described the wasm files that images\/maker\/build\.ts makes/);
});

test('Python packages are found inside the archive', async () => {
  const archive = path.join(dir, 'app.zip');
  const files = { 'app/main.py': 'pass', 'tool-2.1.dist-info/METADATA': 'Metadata-Version: 2.1\nName: tool\nVersion: 2.1\n' };
  await writeFile(archive, zip({ ...files, 'tool-2.1.dist-info/licenses/LICENSE': 'the license of the tool' }));
  const known = await describe({});
  assert.deepEqual((await generatedComponents(known, 'python', [archive])).map((c) => [c.name, c.version, c.texts]), [['tool', '2.1', ['the license of the tool']]]);
  await writeFile(archive, zip(files));
  await assert.rejects(generatedComponents(known, 'python', [archive]), /tool 2\.1 has no license file/);
});

test('the document says what is in each image and has each license once', () => {
  const text = render({
    one: [{ name: 'b', version: '2', texts: ['Shared terms\n'] }, { name: 'a', version: '1', source: 'https://a.example', texts: ['Own terms'] }],
    two: [{ name: 'b', version: '2', texts: ['Shared   terms'] }, { name: 'c', texts: ['Shared terms'] }],
  });
  assert.match(text, /one:\n {2}a 1 {2}https:\/\/a\.example\n {2}b 2\n\ntwo:\n {2}b 2\n {2}c\n/);
  assert.equal(text.match(/Shared terms/g)?.length, 1);
  assert.match(text, /=\nb 2\nc\n-+\n\nShared terms/);
});
