// The licenses of everything that goes into dist/, found in what each image is
// made of. A license that cannot be found is an error: the images must not be
// published without it.

import { execFile } from 'node:child_process';
import { readdir, readFile } from 'node:fs/promises';
import path from 'node:path';
import { promisify } from 'node:util';
import { inflateRawSync } from 'node:zlib';

const run = promisify(execFile);
const root = path.resolve(import.meta.dirname, '..');
const HELP = 'see scripts/notices/README.md';
const LICENSE = /^(un)?licen[cs]e|^copying|^copyright|^notice|^patents/i;
const CODE = /\.(go|js|mjs|cjs|ts|json|map|py|html)$/i;

/**
 * @typedef {object} Component
 * @property {string} name
 * @property {string} [version]
 * @property {string} [source] where the code is
 * @property {string[]} texts
 */

/** What scripts/notices says about the binaries. Pieces are npm packages, or images whose build.ts makes binaries. */
export async function described(dir = path.join(root, 'scripts/notices')) {
  const { texts, pieces } = JSON.parse(await readFile(path.join(dir, 'contents.json'), 'utf8'));
  const text = (name) => {
    if (!texts[name]) throw new Error(`notices: contents.json does not say where the text ${name} comes from`);
    return readFile(path.join(dir, 'texts', `${name}.txt`), 'utf8');
  };
  return {
    versionFile: (piece) => pieces[piece]?.versionFile,
    /** Null when nobody described the piece. The version must be the one that somebody looked at. @returns {Promise<Component[] | null>} */
    async contents(piece, version) {
      const known = pieces[piece];
      if (!known) return null;
      if (known.version !== version) throw new Error(`notices: contents.json describes ${piece} ${known.version}, not ${version}: ${HELP}`);
      return Promise.all(known.contains.map(async (c) => ({ ...c, texts: await Promise.all(c.texts.map(text)) })));
    },
  };
}

/** Its runtime and library are in every Go image, and wasm_exec.js is next to them. @returns {Promise<Component>} */
export async function goItself() {
  const { stdout } = await run('go', ['env', 'GOROOT', 'GOVERSION'], { cwd: root });
  const [goroot, version] = stdout.trim().split('\n');
  return complete({ name: 'Go', version: version.slice(2), source: 'https://go.dev', texts: await licensesIn(goroot) });
}

/** Go itself, and every module with a package in the program, or in its test binary. @returns {Promise<Component[]>} */
export async function goComponents(pkg, test = false) {
  const format = '{{.Dir}}\t{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Version}}\t{{.Dir}}{{end}}{{end}}';
  const options = { cwd: root, env: { ...process.env, GOOS: 'js', GOARCH: 'wasm' }, maxBuffer: 16 << 20 };
  const { stdout } = await run('go', ['list', '-deps', `-test=${test}`, '-f', format, pkg], options);
  /** @type {Map<string, { version: string, dirs: Set<string> }>} */
  const modules = new Map();
  for (const line of stdout.trim().split('\n')) {
    const [dir, name, version, top] = line.split('\t');
    if (!name) continue;
    const module = modules.get(name) ?? { version, dirs: new Set() };
    modules.set(name, module);
    // A package copied from another project keeps its license next to it.
    for (let d = dir; d.startsWith(top); d = path.dirname(d)) module.dirs.add(d);
  }
  const found = [...modules].map(async ([name, { version, dirs }]) => {
    const texts = (await Promise.all([...dirs].sort().map(licensesIn))).flat();
    return complete({ name, version, source: `https://pkg.go.dev/${name}@${version}`, texts });
  });
  return Promise.all([goItself(), ...found]);
}

/**
 * The packages of node_modules in a JavaScript image.
 *
 * @param {Awaited<ReturnType<typeof described>>} known
 * @param {string[]} bundled files that esbuild put in the program
 * @param {string[]} copied files published as they are
 * @returns {Promise<Component[]>}
 */
export async function npmComponents(known, bundled, copied) {
  const binary = new Set(copied.map(packageOf));
  const packages = new Set([...bundled.map(packageOf), ...binary]);
  packages.delete(undefined);
  const found = [...packages].map(async (dir) => {
    const { name, version } = JSON.parse(await readFile(path.join(dir, 'package.json'), 'utf8'));
    const own = { name, version, source: `https://www.npmjs.com/package/${name}/v/${version}`, texts: await licensesIn(dir) };
    const inside = await known.contents(name, version);
    if (!inside && binary.has(dir)) throw new Error(`notices: nobody described what is inside the files of ${name}: ${HELP}`);
    // The description of a package without a license file starts with the package itself.
    if (inside && own.texts.length === 0) return inside;
    return [complete(own), ...(inside ?? [])];
  });
  return (await Promise.all(found)).flat();
}

/**
 * What build.ts of an image made. Python packages say what they are inside
 * their archive; a wasm file does not.
 *
 * @returns {Promise<Component[]>}
 */
export async function generatedComponents(known, image, files) {
  const piece = `images/${image}`;
  const file = known.versionFile(piece);
  const inside = file ? await known.contents(piece, JSON.parse(await readFile(path.join(root, file), 'utf8')).version) : null;
  if (!inside && files.some((f) => f.endsWith('.wasm'))) throw new Error(`notices: nobody described the wasm files that ${piece}/build.ts makes: ${HELP}`);
  const archives = files.filter((f) => /\.(zip|whl)$/.test(f));
  const wheels = await Promise.all(archives.map(async (f) => wheelsIn(f, await readFile(f))));
  return [...(inside ?? []), ...wheels.flat()];
}

/** One document for all images. @param {Record<string, Component[]>} images */
export function render(images) {
  const lines = [
    'LICENSES',
    '',
    'The files in this folder contain software of the projects below, each under its own',
    'terms. The build makes this list from what goes into each image. The licenses follow it.',
    '',
  ];
  const label = (c) => (c.version ? `${c.name} ${c.version}` : c.name);
  /** The same license, word for word, appears once. @type {Map<string, { text: string, of: Set<string> }>} */
  const texts = new Map();
  for (const [image, components] of Object.entries(images)) {
    lines.push(`${image}:`);
    for (const c of [...components].sort((a, b) => a.name.localeCompare(b.name, 'en'))) {
      lines.push(`  ${label(c)}${c.source ? `  ${c.source}` : ''}`);
      for (const text of c.texts) {
        const key = text.replace(/\s+/g, ' ').trim();
        const entry = texts.get(key) ?? { text: text.replace(/\r\n?/g, '\n').replace(/^\n+|\s+$/g, ''), of: new Set() };
        texts.set(key, entry);
        entry.of.add(label(c));
      }
    }
    lines.push('');
  }
  for (const { text, of } of texts.values()) lines.push('='.repeat(88), ...[...of].sort(), '-'.repeat(88), '', text, '');
  return lines.join('\n');
}

function complete(component) {
  if (component.texts.length === 0) throw new Error(`notices: ${component.name} ${component.version} has no license file: ${HELP}`);
  return component;
}

async function licensesIn(dir) {
  const files = await readdir(dir, { withFileTypes: true });
  const names = files.filter((f) => f.isFile() && LICENSE.test(f.name) && !CODE.test(f.name)).map((f) => f.name);
  return Promise.all(names.sort().map((n) => readFile(path.join(dir, n), 'utf8')));
}

/** The folder of the package that owns a file, or undefined for our own files. */
function packageOf(file) {
  return /^.*\/node_modules\/(?:@[^/]+\/)?[^/]+/.exec(path.resolve(root, file).split(path.sep).join('/'))?.[0];
}

/** @returns {Component[]} */
function wheelsIn(file, bytes) {
  const files = unzip(bytes);
  const found = [];
  for (const [name, read] of files) {
    const dir = /^(.*\.dist-info\/)METADATA$/.exec(name)?.[1];
    if (!dir) continue;
    const metadata = read().toString('utf8');
    const [project, version] = ['Name', 'Version'].map((key) => new RegExp(`^${key}: (.+)$`, 'm').exec(metadata)?.[1]?.trim());
    const texts = [...files].filter(([n]) => n.startsWith(dir) && LICENSE.test(path.posix.basename(n))).map(([, get]) => get().toString('utf8'));
    found.push(complete({ name: project, version, source: `https://pypi.org/project/${project}/${version}/`, texts }));
  }
  if (found.length === 0) throw new Error(`notices: ${file} has no Python package that says what it is`);
  return found;
}

/** The files of a zip archive, from its central directory. @returns {Map<string, () => Buffer>} */
export function unzip(bytes) {
  const end = bytes.lastIndexOf(Buffer.from('PK\x05\x06', 'latin1'));
  if (end < 0) throw new Error('notices: not a zip file');
  const files = new Map();
  let at = bytes.readUInt32LE(end + 16);
  for (let n = bytes.readUInt16LE(end + 10); n > 0; n--) {
    const [method, size] = [bytes.readUInt16LE(at + 10), bytes.readUInt32LE(at + 20)];
    const [name, extra, comment] = [28, 30, 32].map((o) => bytes.readUInt16LE(at + o));
    const local = bytes.readUInt32LE(at + 42);
    const start = local + 30 + bytes.readUInt16LE(local + 26) + bytes.readUInt16LE(local + 28);
    const data = bytes.subarray(start, start + size);
    files.set(bytes.toString('utf8', at + 46, at + 46 + name), () => (method === 0 ? data : inflateRawSync(data)));
    at += 46 + name + extra + comment;
  }
  return files;
}
