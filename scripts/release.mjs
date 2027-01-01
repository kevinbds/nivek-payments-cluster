// What turns the runtime and the images in dist/ into a folder that a static
// host can serve:
//
//   client.js, member.js, kernel.js, pod.js, wasm_exec.js, images/   what build.mjs made
//   multiverse.js, multiverse-worker.js   plays universes without a cluster, see docs/multiverse.md
//   client.d.ts, member.d.ts, multiverse.d.ts   the types of what a page imports
//   manifests.yaml   everything in deploy/base, to give to Cluster.start
//   source/          the code inside the images and the manifests, at the paths that
//                    code.file.path has in a span; index.json lists them, because
//                    a static host cannot, and many answer a wrong path with a page
//   LICENSES.txt     our license and the ones of everything that is in the images

import { execFile } from 'node:child_process';
import { copyFile, mkdir, mkdtemp, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';
import { render, unzip } from './notices.mjs';

const run = promisify(execFile);
const root = path.resolve(import.meta.dirname, '..');

/** Static hosts limit the size of a file; the smallest limit in common use is 25 MB. */
export const PART = 20 << 20;

/** What a page imports. */
const ENTRIES = ['client', 'member', 'multiverse'];
const RUNTIME = [...ENTRIES.map((e) => `${e}.js`), 'kernel.js', 'pod.js', 'multiverse-worker.js', 'wasm_exec.js', 'images'];
const ADDED = [...ENTRIES.map((e) => `${e}.d.ts`), 'manifests.yaml', 'source', 'LICENSES.txt'];
/** What is worth reading. The inputs of an image may also have models and test data. */
const CODE = /\.(go|ts|py|sql|yaml|txt)$/;

/** The files of this module that the compiler puts in a Go image, or in a test binary, embedded ones included. @returns {Promise<string[]>} */
export async function goSources(pkg, test = false) {
  const format = '{{if .Module}}{{if .Module.Main}}{{$d := .Dir}}{{range .GoFiles}}{{$d}}/{{.}}\n{{end}}{{range .EmbedFiles}}{{$d}}/{{.}}\n{{end}}{{end}}{{end}}';
  const { stdout } = await run('go', ['list', '-deps', `-test=${test}`, '-f', format, pkg], { cwd: root, env: { ...process.env, GOOS: 'js', GOARCH: 'wasm' }, maxBuffer: 16 << 20 });
  // The main function of a test binary is in the cache of Go, under a full path.
  return stdout.split('\n').filter((f) => f !== '' && !f.includes('//'));
}

/**
 * @param {string} out a folder with the runtime and the images. What is not part of a release, such as a page, stays
 * @param {string[]} images the names in images/index.json
 * @param {Record<string, { components: import('./notices.mjs').Component[], sources: string[] }>} contents
 * @param {string} manifests
 */
export async function finish(out, images, contents, manifests = path.join(root, 'deploy/base')) {
  for (const f of ADDED) await rm(path.join(out, f), { recursive: true, force: true });
  for (const [file, text] of Object.entries(await pageTypes())) await writeFile(path.join(out, file), text);
  const yaml = (await readdir(manifests)).filter((f) => f.endsWith('.yaml')).sort().map((f) => path.join(manifests, f));
  await writeFile(path.join(out, 'manifests.yaml'), join(await Promise.all(yaml.map((f) => readFile(f, 'utf8'))), images));
  await copySources(path.join(out, 'source'), [...yaml, ...Object.values(contents).flatMap((c) => c.sources)]);
  const ours = [{ name: 'payments-cluster', texts: [await readFile(path.join(root, 'LICENSE'), 'utf8')] }];
  const components = Object.fromEntries(Object.entries(contents).map(([name, c]) => [name, c.components]));
  await writeFile(path.join(out, 'LICENSES.txt'), render({ 'this project': ours, ...components }));
  await check(out);
}

/**
 * The types of what a page imports, each in one file: the interfaces that come from another module are copied into it, and
 * a module whose classes are exported again goes in whole.
 */
export async function pageTypes() {
  const to = await mkdtemp(path.join(tmpdir(), 'page-types-'));
  try {
    const tsc = path.join(root, 'node_modules/typescript/bin/tsc');
    await run(process.execPath, [tsc, '--project', root, '--noEmit', 'false', '--declaration', '--emitDeclarationOnly', '--rootDir', root, '--outDir', to]);
    const read = (name) => readFile(path.join(to, 'runtime/src', name), 'utf8');
    return Object.fromEntries(await Promise.all(ENTRIES.map(async (e) => [`${e}.d.ts`, await inOneFile(await read(`${e}.d.ts`), read)])));
  } finally {
    await rm(to, { recursive: true, force: true });
  }
}

const AGAIN = /^export \{ .* \} from '\.\/(.*)\.ts';\n/gm;
const FROM = /^(?:import|export) type \{ (.*) \} from '\.\/(.*)\.ts';\n/gm;

async function inOneFile(text, read) {
  for (const [line, module] of text.matchAll(AGAIN)) {
    const whole = await read(`${module}.d.ts`);
    text = text.replace(line, () => whole);
  }
  /** Each interface once, also when it is both imported and exported. */
  const copies = new Map();
  for (const [, names, module] of text.matchAll(FROM)) {
    const types = await read(`${module}.d.ts`);
    for (const name of names.split(', ')) {
      const copy = new RegExp(`^export interface ${name} \\{.*?^\\}\\n`, 'ms').exec(types);
      if (!copy) throw new Error(`release: ${module}.ts has no interface ${name}, and a page needs its type`);
      copies.set(name, copy[0]);
    }
  }
  return [...copies.values(), text.replace(FROM, '')].join('');
}

/** One YAML document after the other. A pod whose image is missing would only fail in the browser. */
export function join(files, images) {
  const text = files.map((f) => `${f.trim()}\n`).join('---\n');
  // The rule of PodTemplate.Image in internal/controlplane/manifest.
  for (const document of text.split(/^---$/m)) {
    const container = /^\s+(?:- )?image: "?([^\s"]+)"?$/m.exec(document)?.[1];
    if (!container) continue;
    const image = /cluster\.browser\/image: "?([\w-]+)"?$/m.exec(document)?.[1] ?? path.posix.basename(container.split('@')[0]).split(':')[0];
    if (!images.includes(image)) throw new Error(`release: the manifests use the image ${image}, which is not in the build`);
  }
  return text;
}

async function copySources(to, files) {
  const inside = files.map((f) => path.relative(root, path.resolve(root, f)).split(path.sep).join('/'));
  const names = [...new Set(inside)].filter((f) => CODE.test(f) && !/^\.\.|^build\/|(^|\/)node_modules\//.test(f)).sort();
  for (const f of names) {
    await mkdir(path.dirname(path.join(to, f)), { recursive: true });
    await copyFile(path.join(root, f), path.join(to, f));
  }
  await writeFile(path.join(to, 'index.json'), JSON.stringify(names, null, 1) + '\n');
}

/** Fails when the folder has what a public release must not have. */
export async function check(out) {
  const wrong = [];
  const top = await readdir(out);
  for (const f of [...RUNTIME, ...ADDED]) if (!top.includes(f)) wrong.push(`${f} is missing`);
  const { stdout } = await run('go', ['env', 'GOMODCACHE'], { cwd: root });
  const here = [root, stdout.trim()];
  const files = (await readdir(out, { recursive: true, withFileTypes: true })).filter((f) => f.isFile()).map((f) => path.join(f.parentPath, f.name));
  for (const file of files) {
    const name = path.relative(out, file);
    if ((await stat(file)).size > PART) wrong.push(`${name} is larger than ${PART >> 20} MiB`);
    const bytes = await readFile(file);
    if (/\.map$/.test(name) || (/\.m?js$/.test(name) && /^\/\/[#@] sourceMappingURL=/m.test(bytes.toString('latin1')))) wrong.push(`${name} has a source map`);
    const contents = /\.(zip|whl)$/.test(name) ? [...unzip(bytes)].map(([inner, read]) => [`${name}/${inner}`, read()]) : [[name, bytes]];
    for (const [where, data] of contents) for (const dir of here) if (data.includes(`${dir}/`)) wrong.push(`${where} has the path ${dir}`);
  }
  if (wrong.length > 0) throw new Error(`release: ${wrong.join('\n')}`);
}
