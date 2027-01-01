// Builds everything a page needs into dist/.
//
//   node scripts/build.mjs                 a release: everything, ready to serve
//   node scripts/build.mjs broker query    only these images, plus the runtime
//
// release.mjs says what a release has besides the runtime and the images.
//
// Go keeps its own build cache, an image whose bytes did not change is not cut
// again, and generated assets are kept while their inputs are the same, so a
// second run takes a few seconds.

import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { cp, mkdir, readdir, readFile, realpath, rm, stat, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import * as esbuild from 'esbuild';
import { described, generatedComponents, goComponents, goItself, npmComponents } from './notices.mjs';
import { goOverlay } from './overlay.mjs';
import { finish, goSources, PART } from './release.mjs';

const run = promisify(execFile);
const root = path.resolve(import.meta.dirname, '..');

/** The Go images of the project. The ones without a folder yet are left out. */
const GO_IMAGES = ['broker', 'payments-cluster', 'telemetry', 'lake-writer', 'multiverse'];
/** What runs of these is their test binary: internal/multiverse says why. No pod uses them. */
const TESTS = ['multiverse'];

/**
 * @typedef {object} Options
 * @property {string} out where to write, dist/ by default
 * @property {Record<string, string>} go image name to Go package path
 * @property {Record<string, string>} js image name to folder
 * @property {boolean} keep keep in the index the images that were not built now
 * @property {boolean} release also write the licenses, the sources and the manifests, and check the result
 */

/** @param {Partial<Options>} options */
export async function build(options = {}) {
  const out = options.out ?? path.join(root, 'dist');
  const go = options.go ?? (await defaultGo());
  const js = options.js ?? (await defaultJs());
  const images = path.join(out, 'images');
  await mkdir(images, { recursive: true });
  const old = await readIndex(images);
  const overlay = await goOverlay();
  /** What went into each image, for a release. */
  const contents = options.release ? { known: await described(), images: {} } : null;
  const [, ...entries] = await Promise.all([
    buildRuntime(out, contents),
    ...Object.entries(go).map(([name, pkg]) => buildGo(images, name, pkg, old[name], contents, overlay)),
    ...Object.entries(js).map(([name, dir]) => buildJs(images, name, dir, contents)),
  ]);
  /** @type {Record<string, any>} */
  const index = { ...(options.keep ? old : {}), ...Object.fromEntries(entries) };
  await writeFile(path.join(images, 'index.json'), JSON.stringify(sorted(index), null, 2) + '\n');
  // Parts and folders of images that no longer exist.
  const used = new Set(['index.json', ...Object.entries(index).flatMap(([name, i]) => (i.kind === 'go' ? i.parts : [name]))]);
  for (const f of await readdir(images)) if (!used.has(f)) await rm(path.join(images, f), { recursive: true });
  if (contents) await finish(out, Object.keys(index), sorted(contents.images));
  return index;
}

async function buildRuntime(out, contents) {
  const { stdout } = await run('go', ['env', 'GOROOT', 'GOVERSION'], { cwd: root });
  const [goroot, version] = stdout.trim().split('\n');
  // The kernel, the pods and wasm_exec.js load each other by address. The hash
  // in it keeps a cache from mixing two versions.
  const hash = createHash('sha256').update(version);
  for (const f of await filesIn(path.join(root, 'runtime/src'))) hash.update(await readFile(f));
  const [{ metafile }] = await Promise.all([
    esbuild.build({
      absWorkingDir: root,
      metafile: true,
      entryPoints: ['kernel', 'pod', 'client', 'member', 'multiverse', 'multiverse-worker'].map((f) => path.join(root, 'runtime/src', `${f}.ts`)),
      outdir: out,
      bundle: true,
      format: 'esm',
      target: 'es2022',
      logLevel: 'warning',
      define: { BUILD: JSON.stringify(hash.digest('hex').slice(0, 16)) },
    }),
    // It must match the compiler that built the images, so it is never committed.
    cp(path.join(goroot, 'lib/wasm/wasm_exec.js'), path.join(out, 'wasm_exec.js')),
  ]);
  if (contents) {
    const files = bundled(metafile);
    contents.images.runtime = { components: [await goItself(), ...(await npmComponents(contents.known, files, []))], sources: files };
  }
}

/** The source files with code in the output. A module that is only for Node counts as disabled and is empty. */
function bundled(metafile) {
  const files = Object.values(metafile.outputs).flatMap((o) => Object.entries(o.inputs));
  return files.flatMap(([f, { bytesInOutput }]) => (bytesInOutput > 0 && !f.startsWith('(disabled):') ? [f] : []));
}

async function buildGo(images, name, pkg, old, contents, overlay) {
  const file = path.join(root, 'build/wasm', `${name}.wasm`);
  await mkdir(path.dirname(file), { recursive: true });
  const test = TESTS.includes(name);
  await run('go', [...(test ? ['test', '-c'] : ['build']), '-trimpath', '-overlay', overlay, '-ldflags=-s -w', '-o', file, pkg], {
    cwd: root,
    env: { ...process.env, GOOS: 'js', GOARCH: 'wasm' },
    maxBuffer: 16 << 20,
  }).catch((err) => {
    throw new Error(`go ${test ? 'test -c' : 'build'} ${pkg} failed\n${err.stderr ?? err}`);
  });
  const split = await splitFile(file, images, name, '.wasm', old);
  console.log(`${name}: ${(split.size / (1 << 20)).toFixed(1)} MiB in ${split.parts.length} part(s)`);
  if (contents) contents.images[name] = { components: await goComponents(pkg, test), sources: await goSources(pkg, test) };
  return [name, { kind: 'go', ...split }];
}

/**
 * A JavaScript image is a folder with:
 *
 *   index.ts     the program, bundled into one file
 *   image.json   optional: { "assets": [{ "from": "node_modules/x/y.wasm", "to": "y.wasm" }], "external": ["..."],
 *                            "inputs": ["services/x"] }
 *                `from` and `inputs` are relative to the repository and may be folders
 *   build.ts     optional: called with a directory, where every file it writes becomes an asset.
 *                It can read its folder, runtime/src, node_modules and `inputs`, and nothing else
 */
async function buildJs(images, name, dir, contents) {
  const manifest = (await exists(path.join(dir, 'image.json'))) ? JSON.parse(await readFile(path.join(dir, 'image.json'), 'utf8')) : {};
  const listed = manifest.assets ?? [];
  const generated = (await exists(path.join(dir, 'build.ts'))) ? await generate(name, dir, manifest.inputs ?? []) : null;
  if (generated) listed.push({ from: generated, to: '' });
  const out = path.join(images, name);
  await rm(out, { recursive: true, force: true });
  await mkdir(out, { recursive: true });
  const { metafile } = await esbuild.build({
    absWorkingDir: root,
    metafile: true,
    entryPoints: { index: path.join(dir, 'index.ts') },
    outdir: out,
    bundle: true,
    format: 'esm',
    target: 'es2022',
    logLevel: 'warning',
    external: manifest.external ?? [],
    loader: { '.py': 'text', '.sql': 'text' },
  });
  /** @type {Record<string, { size: number }>} */
  const assets = {};
  const copied = [];
  for (const { from, to } of listed) {
    for (const [source, target] of await expand(path.resolve(root, from), to)) {
      copied.push(source);
      const { dir: folder, name: base, ext } = path.parse(target);
      const split = await splitFile(source, path.join(out, folder), base, ext);
      assets[target] = { ...split, parts: split.parts.map((p) => path.posix.join(name, folder, p)) };
    }
  }
  if (contents) {
    const files = bundled(metafile);
    const made = generated ? copied.filter((f) => f.startsWith(generated + path.sep)) : [];
    const packed = await Promise.all((manifest.inputs ?? []).map((f) => expand(path.resolve(root, f), '')));
    contents.images[name] = {
      components: [...(await npmComponents(contents.known, files, copied)), ...(await generatedComponents(contents.known, name, made))],
      sources: [...files, ...packed.flat().map(([f]) => f)],
    };
  }
  const size = Object.values(assets).reduce((n, a) => n + a.size, 0);
  console.log(`${name}: ${Object.keys(assets).length} asset(s), ${(size / (1 << 20)).toFixed(1)} MiB`);
  return [name, { kind: 'js', entry: `${name}/index.js`, sha256: sha256(await readFile(path.join(out, 'index.js'))), assets }];
}

/**
 * Runs build.ts of an image, unless its inputs are the same as the last time.
 * Running it always would not be safer: the first database of Postgres has other bytes
 * each time, and every build would publish a new asset. What it may read is
 * exactly what counts as input, so a forgotten one breaks the build instead of
 * shipping an old asset.
 */
async function generate(name, dir, declared) {
  const out = path.join(root, 'build/images', name);
  const stamp = path.join(root, 'build/images', `${name}.sha256`);
  const inputs = [dir, ...['runtime/src', 'package.json', 'package-lock.json', ...declared].map((f) => path.resolve(root, f))];
  const hash = createHash('sha256');
  for (const input of inputs) {
    for (const [f] of await expand(input, '')) if (!f.includes('__pycache__')) hash.update(f).update(await readFile(f));
  }
  const key = hash.digest('hex');
  if ((await exists(out)) && (await readFile(stamp, 'utf8').catch(() => '')) === key) return out;
  await rm(out, { recursive: true, force: true });
  await mkdir(out, { recursive: true });
  // For downloads, which the program checks by hash. The packages are pinned by package-lock.json.
  const cache = path.join(root, 'build/cache');
  await mkdir(cache, { recursive: true });
  // The permission is for the real place, and node_modules may be a link.
  const modules = path.join(root, 'node_modules');
  const allowed = [
    '--permission',
    '--allow-child-process',
    '--allow-worker',
    '--no-warnings',
    // Emscripten reads the constants of fs through an old door that --permission closes.
    "--import=data:text/javascript,import{constants}from'node:fs';process.binding=()=>({fs:constants})",
    ...[...inputs, modules, await realpath(modules), cache, out].map((f) => `--allow-fs-read=${f}`),
    ...[cache, out].map((f) => `--allow-fs-write=${f}`),
  ];
  const env = { ...process.env, NODE_USE_ENV_PROXY: '1' }; // Without it fetch ignores HTTPS_PROXY.
  await run(process.execPath, [...allowed, path.join(dir, 'build.ts'), out], { cwd: root, env, maxBuffer: 16 << 20 }).catch((err) => {
    const text = err.stderr || String(err);
    const denied = /ERR_ACCESS_DENIED[\s\S]*?resource: '([^']+)'/.exec(text);
    const hint = denied ? `${denied[1]} is not among its inputs: declare it in "inputs" of image.json\n` : '';
    throw new Error(`${name}/build.ts failed\n${hint}${text}`);
  });
  await writeFile(stamp, key);
  return out;
}

/** Copies a file, in parts when it is too big. The extension stays last, because hosts compress by extension. */
async function splitFile(file, dir, base, ext, old) {
  const bytes = await readFile(file);
  const hash = sha256(bytes);
  const count = Math.ceil(bytes.byteLength / PART) || 1;
  const parts = Array.from({ length: count }, (_, i) => (count === 1 ? `${base}${ext}` : `${base}.${i}${ext}`));
  const present = await Promise.all(parts.map((p) => exists(path.join(dir, p))));
  if (old?.sha256 !== hash || present.includes(false)) {
    await mkdir(dir, { recursive: true });
    for (const p of old?.parts ?? []) await rm(path.join(dir, p), { force: true });
    await Promise.all(parts.map((p, i) => writeFile(path.join(dir, p), bytes.subarray(i * PART, (i + 1) * PART))));
  }
  return { size: bytes.byteLength, sha256: hash, parts };
}

async function expand(from, to) {
  if (!(await stat(from)).isDirectory()) return [[from, to]];
  return (await filesIn(from)).map((f) => [f, path.posix.join(to, path.relative(from, f).split(path.sep).join('/'))]);
}

async function filesIn(dir) {
  const found = await readdir(dir, { recursive: true, withFileTypes: true });
  return found.flatMap((f) => (f.isFile() ? [path.join(f.parentPath, f.name)] : [])).sort();
}

async function defaultGo() {
  const found = await readdir(path.join(root, 'cmd'));
  return Object.fromEntries(GO_IMAGES.filter((n) => found.includes(n)).map((n) => [n, `./cmd/${n}`]));
}

async function defaultJs() {
  const dir = path.join(root, 'images');
  const found = await readdir(dir, { withFileTypes: true }).catch(() => []);
  const images = [];
  for (const f of found) {
    if (f.isDirectory() && (await exists(path.join(dir, f.name, 'index.ts')))) images.push([f.name, path.join(dir, f.name)]);
  }
  return Object.fromEntries(images);
}

function exists(file) {
  return stat(file).then(
    () => true,
    () => false,
  );
}

async function readIndex(images) {
  try {
    return JSON.parse(await readFile(path.join(images, 'index.json'), 'utf8'));
  } catch {
    return {};
  }
}

function sha256(bytes) {
  return createHash('sha256').update(bytes).digest('hex');
}

function sorted(o) {
  return Object.fromEntries(Object.entries(o).sort(([a], [b]) => a.localeCompare(b)));
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? '').href) {
  const only = process.argv.slice(2);
  const pick = (all) => Object.fromEntries(Object.entries(all).filter(([n]) => only.length === 0 || only.includes(n)));
  const [go, js] = [pick(await defaultGo()), pick(await defaultJs())];
  const unknown = only.filter((n) => !(n in go) && !(n in js));
  if (unknown.length > 0) throw new Error(`unknown image: ${unknown.join(', ')}`);
  await build({ go, js, keep: only.length > 0, release: only.length === 0 });
}
