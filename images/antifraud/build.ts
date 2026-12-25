// Packs the Python side of the image into app.zip: the service, nats-py and
// podloop.py, already compiled, so that the pod does not do it at each start.
//
//   node images/antifraud/build.ts <output directory>

import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { promisify } from 'node:util';
import { loadPyodide } from 'pyodide';

const here = import.meta.dirname;
const service = path.resolve(here, '../../services/antifraud');

const out = process.argv[2];
if (!out) throw new Error('usage: node images/antifraud/build.ts <output directory>');

// One place names the version of nats-py for both platforms.
const requirements = await readFile(path.join(service, 'requirements.txt'), 'utf8');
const [, url, sha256] = /^nats-py @ (https:\/\/files\.pythonhosted\.org\/\S+\.whl)#sha256=([0-9a-f]{64})$/m.exec(requirements) ?? [];
if (!url) throw new Error('requirements.txt does not pin the wheel of nats-py');
// curl and not fetch, which ignores proxies in Node 22.
const { stdout: wheel } = await promisify(execFile)('curl', ['-fsSL', '--retry', '3', '--proto', '=https', url], { encoding: 'buffer', maxBuffer: 16 << 20 });
const found = createHash('sha256').update(wheel).digest('hex');
if (found !== sha256) throw new Error(`${url} has the hash ${found}, not ${sha256}`);

// The same Python that will run the code compiles it.
const python = await loadPyodide();
python.FS.mkdirTree('/app/antifraud');
// The wheel brings its licence, in nats_py-*.dist-info.
python.unpackArchive(new Uint8Array(wheel), 'whl', { extractDir: '/app' });
for (const name of await readdir(path.join(service, 'antifraud'))) {
  if (/\.(py|json)$/.test(name)) python.FS.writeFile(`/app/antifraud/${name}`, await readFile(path.join(service, 'antifraud', name)));
}
python.FS.writeFile('/app/podloop.py', await readFile(path.join(here, 'podloop.py')));
python.runPython(`
import compileall, pathlib, py_compile, zipfile
# Unchecked: the time of a file changes when it is unpacked.
assert compileall.compile_dir('/app', quiet=1, invalidation_mode=py_compile.PycInvalidationMode.UNCHECKED_HASH)
# No times either: the same files give the same archive, and a release changes only when they do.
app = pathlib.Path('/app')
with zipfile.ZipFile('/out.zip', 'w') as archive:
    for path in sorted(p for p in app.rglob('*') if p.is_file()):
        archive.writestr(zipfile.ZipInfo(str(path.relative_to(app))), path.read_bytes(), zipfile.ZIP_DEFLATED)
`);
await writeFile(path.join(out, 'app.zip'), python.FS.readFile('/out.zip'));
