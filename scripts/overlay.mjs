// A change to the standard library of Go for js/wasm, made at build time with
// `go build -overlay`. Nothing in GOROOT is touched.
//
// Go refuses to open a file with O_SYNC there. The Raft of nats-server writes
// its votes and its snapshots that way, so a cluster cannot start. The volumes
// have fsync, and O_SYNC means a write that is on the disk when it returns: the
// copy of syscall/fs_js.go made here takes the flag and syncs after each write.

import { execFile } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { promisify } from 'node:util';

const root = path.resolve(import.meta.dirname, '..');

/** What changes, in the source of Go 1.27. */
const CHANGES = [
  ['\tseeked  bool\n}', '\tseeked  bool\n\tsync    bool // opened with O_SYNC\n}'],
  ['\tif openmode&O_SYNC != 0 {\n\t\treturn 0, errors.New("syscall.Open: O_SYNC is not supported by js/wasm")\n\t}\n', ''],
  ['\t\tentries: entries,\n', '\t\tentries: entries,\n\t\tsync:    openmode&O_SYNC != 0,\n'],
  [
    '\tn2 := n.Int()\n\tf.pos += int64(n2)\n\treturn n2, err\n',
    '\tn2 := n.Int()\n\tf.pos += int64(n2)\n\tif f.sync {\n\t\t_, err = fsCall("fsync", fd)\n\t}\n\treturn n2, err\n',
  ],
  [
    '\tn, err := fsCall("write", fd, buf, 0, len(b), offset)\n\tif err != nil {\n\t\treturn 0, err\n\t}\n',
    '\tn, err := fsCall("write", fd, buf, 0, len(b), offset)\n\tif err != nil {\n\t\treturn 0, err\n\t}\n' +
      '\tif f, err := fdToFile(fd); err == nil && f.sync {\n\t\tif _, err := fsCall("fsync", fd); err != nil {\n\t\t\treturn 0, err\n\t\t}\n\t}\n',
  ],
];

/** @param {string} source syscall/fs_js.go @param {string} version */
export function withSync(source, version) {
  for (const [from, to] of CHANGES) {
    if (source.split(from).length !== 2) {
      throw new Error(`overlay: syscall/fs_js.go of ${version} is not the one that scripts/overlay.mjs changes. This is no longer there, or is there twice:\n${from}`);
    }
    source = source.replace(from, () => to);
  }
  return source;
}

/** Writes the changed copy and returns the file that `go build -overlay` takes. */
export async function goOverlay() {
  const { stdout } = await promisify(execFile)('go', ['env', 'GOROOT', 'GOVERSION'], { cwd: root });
  const [goroot, version] = stdout.trim().split('\n');
  const original = path.join(goroot, 'src/syscall/fs_js.go');
  const dir = path.join(root, 'build/overlay');
  const copy = path.join(dir, 'fs_js.go');
  const list = path.join(dir, 'overlay.json');
  await mkdir(dir, { recursive: true });
  await writeFile(copy, withSync(await readFile(original, 'utf8'), version));
  await writeFile(list, JSON.stringify({ Replace: { [original]: copy } }));
  return list;
}

if (process.argv[1] === import.meta.filename) console.log(await goOverlay());
