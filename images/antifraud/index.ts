// The antifraud pod: services/antifraud on CPython compiled to WebAssembly
// (Pyodide). The service is the same one that runs on Linux; podloop.py gives
// its event loop the pod network.

import { loadPyodide } from 'pyodide';
import type { JsPodMain } from '../../runtime/src/types.ts';
import main from './main.py';
import { submit } from './scoring.ts';

declare global {
  /** The runtime calls it when the pod is asked to stop. */
  var onpodstop: (() => void) | undefined;
}

export const run: JsPodMain = async ({ pod, net, asset, fetchAsset, scoring }) => {
  const stopping = new Promise<void>((resolve) => (globalThis.onpodstop = resolve));
  const indexURL = new URL('.', asset('pyodide-314.0.8/python_stdlib.zip')).href;
  const [python, app] = await Promise.all([
    loadPyodide({
      indexURL,
      // The page belongs to the visitor, who may well edit the model. See registry.py.
      env: { HOME: '/home/pyodide', MODEL_UPLOAD: 'true', POD_NAME: pod.name, ...pod.env },
      stdout: (line) => console.log(line),
      stderr: (line) => console.error(line),
    }).catch((err) => explain(err, `${indexURL}pyodide.asm.mjs`)),
    fetchAsset('app.zip').then((r) => r.arrayBuffer()),
  ]);
  python.unpackArchive(app, 'zip', { extractDir: '/app' });
  const globals = python.toPy({ net, stopping, prefix: scoring?.prefix ?? '', submit: scoring ? submit(scoring.port) : null });
  await python.runPythonAsync(`import sys; sys.path.insert(0, '/app')`);
  await python.runPythonAsync(main, { globals, filename: 'main.py' });
};

/** The browser only says that it failed to fetch a module. The usual reason is a static host that does not know .mjs files. */
async function explain(err: unknown, module: string): Promise<never> {
  const res = await fetch(module, { method: 'HEAD' }).catch(() => null);
  const type = res?.headers.get('content-type') ?? 'nothing';
  if (res && !res.ok) throw new Error(`${module} answers ${res.status}`, { cause: err });
  if (res && !/javascript/.test(type)) throw new Error(`${module} is served as ${type}: the host must serve .mjs files as text/javascript`, { cause: err });
  throw err;
}
