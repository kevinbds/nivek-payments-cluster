// The query pod: SQL over the lake, with DuckDB. This file is its entry in the
// browser; node.ts is the one on Linux. README.md explains how it reads files.

import { request, serve } from '../../runtime/src/http.ts';
import type { JsPodMain } from '../../runtime/src/types.ts';
import { api } from './api.ts';
import { configure } from './config.ts';
import { Engine } from './engine.ts';
import type { Outgoing } from './objects.ts';

export const run: JsPodMain = async ({ pod, net, log, fetchAsset, stopping }) => {
  let engine: Engine | null = null;
  const server = serve(net, 8080, api(() => engine));
  const start = performance.now();
  const connect = (endpoint: URL) => {
    const target = `${endpoint.hostname}:${endpoint.port || 80}`;
    return (path: string, options: Outgoing) => request(net, target, path, options);
  };
  engine = await Engine.start(configure(pod.env, connect, fetchAsset, log));
  log(`ready in ${Math.round(performance.now() - start)} ms`);
  const stopped = new Promise((resolve) => stopping.addEventListener('abort', resolve, { once: true }));
  try {
    // Without its engine the pod ends with the error, and the control plane starts another one.
    if (!stopping.aborted) await Promise.race([stopped, engine.died]);
  } finally {
    server.close();
    await engine.idle();
    // The connections close with the pod, and the last answers are still on their way out.
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
};
