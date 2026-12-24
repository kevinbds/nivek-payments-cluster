// Settings of the query pod, the same in a browser and on Linux.
//
//   S3_ENDPOINT          default http://object-store:8080
//   AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_REGION   sign the requests
//   LAKE_BUCKET          default lake
//   QUERY_MEMORY_MIB     what DuckDB may allocate for data, default 192
//   QUERY_CACHE_MIB      file blocks kept outside it, default 64; also the most that one query may read
//   QUERY_MAX_WAITING    queries in the queue before the next one gets 429, default 8

import type { Asset } from './duckdb.ts';
import type { Options } from './engine.ts';
import { Objects, type Send } from './objects.ts';

/** `connect` makes the sender for an endpoint. */
export function configure(env: Record<string, string | undefined>, connect: (endpoint: URL) => Send, asset: Asset, log: (line: string) => void): Options {
  const number = (name: string, standard: number): number => {
    const text = env[name];
    if (!text) return standard;
    if (!/^[1-9]\d*$/.test(text)) throw new Error(`${name} must be a positive integer, not ${JSON.stringify(text)}`);
    return Number(text);
  };
  const endpoint = new URL(env['S3_ENDPOINT'] || 'http://object-store:8080');
  const { AWS_ACCESS_KEY_ID: accessKey, AWS_SECRET_ACCESS_KEY: secretKey } = env;
  const credentials = accessKey && secretKey ? { accessKey, secretKey, region: env['AWS_REGION'] || 'us-east-1' } : undefined;
  return {
    objects: new Objects(connect(endpoint), endpoint.host, credentials),
    bucket: env['LAKE_BUCKET'] || 'lake',
    asset,
    cacheMiB: number('QUERY_CACHE_MIB', 64),
    memoryMiB: number('QUERY_MEMORY_MIB', 192),
    maxWaiting: number('QUERY_MAX_WAITING', 8),
    maxResultBytes: 32 << 20,
    log,
  };
}
