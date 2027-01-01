// What a pod may ask for. The text comes from the control plane or, on a node,
// from the kernel of another device, so nothing in it is taken for granted.

import type { PodSpec } from './types.ts';

/** The name that the page has on the network. */
export const PAGE = 'page';
/** The most memory a wasm32 program can address. */
export const MAX_MEMORY = 4096;

const NAME = /^[a-z0-9]([a-z0-9-]*[a-z0-9])?$/;
const TARGET = /^[a-z0-9]([a-z0-9-]*[a-z0-9])?:[1-9][0-9]{0,4}$/;

/** A DNS label, which is what pods, services and nodes are called. */
export const isName = (v: unknown): v is string => typeof v === 'string' && v.length <= 63 && NAME.test(v);
export const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
/** A whole number of MiB that a pod or a node can have. */
export const isMemory = (v: unknown): v is number => Number.isInteger(v) && Number(v) >= 1 && Number(v) <= MAX_MEMORY;

export function isRecord(v: unknown): v is Record<string, string> {
  return isObject(v) && Object.values(v).every((x) => typeof x === 'string');
}

function isTexts(v: unknown): v is string[] {
  return Array.isArray(v) && v.every((x) => typeof x === 'string');
}

/** Go sends null for empty slices and maps. */
export function parseSpec(s: unknown): PodSpec {
  if (!isObject(s)) throw new Error('pod without a spec');
  const { name, image, args, env, memoryMiB, volume, labels, node, egress } = s;
  if (!isName(name)) throw new Error(`invalid pod name ${JSON.stringify(name)}`);
  if (name === PAGE) throw new Error(`pod name ${PAGE} is reserved`);
  if (typeof image !== 'string') throw new Error('pod without an image');
  if (!isMemory(memoryMiB)) throw new Error(`invalid memoryMiB ${JSON.stringify(memoryMiB)}`);
  const spec: PodSpec = { name, image, args: [], env: {}, memoryMiB, labels: {} };
  if (args) {
    if (!isTexts(args)) throw new Error('invalid args');
    spec.args = args;
  }
  for (const [field, value] of [['env', env], ['labels', labels]] as const) {
    if (!value) continue;
    if (!isRecord(value)) throw new Error(`invalid ${field}`);
    spec[field] = value;
  }
  if (volume) {
    if (!isObject(volume) || typeof volume.name !== 'string' || typeof volume.path !== 'string') throw new Error('invalid volume');
    spec.volume = { name: volume.name, path: volume.path };
  }
  if (node) {
    if (!isName(node)) throw new Error(`invalid node ${JSON.stringify(node)}`);
    if (spec.volume) throw new Error(`a pod with a volume cannot run on node ${node}: its disk is here`);
    spec.node = node;
  }
  if (egress) {
    if (!isTexts(egress) || !egress.every((e) => TARGET.test(e))) throw new Error('invalid egress');
    spec.egress = egress;
  }
  return spec;
}
