// What a pod may ask for. The text comes from the control plane or, on a node,
// from the kernel of another device, so nothing in it is taken for granted.

const NAME = /^[a-z0-9]([a-z0-9-]*[a-z0-9])?$/;

/** A DNS label, which is what pods, services and nodes are called. */
export const isName = (v: unknown): v is string => typeof v === 'string' && v.length <= 63 && NAME.test(v);
export const isObject = (v: unknown): v is Record<string, unknown> => typeof v === 'object' && v !== null && !Array.isArray(v);
