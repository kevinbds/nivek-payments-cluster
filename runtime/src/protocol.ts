// Messages between the kernel worker and what runs around it.

import type { NodeEvent, PodEvent, PodSpec } from './types.ts';

/** From any network participant: a pod or the page. */
export type NetToKernel =
  | { t: 'dial'; id: string; service: string; port: number; via: MessagePort }
  /** This side closed the connection for good, so its death no longer matters to the peer. */
  | { t: 'closed'; id: string };

export type KernelToNet =
  | { t: 'conn'; id: string; port: number; from: string; via: MessagePort }
  | { t: 'reset'; id: string };

export type PodToKernel =
  | NetToKernel
  | { t: 'started' }
  | { t: 'log'; stream: 'stdout' | 'stderr'; line: string }
  | { t: 'usage'; bytes: number }
  | { t: 'exited'; code: number; oom: boolean }
  // Only honoured when it comes from the control plane.
  | { t: 'create'; call: number; spec: string }
  | { t: 'stop'; pod: string; graceMs: number }
  | { t: 'kill'; pod: string }
  | { t: 'endpoints'; service: string; pods: string }
  | { t: 'watch' };

export type KernelToPod =
  | KernelToNet
  | { t: 'boot'; uid: string; spec: PodSpec; program: Program; host: boolean }
  | { t: 'stop' }
  | { t: 'created'; call: number; error?: string }
  | { t: 'event'; event: string };

export type Program =
  /** `pages` is the memory that the module needs to start. It imports it, so that each pod brings its own. */
  | { kind: 'go'; module: WebAssembly.Module; pages: number }
  | { kind: 'js'; entry: string; assets: Record<string, Download> };

/** A published file: where its parts are and what they must add up to. */
export interface Download {
  urls: string[];
  size: number;
  sha256: string;
}

export type PageToKernel =
  | NetToKernel
  | { t: 'start'; uid: string; controlPlane: PodSpec }
  | { t: 'kill'; call: number; pod: string }
  | { t: 'stop'; call: number; graceMs: number }
  | { t: 'join'; call: number; node: string; labels: Record<string, string>; via: MessagePort }
  | { t: 'remove'; call: number; node: string };

export type KernelToPage =
  | KernelToNet
  | { t: 'ready' }
  | { t: 'failed'; error: string }
  | { t: 'done'; call: number; error?: string }
  | { t: 'event'; event: PodEvent }
  | { t: 'node'; event: NodeEvent };

/** To and from a worker of multiverse.ts. Input and output are the JSON of cmd/multiverse. */
export type PageToMultiverse =
  | { t: 'boot'; program: Program & { kind: 'go' }; memoryMiB: number; postgres: Program & { kind: 'js' } }
  | { t: 'call'; method: 'play' | 'tell' | 'shrink' | 'check'; input: string };

export type MultiverseToPage = { t: 'ready' } | { t: 'answer'; error: string | null; output: string };

declare global {
  /** Hash of the runtime, written by scripts/build.mjs. */
  const BUILD: string;
}
