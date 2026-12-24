// Finds the three files of a volume in the origin private file system.

import { type Device, type Files, Volume } from './volume.ts';

const VOLUMES = 'payments-cluster-volumes';
/** How long a pod waits for the previous owner of its volume. */
const PATIENCE = 30_000;

/** Opens a volume, creating it on first use. See openFiles. */
export async function openVolume(claim: string, waiting?: (message: string) => void): Promise<Volume> {
  return Volume.mount(await openFiles(claim, waiting));
}

/**
 * The files of a volume before it is mounted, for a program that puts
 * something between the volume and the disk. Access handles are exclusive and a
 * killed worker takes a moment to give them back, so a handle in use is waited
 * for. `waiting` is called once, when that takes long enough to be worth a log.
 */
export async function openFiles(claim: string, waiting: (message: string) => void = () => {}): Promise<Files> {
  if (!/^[a-z0-9]([a-z0-9-]*[a-z0-9])?$/.test(claim)) throw new Error(`invalid volume name ${JSON.stringify(claim)}`);
  const root = await navigator.storage.getDirectory();
  const all = await root.getDirectoryHandle(VOLUMES, { create: true });
  const dir = await all.getDirectoryHandle(claim, { create: true });
  const deadline = performance.now() + PATIENCE;
  let quiet = true;

  const open = async (name: string): Promise<Device> => {
    const file = await dir.getFileHandle(name, { create: true });
    for (let pause = 2; ; pause = Math.min(pause * 2, 100)) {
      try {
        return await file.createSyncAccessHandle();
      } catch (err) {
        if (!(err instanceof DOMException) || !IN_USE.has(err.name)) throw err;
        if (performance.now() > deadline) throw new Error(`volume ${claim} is in use by another pod or tab`, { cause: err });
        if (quiet && pause === 100) {
          quiet = false;
          waiting(`waiting for volume ${claim}: another pod still has it`);
        }
        await new Promise((resolve) => setTimeout(resolve, pause));
      }
    }
  };

  // Always in the same order, so two pods cannot hold half of the volume each.
  const data = await open('data');
  const first = await open('journal-0');
  const second = await open('journal-1');
  return { data, logs: [first, second] };
}

/** NoModificationAllowedError is the standard; older Safari versions say InvalidStateError. */
const IN_USE = new Set(['NoModificationAllowedError', 'InvalidStateError']);
