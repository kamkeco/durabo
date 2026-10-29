// Preloaded by tests with NODE_OPTIONS=--import=<this file>: makes the SDK's lease thread throw an
// uncaught exception CRASH_KEEPER_MS (default 500) after its first lease (CRASH_KEEPER=lease) or
// after it starts (CRASH_KEEPER=start). Preloads run in worker threads too; this one recognises the
// lease thread by its workerData.

import { isMainThread, parentPort, workerData } from 'node:worker_threads';

const mode = process.env.CRASH_KEEPER;
const isKeeper = typeof (workerData as { workerId?: unknown } | null)?.workerId === 'string';
if (!isMainThread && isKeeper && parentPort !== null && (mode === 'lease' || mode === 'start')) {
  const crash = (): void => {
    setTimeout(() => {
      throw new Error('injected lease thread crash');
    }, Number(process.env.CRASH_KEEPER_MS ?? '500'));
  };
  if (mode === 'start') crash();
  else parentPort.once('message', crash);
}
